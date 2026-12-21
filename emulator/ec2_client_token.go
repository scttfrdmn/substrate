package emulator

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
)

// Client-token idempotency for EC2 creates (#1758).
//
// EC2's idempotency guide (ec2/latest/devguide/ec2-api-idempotency.html) lists the actions that
// are "idempotent using a client token". For each: "If you retry a request that completed
// successfully using the same client token and the same parameters, the retry succeeds without
// performing any further actions", although "the result might contain updated information, such as
// the current creation status"; and "If you retry a successful request using the same client token,
// but one or more of the parameters are different, other than the Region or Availability Zone, the
// retry fails with an IdempotentParameterMismatch error." A client token is "a unique,
// case-sensitive string of up to 64 ASCII characters".
//
// This file is the shared half of that rule, for any create that adopts it. An operation:
//
//  1. reads the token with [ec2ReadClientToken], before it takes any lock, which refuses a token
//     over the published length and fingerprints the request;
//  2. takes the lock that serializes its creates, then calls [EC2Plugin.lookupClientToken] before
//     anything that reads state for the create or draws an identifier, and answers a found
//     record from the resources it names, as they are now;
//  3. creates, and calls [EC2Plugin.recordClientToken] after its last write and before it
//     releases the lock.
//
// Holding one lock from the lookup through the record is what makes two concurrent requests with
// one token create once: the second finds the first's record. A create that fails records nothing,
// so a retry of a failed request is a new attempt, as the guide's retry table expects ("400-series
// … Do not retry"; "500-series … Retry").
//
// A token never expires. Neither the guide nor an operation page publishes a retention period, and
// an expiry on the simulated clock would make a retry's outcome depend on how much simulated time
// a test had spent, which a recorded run would have to reproduce exactly. Tokens are scoped to the
// account and Region ("Requests are idempotent in each Region"), and a zonal token to its
// Availability Zone as well; see [ec2ClientToken.scopes].
//
// CreateNatGateway keeps its own record ([ec2NatClientTokenRecord]) and shares
// [ec2ValidClientToken] and [ec2RequestFingerprint] with this file.

// ec2ClientTokenRecord is what an idempotent create carrying a ClientToken records, under
// [ec2ClientToken.keys], so a retry with the same token answers the resources the first request
// created rather than creating more.
type ec2ClientTokenRecord struct {
	// Fingerprint is the request's [ec2RequestFingerprint], less the parameters the operation
	// excludes from "the same parameters". A retry whose fingerprint differs is
	// IdempotentParameterMismatch.
	Fingerprint string `json:"fingerprint"`

	// ResourceID is the resource the create made: a reservation for RunInstances, a network
	// interface for CreateNetworkInterface.
	ResourceID string `json:"resourceId"`

	// MemberIDs are the resources the create made under ResourceID, in creation order:
	// RunInstances' instances. Empty for a create that makes one resource.
	MemberIDs []string `json:"memberIds,omitempty"`

	// Zone is the Availability Zone a zonal token's request named, explicitly or through its
	// subnet, and empty for a Regional one; see [ec2ClientToken.zone].
	Zone string `json:"zone,omitempty"`
}

// ec2ClientToken is one request's ClientToken, validated and paired with the request's
// fingerprint. The zero value is a request that carried no token, for which every method is a
// no-op.
type ec2ClientToken struct {
	// kind names the operation the token belongs to, and prefixes its state key, so one token
	// sent to two different operations is two tokens: "run" for RunInstances, "eni" for
	// CreateNetworkInterface.
	kind string

	// value is the token as the request sent it. Empty means the request carried none.
	value string

	// scopes are where, within the account and Region, the token is looked up, in order, and
	// recorded, under every one. None is a Regional token, under one empty scope.
	//
	// The guide gives RunInstances "zonal idempotency" when the request names a zone, explicitly
	// or through a subnet: "a request with the same client token can complete only once within
	// each Availability Zone in a Region", so the same token launches again in another zone. A
	// zonal token is scoped to the subnet the request names, when it names one, and to the zone.
	// The subnet scope is read off the request alone, so a retry naming a subnet that has since
	// been deleted, whose zone can no longer be read, still finds its token; the zone scope is
	// what makes a request naming another subnet in that zone the same token with other
	// parameters. A subnet ID and a zone name cannot be equal, so the two scopes cannot collide.
	scopes []string

	// zone is the Availability Zone the request names, explicitly or through its subnet, when
	// it can be read. The zone is left out of the fingerprint, being part of the scope, so a
	// record found under the subnet scope is compared on it here: a request naming the subnet
	// and another zone is the same token with other parameters. A request whose subnet has
	// been deleted and that names no zone has none to compare.
	zone string

	// fingerprint is the request's [ec2RequestFingerprint], less the excluded parameters.
	fingerprint string
}

// ec2ClientTokenKindRunInstances and ec2ClientTokenKindNetworkInterface are the kinds the
// operations adopting [ec2ClientToken] use.
const (
	ec2ClientTokenKindRunInstances     = "run"
	ec2ClientTokenKindNetworkInterface = "eni"
)

// ec2ReadClientToken reads params' ClientToken for an operation of kind, refusing one outside the
// published constraint, and fingerprints the request.
//
// excluded names the parameters, beyond the ones [ec2RequestFingerprint] already leaves out, that
// a retry may vary and still be "the same parameters": RunInstances excludes
// Placement.AvailabilityZone, because the guide's rule exempts the Availability Zone and a zonal
// token carries it in its scope instead.
//
// A token over 64 characters, or one carrying a character outside printable ASCII, is
// InvalidParameterValue. That is substrate's reading of the Common Error Types list, as it is for
// CreateNatGateway: no operation page publishes a code for it, and the message is substrate's own.
func ec2ReadClientToken(kind string, params map[string]string, excluded ...string) (ec2ClientToken, *AWSError) {
	value := params["ClientToken"]
	if value == "" {
		return ec2ClientToken{}, nil
	}
	if !ec2ValidClientToken(value) {
		return ec2ClientToken{}, ec2InvalidParameterValue("ClientToken", value,
			"A client token is at most 64 ASCII characters.")
	}
	fingerprinted := params
	if len(excluded) > 0 {
		fingerprinted = maps.Clone(params)
		for _, k := range excluded {
			delete(fingerprinted, k)
		}
	}
	return ec2ClientToken{kind: kind, value: value, fingerprint: ec2RequestFingerprint(fingerprinted)}, nil
}

// present reports whether the request carried a token.
func (t ec2ClientToken) present() bool { return t.value != "" }

// keys returns the token's state keys, one per scope in lookup order:
// {kind}_token:{account}/{region}/{scope}/{token}, with an empty scope for a Regional token. The
// scope segment is always present, so a Regional token that contains a slash cannot collide with
// a scoped one: a Regional key has an empty segment after the Region, and neither a zone name nor
// a subnet ID holds a slash.
func (t ec2ClientToken) keys(accountID, region string) []string {
	scopes := t.scopes
	if len(scopes) == 0 {
		scopes = []string{""}
	}
	out := make([]string, 0, len(scopes))
	for _, scope := range scopes {
		out = append(out, t.kind+"_token:"+accountID+"/"+region+"/"+scope+"/"+t.value)
	}
	return out
}

// ec2IdempotentParameterMismatch is the refusal for a token seen before with other parameters.
//
// The code is published in the Common Error Types list: "The request uses the same client token as
// a previous, but non-identical request." The message is the one EC2 is observed to send for
// RunInstances (the AWS CLI output quoted in Server Fault question 818956, and
// terraform-provider-aws#39625); no source shows CreateNetworkInterface's, so substrate uses the
// same text for it.
func ec2IdempotentParameterMismatch() *AWSError {
	return &AWSError{
		Code:       "IdempotentParameterMismatch",
		Message:    "Arguments on this idempotent request are inconsistent with arguments used in previous request(s).",
		HTTPStatus: http.StatusBadRequest,
	}
}

// lookupClientToken returns the record t's earlier request wrote, nil when t is new or absent, and
// [ec2IdempotentParameterMismatch] when the earlier request carried other parameters. The first of
// t's scopes holding a record decides.
//
// The caller holds the lock that serializes the operation's creates, and keeps holding it through
// [EC2Plugin.recordClientToken]; see the file comment.
func (p *EC2Plugin) lookupClientToken(reqCtx *RequestContext, t ec2ClientToken) (*ec2ClientTokenRecord, error) {
	if !t.present() {
		return nil, nil //nolint:nilnil // (nil, nil) is "no earlier request", which callers handle.
	}
	var data []byte
	for _, key := range t.keys(reqCtx.AccountID, reqCtx.Region) {
		var err error
		if data, err = p.state.Get(context.Background(), ec2Namespace, key); err != nil {
			return nil, fmt.Errorf("ec2 get client token: %w", err)
		}
		if data != nil {
			break
		}
	}
	if data == nil {
		return nil, nil //nolint:nilnil // (nil, nil) is "no earlier request", which callers handle.
	}
	var rec ec2ClientTokenRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, fmt.Errorf("ec2 unmarshal client token: %w", err)
	}
	if rec.Fingerprint != t.fingerprint || (t.zone != "" && rec.Zone != "" && rec.Zone != t.zone) {
		return nil, ec2IdempotentParameterMismatch()
	}
	return &rec, nil
}

// recordClientToken records, under each of t's scopes, that t's request created resourceID and
// memberIDs. It writes nothing when the request carried no token.
func (p *EC2Plugin) recordClientToken(reqCtx *RequestContext, t ec2ClientToken, resourceID string, memberIDs []string) error {
	return t.record(reqCtx, resourceID, memberIDs, func(key string, rec ec2ClientTokenRecord) error {
		return p.putEC2Record(context.Background(), key, rec)
	})
}

// recordClientToken is [EC2Plugin.recordClientToken] through j, so a request that fails after it,
// or part way through its scopes, restores every key it wrote with the request's other records.
func (j *ec2WriteJournal) recordClientToken(reqCtx *RequestContext, t ec2ClientToken, resourceID string, memberIDs []string) error {
	return t.record(reqCtx, resourceID, memberIDs, func(key string, rec ec2ClientTokenRecord) error {
		return j.put(key, rec)
	})
}

// record writes, through put, what t's request created under each of t's scopes; nothing when the
// request carried no token.
func (t ec2ClientToken) record(reqCtx *RequestContext, resourceID string, memberIDs []string, put func(key string, rec ec2ClientTokenRecord) error) error {
	if !t.present() {
		return nil
	}
	rec := ec2ClientTokenRecord{Fingerprint: t.fingerprint, ResourceID: resourceID, MemberIDs: memberIDs, Zone: t.zone}
	for _, key := range t.keys(reqCtx.AccountID, reqCtx.Region) {
		if err := put(key, rec); err != nil {
			return fmt.Errorf("ec2 record client token: %w", err)
		}
	}
	return nil
}
