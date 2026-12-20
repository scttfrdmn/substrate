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
// Availability Zone as well; see [ec2ClientToken.zone].
//
// CreateNatGateway keeps its own record ([ec2NatClientTokenRecord]) and shares
// [ec2ValidClientToken] and [ec2RequestFingerprint] with this file.

// ec2ClientTokenRecord is what an idempotent create carrying a ClientToken records, under
// [ec2ClientToken.key], so a retry with the same token answers the resources the first request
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

	// zone is the Availability Zone a zonal token is scoped to, and empty for a Regional one.
	// The guide gives RunInstances "zonal idempotency" when the request names a zone, explicitly
	// or through a subnet: "a request with the same client token can complete only once within
	// each Availability Zone in a Region", so the same token launches again in another zone.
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

// key is the token's state key: {kind}_token:{account}/{region}/{zone}/{token}, with an empty zone
// for a Regional token. The zone segment is always present, so a Regional token that contains a
// slash cannot collide with a zonal one: a Regional key has an empty segment after the Region,
// and a zone name holds no slash.
func (t ec2ClientToken) key(accountID, region string) string {
	return t.kind + "_token:" + accountID + "/" + region + "/" + t.zone + "/" + t.value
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
// [ec2IdempotentParameterMismatch] when the earlier request carried other parameters.
//
// The caller holds the lock that serializes the operation's creates, and keeps holding it through
// [EC2Plugin.recordClientToken]; see the file comment.
func (p *EC2Plugin) lookupClientToken(reqCtx *RequestContext, t ec2ClientToken) (*ec2ClientTokenRecord, error) {
	if !t.present() {
		return nil, nil //nolint:nilnil // (nil, nil) is "no earlier request", which callers handle.
	}
	data, err := p.state.Get(context.Background(), ec2Namespace, t.key(reqCtx.AccountID, reqCtx.Region))
	if err != nil {
		return nil, fmt.Errorf("ec2 get client token: %w", err)
	}
	if data == nil {
		return nil, nil //nolint:nilnil // (nil, nil) is "no earlier request", which callers handle.
	}
	var rec ec2ClientTokenRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, fmt.Errorf("ec2 unmarshal client token: %w", err)
	}
	if rec.Fingerprint != t.fingerprint {
		return nil, ec2IdempotentParameterMismatch()
	}
	return &rec, nil
}

// recordClientToken records that t's request created resourceID and memberIDs. It writes nothing
// when the request carried no token.
func (p *EC2Plugin) recordClientToken(reqCtx *RequestContext, t ec2ClientToken, resourceID string, memberIDs []string) error {
	if !t.present() {
		return nil
	}
	rec := ec2ClientTokenRecord{Fingerprint: t.fingerprint, ResourceID: resourceID, MemberIDs: memberIDs}
	if err := p.putEC2Record(context.Background(), t.key(reqCtx.AccountID, reqCtx.Region), rec); err != nil {
		return fmt.Errorf("ec2 record client token: %w", err)
	}
	return nil
}
