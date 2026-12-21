package emulator

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"time"
)

// VPC peering connections (#1719).
//
// A connection joins a requester VPC to an accepter VPC that may belong to another account and sit
// in another Region (API_CreateVpcPeeringConnection). Each side sees it in its own account and
// Region, so it is stored twice: once at pcx:{requester account}/{requester Region}/{id} and once at
// pcx:{accepter account}/{accepter Region}/{id}, one record when the two coincide. The two records
// are identical but for their tags — "Any tags that you create for your VPC peering connection are
// only applied in the account or Region in which you create them" (VPC Peering Guide, "VPC peering
// limitations") — and every state change rewrites both through [EC2Plugin.commitVpcPeering], each
// keeping its own tags, as one change: a write that fails part way restores the copies it already
// wrote. A connection that fails when it is requested is written to the requester's side alone:
// the guide's lifecycle shows a failed connection only "to the requester".
//
// Every read-check-write of a connection runs under [EC2Plugin.sgMu], as route tables' do, so an
// accept cannot interleave with a delete, a route to a connection is decided against a settled
// record, and a tag write naming one takes the same lock ([ec2TagWriteTakesSGMu]). The writes, and
// the restart of a seed's countdown that goes with an accept or a delete, also hold
// [EC2Plugin.seedMu], taken after sgMu and innermost of EC2's locks, and every read of a copy —
// DescribeVpcPeeringConnections', a route's in DescribeRouteTables, DescribeTags' — reads the copy
// and its countdown under seedMu ([EC2Plugin.readVpcPeering]), so a read sees a record and its
// countdown from the same side of an accept or a delete.
//
// # Lifecycle
//
// The record holds the state an operation settled: pending-acceptance from the create (or failed,
// below), then active, rejected or deleted. What an observation reports is derived from it, in
// the VPC Peering Guide's lifecycle ("VPC peering connection lifecycle"):
//
//   - A pending-acceptance request "expires after 7 days" (API_CreateVpcPeeringConnection). The
//     expiry is read off the simulated clock at each observation, so a request observed at or past
//     its expirationTime reports expired, and can no longer be accepted, rejected or deleted.
//   - The transitional states — initiating-request before pending-acceptance, provisioning before
//     active, deleting before deleted — are reported only under a seed
//     ([ec2VpcPeeringProgression]); unseeded, each operation's state is observed at once.
//   - A connection in a final state stays visible for the guide's period and then answers as if it
//     did not exist: failed for 2 hours, to the requester only; expired for 2 days, to both;
//     rejected for 2 days to the requester and 2 hours to the accepter; deleted for 2 hours to the
//     party that deleted it and 2 days to the other. A connection within one account keeps a
//     rejected or deleted connection visible for 2 hours. A seeded failure stays visible to the
//     requester while the seed governs it ([EC2VpcPeeringConnection.visibleTo]).

// ec2VpcPeeringResourceType is the connection's TagSpecification and ARN resource type.
const ec2VpcPeeringResourceType = "vpc-peering-connection"

// VpcPeeringConnectionStateReasonCode's values, as DescribeVpcPeeringConnections publishes them.
const (
	ec2PcxInitiatingRequest = "initiating-request"
	ec2PcxPendingAcceptance = "pending-acceptance"
	ec2PcxActive            = "active"
	ec2PcxDeleted           = "deleted"
	ec2PcxRejected          = "rejected"
	ec2PcxFailed            = "failed"
	ec2PcxExpired           = "expired"
	ec2PcxProvisioning      = "provisioning"
	ec2PcxDeleting          = "deleting"
)

// ec2VpcPeeringRequestLifetime is how long a request waits for acceptance: "The VPC peering
// connection request expires after 7 days" (API_CreateVpcPeeringConnection).
const ec2VpcPeeringRequestLifetime = 7 * 24 * time.Hour

// The two periods the lifecycle keeps a finished connection visible for.
const (
	ec2VpcPeeringShortVisibility = 2 * time.Hour
	ec2VpcPeeringLongVisibility  = 2 * 24 * time.Hour
)

// ec2VpcPeeringTimeFormat renders expirationTime as API_CreateVpcPeeringConnection's sample does,
// "2014-02-18T14:37:25.000Z".
const ec2VpcPeeringTimeFormat = "2006-01-02T15:04:05.000Z"

// ec2VpcPeeringFailedMessage is the status message of a connection that failed when it was
// requested. It is EC2's observed wording (hashicorp/terraform-provider-aws#2948, and AWS
// re:Post's knowledge-center article "vpc-peering-connection-error", which quotes it); no API page
// publishes one.
const ec2VpcPeeringFailedMessage = "Failed due to incorrect VPC-ID, Account ID, or overlapping CIDR range"

// ec2VpcPeeringMultipathAlwaysOn is MultipathResilienceMode's one published value.
const ec2VpcPeeringMultipathAlwaysOn = "always-on"

// EC2VpcPeeringConnection is a stored VPC peering connection: one copy in each side's account and
// Region, alike but for Tags.
type EC2VpcPeeringConnection struct {
	// VpcPeeringConnectionID is the connection's pcx- ID.
	VpcPeeringConnectionID string `json:"vpc_peering_connection_id"`

	// Requester is the side that requested the connection.
	Requester EC2VpcPeeringSide `json:"requester"`

	// Accepter is the side the request was made to.
	Accepter EC2VpcPeeringSide `json:"accepter"`

	// Status is the state the last operation settled: pending-acceptance, failed, active,
	// rejected or deleted. What an observation reports is derived from it; see
	// [EC2Plugin.readVpcPeering].
	Status string `json:"status"`

	// FailureMessage is the status message of a connection that failed when it was requested.
	FailureMessage string `json:"failure_message,omitempty"`

	// StatusChangedAt is when the connection was rejected or deleted, which starts its
	// visibility period.
	StatusChangedAt time.Time `json:"status_changed_at,omitzero"`

	// StatusChangedBy is the account that rejected or deleted the connection.
	StatusChangedBy string `json:"status_changed_by,omitempty"`

	// Accepted reports whether the connection was accepted, after which the accepter's CIDR block
	// and peering options are rendered.
	Accepted bool `json:"accepted,omitempty"`

	// CreatedAt is when the connection was requested.
	CreatedAt time.Time `json:"created_at"`

	// ExpiresAt is when an unaccepted request expires.
	ExpiresAt time.Time `json:"expires_at"`

	// Tags are the tags of this side's copy.
	Tags []EC2Tag `json:"tags,omitempty"`
}

// EC2VpcPeeringSide is one side of a VPC peering connection.
type EC2VpcPeeringSide struct {
	// OwnerID is the account that owns the side's VPC.
	OwnerID string `json:"owner_id"`

	// VpcID is the side's VPC.
	VpcID string `json:"vpc_id"`

	// Region is the Region the side's VPC is in.
	Region string `json:"region"`

	// CidrBlock is the VPC's IPv4 CIDR block, read when the connection was requested. It is empty
	// for an accepter VPC that did not exist.
	CidrBlock string `json:"cidr_block,omitempty"`

	// Options are the side's peering options.
	Options EC2VpcPeeringOptions `json:"options"`
}

// EC2VpcPeeringOptions are one side's peering options (VpcPeeringConnectionOptionsDescription).
type EC2VpcPeeringOptions struct {
	// AllowDNSResolutionFromRemoteVpc is allowDnsResolutionFromRemoteVpc.
	AllowDNSResolutionFromRemoteVpc bool `json:"allow_dns_resolution_from_remote_vpc,omitempty"`

	// AllowEgressFromLocalClassicLinkToRemoteVpc is the deprecated ClassicLink option of that name.
	AllowEgressFromLocalClassicLinkToRemoteVpc bool `json:"allow_egress_from_local_classic_link_to_remote_vpc,omitempty"`

	// AllowEgressFromLocalVpcToRemoteClassicLink is the deprecated ClassicLink option of that name.
	AllowEgressFromLocalVpcToRemoteClassicLink bool `json:"allow_egress_from_local_vpc_to_remote_classic_link,omitempty"`

	// AllowMultipathResilience is whether this side allows multipath resilience.
	AllowMultipathResilience bool `json:"allow_multipath_resilience,omitempty"`

	// MultipathResilienceMode is the mode, set only while AllowMultipathResilience is.
	MultipathResilienceMode string `json:"multipath_resilience_mode,omitempty"`
}

// ec2VpcPeeringKey returns the state key of one side's copy of a connection.
func ec2VpcPeeringKey(accountID, region, id string) string {
	return "pcx:" + accountID + "/" + region + "/" + id
}

// generateVpcPeeringConnectionID mints a connection ID, "pcx-" and 16 hex characters.
func generateVpcPeeringConnectionID(m *IDMint) string {
	return "pcx-" + m.Hex(8)
}

// requesterKey and accepterKey are the state keys of the two sides' copies.
func (c EC2VpcPeeringConnection) requesterKey() string {
	return ec2VpcPeeringKey(c.Requester.OwnerID, c.Requester.Region, c.VpcPeeringConnectionID)
}

func (c EC2VpcPeeringConnection) accepterKey() string {
	return ec2VpcPeeringKey(c.Accepter.OwnerID, c.Accepter.Region, c.VpcPeeringConnectionID)
}

// keys returns the state keys of every copy of the connection: one per side, or one alone when
// both sides are in the same account and Region, or when the request failed.
func (c EC2VpcPeeringConnection) keys() []string {
	if c.Status == ec2PcxFailed || c.requesterKey() == c.accepterKey() {
		return []string{c.requesterKey()}
	}
	return []string{c.requesterKey(), c.accepterKey()}
}

// sameAccount reports whether both sides belong to one account.
func (c EC2VpcPeeringConnection) sameAccount() bool {
	return c.Requester.OwnerID == c.Accepter.OwnerID
}

// callerIsRequester and callerIsAccepter report whether the request is made as that side: in its
// account and its Region. A connection within one account and Region has a caller that is both.
func (c EC2VpcPeeringConnection) callerIsRequester(reqCtx *RequestContext) bool {
	return reqCtx.AccountID == c.Requester.OwnerID && reqCtx.Region == c.Requester.Region
}

func (c EC2VpcPeeringConnection) callerIsAccepter(reqCtx *RequestContext) bool {
	return reqCtx.AccountID == c.Accepter.OwnerID && reqCtx.Region == c.Accepter.Region
}

// loadVpcPeering reads one copy of a connection.
func (p *EC2Plugin) loadVpcPeering(ctx context.Context, key string) (EC2VpcPeeringConnection, bool, error) {
	var pcx EC2VpcPeeringConnection
	data, err := p.state.Get(ctx, ec2Namespace, key)
	if err != nil {
		return pcx, false, fmt.Errorf("get %s: %w", key, err)
	}
	if data == nil {
		return pcx, false, nil
	}
	if err := json.Unmarshal(data, &pcx); err != nil {
		return pcx, false, fmt.Errorf("unmarshal %s: %w", key, err)
	}
	return pcx, true, nil
}

// writeOrder returns [EC2VpcPeeringConnection.keys] with own last.
func (c EC2VpcPeeringConnection) writeOrder(own string) []string {
	keys := c.keys()
	for i, key := range keys {
		if key == own && i != len(keys)-1 {
			keys[i], keys[len(keys)-1] = keys[len(keys)-1], keys[i]
		}
	}
	return keys
}

// ec2VpcPeeringPrior is what one key held before [EC2Plugin.commitVpcPeering] wrote it: nil for a
// key that did not exist.
type ec2VpcPeeringPrior struct {
	namespace, key string
	data           []byte
}

// ec2VpcPeeringUndo takes back one [EC2Plugin.commitVpcPeering]: every key the commit changed —
// each copy, and the countdown a restart deleted — with what it held before.
type ec2VpcPeeringUndo struct {
	priors []ec2VpcPeeringPrior
}

// commitVpcPeering writes pcx to every copy and, when restart, restarts a seed's countdown, as one
// change under [EC2Plugin.seedMu], and returns the undo that takes it back.
//
// The copy at own takes pcx's tags, which the caller read from that copy or set on a create; every
// other copy keeps the tags it holds. The other copies are written first and own last, so the copy
// the caller acts through is the last to change. A failure part way restores every key already
// written to what it held — a copy that did not exist is deleted again — so the two sides never
// disagree, and a retry finds the connection as the failed request did: a create retried after a
// failed write is not VpcPeeringConnectionAlreadyExists, and an accept retried is still
// pending-acceptance to both sides. A caller that has more to do after the commit, and fails, takes
// it back with [EC2Plugin.undoVpcPeering].
func (p *EC2Plugin) commitVpcPeering(ctx context.Context, pcx EC2VpcPeeringConnection, own string, restart bool) (ec2VpcPeeringUndo, error) {
	p.seedMu.Lock()
	defer p.seedMu.Unlock()
	var undo ec2VpcPeeringUndo
	for _, key := range pcx.writeOrder(own) {
		prior, err := p.state.Get(ctx, ec2Namespace, key)
		if err != nil {
			return ec2VpcPeeringUndo{}, p.restoreVpcPeering(ctx, undo, fmt.Errorf("get %s: %w", key, err))
		}
		rec := pcx
		if key != own {
			rec.Tags = nil
			if prior != nil {
				var existing EC2VpcPeeringConnection
				if err := json.Unmarshal(prior, &existing); err != nil {
					return ec2VpcPeeringUndo{}, p.restoreVpcPeering(ctx, undo, fmt.Errorf("unmarshal %s: %w", key, err))
				}
				rec.Tags = existing.Tags
			}
		}
		if err := p.putEC2Record(ctx, key, rec); err != nil {
			return ec2VpcPeeringUndo{}, p.restoreVpcPeering(ctx, undo, err)
		}
		undo.priors = append(undo.priors, ec2VpcPeeringPrior{namespace: ec2Namespace, key: key, data: prior})
	}
	if restart {
		key := progressionObservedKey(pcx.VpcPeeringConnectionID)
		prior, err := p.state.Get(ctx, ec2VpcPeeringCtrlNamespace, key)
		if err != nil {
			return ec2VpcPeeringUndo{}, p.restoreVpcPeering(ctx, undo, fmt.Errorf("get %s: %w", key, err))
		}
		if err := ec2VpcPeeringProgressions.reset(ctx, p.state, pcx.VpcPeeringConnectionID); err != nil {
			return ec2VpcPeeringUndo{}, p.restoreVpcPeering(ctx, undo, err)
		}
		undo.priors = append(undo.priors, ec2VpcPeeringPrior{namespace: ec2VpcPeeringCtrlNamespace, key: key, data: prior})
	}
	return undo, nil
}

// undoVpcPeering takes back a commit, under [EC2Plugin.seedMu]: every copy, and the countdown,
// reads as it did before the commit.
func (p *EC2Plugin) undoVpcPeering(ctx context.Context, undo ec2VpcPeeringUndo) error {
	p.seedMu.Lock()
	defer p.seedMu.Unlock()
	return p.restoreVpcPeering(ctx, undo, nil)
}

// restoreVpcPeering restores the keys undo names, latest first, and returns cause joined with any
// restore that failed. The caller holds [EC2Plugin.seedMu].
func (p *EC2Plugin) restoreVpcPeering(ctx context.Context, undo ec2VpcPeeringUndo, cause error) error {
	errs := []error{cause}
	for i := len(undo.priors) - 1; i >= 0; i-- {
		w := undo.priors[i]
		var err error
		if w.data == nil {
			err = p.state.Delete(ctx, w.namespace, w.key)
		} else {
			err = p.state.Put(ctx, w.namespace, w.key, w.data)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("restore %s: %w", w.key, err))
		}
	}
	return errors.Join(errs...)
}

// ec2VpcPeeringObservation is what one observation of a connection reports.
type ec2VpcPeeringObservation struct {
	Code    string
	Message string
}

// ec2VpcPeeringObserved derives what an observation reports from the record, the seed governing
// it (nil for none) and how many observations it has had, and the simulated clock.
func ec2VpcPeeringObserved(pcx EC2VpcPeeringConnection, seed *ec2VpcPeeringProgression, seen int, now time.Time) ec2VpcPeeringObservation {
	code := pcx.Status
	if seed != nil {
		total := seed.PendingObservations
		switch pcx.Status {
		case ec2PcxPendingAcceptance:
			code, _ = countdownState(seen, total, seed.State, seed.FinalState, ec2PcxInitiatingRequest, ec2PcxPendingAcceptance)
		case ec2PcxFailed:
			// A request that failed when it was made stays failed, whatever final state the
			// seed names.
			code, _ = countdownState(seen, total, seed.State, "", ec2PcxInitiatingRequest, ec2PcxFailed)
		case ec2PcxActive:
			code, _ = countdownState(seen, total, "", "", ec2PcxProvisioning, ec2PcxActive)
		case ec2PcxDeleted:
			code, _ = countdownState(seen, total, "", "", ec2PcxDeleting, ec2PcxDeleted)
		}
	}
	if code == ec2PcxPendingAcceptance && !now.Before(pcx.ExpiresAt) {
		code = ec2PcxExpired
	}
	return ec2VpcPeeringObservation{Code: code, Message: pcx.statusMessage(code, seed)}
}

// statusMessage returns the status message for code.
//
// Three are published: "Initiating Request to 123456789012" (API_CreateVpcPeeringConnection's
// sample), "Pending Acceptance by 123456789222" (the AWS CLI's describe-vpc-peering-connections
// examples) and "Active" (API_AcceptVpcPeeringConnection's sample); each names the accepter's
// account where it names one. The failed message is observed ([ec2VpcPeeringFailedMessage]). The
// rest — provisioning, deleting, deleted, rejected and expired — are substrate's own, in the form
// of the published three.
func (c EC2VpcPeeringConnection) statusMessage(code string, seed *ec2VpcPeeringProgression) string {
	switch code {
	case ec2PcxInitiatingRequest:
		return "Initiating Request to " + c.Accepter.OwnerID
	case ec2PcxPendingAcceptance:
		return "Pending Acceptance by " + c.Accepter.OwnerID
	case ec2PcxActive:
		return "Active"
	case ec2PcxFailed:
		switch {
		case c.Status == ec2PcxFailed && c.FailureMessage != "":
			return c.FailureMessage
		case seed != nil && seed.StatusMessage != "":
			return seed.StatusMessage
		default:
			return ec2VpcPeeringFailedMessage
		}
	case ec2PcxProvisioning:
		return "Provisioning"
	case ec2PcxDeleting:
		return "Deleting"
	case ec2PcxDeleted:
		return "Deleted by " + c.StatusChangedBy
	case ec2PcxRejected:
		return "Rejected by " + c.StatusChangedBy
	case ec2PcxExpired:
		return "Expired"
	default:
		return ""
	}
}

// visibleTo reports whether an account still sees a connection that reports code; see the file
// comment's lifecycle.
//
// A failure is visible to the requester alone. One the create settled is visible for 2 hours from
// the request. A seeded failure — a record the operations left live, which a seed reports failed —
// is visible to the requester for as long as the seed governs it: the record holds no time the
// failure began, and timing it from the request would hide a connection on the very observation
// that first reports it failed, and every older request at once under a wildcard seed written
// late. Clearing the seed restores the record's own state.
func (c EC2VpcPeeringConnection) visibleTo(accountID, code string, now time.Time) bool {
	var since time.Time
	window := ec2VpcPeeringShortVisibility
	switch code {
	case ec2PcxFailed:
		if accountID != c.Requester.OwnerID {
			return false
		}
		if c.Status != ec2PcxFailed {
			return true
		}
		since = c.CreatedAt
	case ec2PcxExpired:
		since, window = c.ExpiresAt, ec2VpcPeeringLongVisibility
	case ec2PcxRejected:
		since = c.StatusChangedAt
		if !c.sameAccount() && accountID == c.Requester.OwnerID {
			window = ec2VpcPeeringLongVisibility
		}
	case ec2PcxDeleted:
		since = c.StatusChangedAt
		if !c.sameAccount() && accountID != c.StatusChangedBy {
			window = ec2VpcPeeringLongVisibility
		}
	default:
		return true
	}
	return now.Before(since.Add(window))
}

// peekVpcPeering reports what pcx would observe now, spending no observation. It is for a record
// the caller has just written itself under [EC2Plugin.sgMu], to render in its own response; every
// read of a stored copy goes through [EC2Plugin.readVpcPeering].
func (p *EC2Plugin) peekVpcPeering(ctx context.Context, pcx EC2VpcPeeringConnection) (ec2VpcPeeringObservation, error) {
	seed, seen, err := ec2VpcPeeringProgressions.peek(ctx, p.state, pcx.VpcPeeringConnectionID)
	if err != nil {
		return ec2VpcPeeringObservation{}, fmt.Errorf("ec2 peekVpcPeering: %w", err)
	}
	return ec2VpcPeeringObserved(pcx, seed, seen, p.tc.Now().UTC()), nil
}

// ec2VpcPeeringRead is one copy of a connection as [EC2Plugin.readVpcPeering] found it.
type ec2VpcPeeringRead struct {
	// pcx is the copy.
	pcx EC2VpcPeeringConnection
	// obs is what the copy observes.
	obs ec2VpcPeeringObservation
	// found reports whether the copy exists.
	found bool
	// visible reports whether it exists and the caller still sees it.
	visible bool
}

// readVpcPeering reads the copy at key and what it observes now, and whether the caller still
// sees it. With spend — a DescribeVpcPeeringConnections observation — a copy the caller sees spends
// one observation; one it no longer sees spends none, so a describe never advances the countdown of
// a connection it does not return. Without spend, nothing is written.
//
// Every read of a stored copy goes through here, and it reads the copy and its countdown under
// [EC2Plugin.seedMu], which every write of a copy holds ([EC2Plugin.commitVpcPeering]). So a read
// sees a record and a countdown from the same side of an accept or a delete: a describe that read
// the copy before an accept cannot spend the countdown the accept restarted, and a route cannot
// read an accepted record against the countdown the accept has yet to restart. seedMu is taken
// after any other EC2 lock the caller holds, and nothing is locked while it is held.
func (p *EC2Plugin) readVpcPeering(ctx context.Context, reqCtx *RequestContext, key string, spend bool) (ec2VpcPeeringRead, error) {
	p.seedMu.Lock()
	defer p.seedMu.Unlock()
	var r ec2VpcPeeringRead
	pcx, found, err := p.loadVpcPeering(ctx, key)
	if err != nil || !found {
		return r, err
	}
	seed, seen, err := ec2VpcPeeringProgressions.peek(ctx, p.state, pcx.VpcPeeringConnectionID)
	if err != nil {
		return r, fmt.Errorf("ec2 readVpcPeering: %w", err)
	}
	now := p.tc.Now().UTC()
	r = ec2VpcPeeringRead{pcx: pcx, obs: ec2VpcPeeringObserved(pcx, seed, seen, now), found: true}
	r.visible = pcx.visibleTo(reqCtx.AccountID, r.obs.Code, now)
	// Advanced only while it can still change an answer, per [progression].
	if spend && r.visible && seed != nil && seen < seed.PendingObservations {
		if err := ec2VpcPeeringProgressions.advance(ctx, p.state, pcx.VpcPeeringConnectionID, seen); err != nil {
			return ec2VpcPeeringRead{}, fmt.Errorf("ec2 readVpcPeering: %w", err)
		}
	}
	return r, nil
}

// callerVpcPeering reads the caller's copy of the connection id names, for an operation that acts
// on one. A connection the caller has no copy of, or no longer sees, is
// InvalidVpcPeeringConnectionID.NotFound; a malformed ID is InvalidVpcPeeringConnectionId.Malformed.
func (p *EC2Plugin) callerVpcPeering(ctx context.Context, reqCtx *RequestContext, id string) (EC2VpcPeeringConnection, ec2VpcPeeringObservation, string, error) {
	key := ec2VpcPeeringKey(reqCtx.AccountID, reqCtx.Region, id)
	r, err := p.readVpcPeering(ctx, reqCtx, key, false)
	if err != nil {
		return r.pcx, r.obs, key, fmt.Errorf("ec2 vpc peering connection: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2VpcPeeringConnectionIDKind, "VpcPeeringConnectionId", id, r.visible); reqErr != nil {
		return r.pcx, r.obs, key, reqErr
	}
	return r.pcx, r.obs, key, nil
}

// ec2VpcPeeringStateTransitionError is InvalidStateTransition, the client-error table's code for
// "The specified VPC peering connection is not in the correct state for the request". The message
// is EC2's observed wording, "Invalid state transition for pcx-…, attempted to transition from
// failed to deleting" (the comment on hashicorp/terraform-provider-aws's
// resourceVPCPeeringConnectionDelete, which matches on "to deleting"). The target state an accept
// or a reject names is substrate's reading: provisioning, the state an accepted request enters,
// and rejected.
func ec2VpcPeeringStateTransitionError(id, from, to string) *AWSError {
	return &AWSError{
		Code:       "InvalidStateTransition",
		Message:    "Invalid state transition for " + id + ", attempted to transition from " + from + " to " + to,
		HTTPStatus: http.StatusBadRequest,
	}
}

// ec2VpcPeeringNotPermittedError is OperationNotPermitted for a caller that is not the side an
// operation is for. The accept form is EC2's observed wording, "User 651267440910 cannot accept
// peering pcx-f9c55290" (hashicorp/terraform#20473); the reject and delete forms are substrate's
// own, in the same shape.
func ec2VpcPeeringNotPermittedError(accountID, verb, id string) *AWSError {
	return &AWSError{
		Code:       "OperationNotPermitted",
		Message:    "User " + accountID + " cannot " + verb + " peering " + id,
		HTTPStatus: http.StatusBadRequest,
	}
}

// ec2CIDRsOverlap reports whether two IPv4 CIDR blocks share an address. A block that does not
// parse overlaps only an identical one.
func ec2CIDRsOverlap(a, b string) bool {
	_, na, errA := net.ParseCIDR(a)
	_, nb, errB := net.ParseCIDR(b)
	if errA != nil || errB != nil {
		return a == b
	}
	return na.Contains(nb.IP) || nb.Contains(na.IP)
}

// ec2VpcPeeringModifyOptionMembers returns the boolean members of PeeringConnectionOptionsRequest,
// ModifyVpcPeeringConnectionOptions' option shape.
func ec2VpcPeeringModifyOptionMembers() []string {
	return []string{
		"AllowDnsResolutionFromRemoteVpc", "AllowEgressFromLocalClassicLinkToRemoteVpc",
		"AllowEgressFromLocalVpcToRemoteClassicLink", "AllowMultipathResilience",
	}
}

// ec2VpcPeeringCreateOptionMembers returns the boolean members of
// CreatePeeringConnectionOptionsRequest, CreateVpcPeeringConnection's option shape, which carries
// the multipath ones alone.
func ec2VpcPeeringCreateOptionMembers() []string { return []string{"AllowMultipathResilience"} }

// ec2VpcPeeringOptionsFromParams applies the members of an options request under prefix to opts —
// the boolean ones named in members, and MultipathResilienceMode — and reports which members the
// request set. A member the request leaves out keeps its setting: "If you don't specify this
// parameter, the current setting doesn't change" (PeeringConnectionOptionsRequest).
//
// MultipathResilienceMode's one valid value is always-on, "If AllowMultipathResilience is true
// and you don't specify a mode, the default is always-on", and "You can specify this parameter
// only if AllowMultipathResilience is true". Another value, or a mode given while
// AllowMultipathResilience is false, is InvalidParameterValue, with substrate's own messages. The
// mode is "present only when this side allows multipath resilience", so disallowing clears it.
func ec2VpcPeeringOptionsFromParams(params map[string]string, prefix string, members []string, opts *EC2VpcPeeringOptions) ([]string, *AWSError) {
	fields := map[string]*bool{
		"AllowDnsResolutionFromRemoteVpc":            &opts.AllowDNSResolutionFromRemoteVpc,
		"AllowEgressFromLocalClassicLinkToRemoteVpc": &opts.AllowEgressFromLocalClassicLinkToRemoteVpc,
		"AllowEgressFromLocalVpcToRemoteClassicLink": &opts.AllowEgressFromLocalVpcToRemoteClassicLink,
		"AllowMultipathResilience":                   &opts.AllowMultipathResilience,
	}
	var set []string
	for _, name := range members {
		if v, ok := params[prefix+"."+name]; ok {
			*fields[name] = strings.EqualFold(v, "true")
			set = append(set, name)
		}
	}
	mode, modeSet := params[prefix+".MultipathResilienceMode"]
	switch {
	case modeSet && mode != ec2VpcPeeringMultipathAlwaysOn:
		return set, &AWSError{
			Code:       "InvalidParameterValue",
			Message:    "Value (" + mode + ") for parameter MultipathResilienceMode is invalid. The valid value is " + ec2VpcPeeringMultipathAlwaysOn + ".",
			HTTPStatus: http.StatusBadRequest,
		}
	case modeSet && !opts.AllowMultipathResilience:
		return set, &AWSError{
			Code:       "InvalidParameterValue",
			Message:    "MultipathResilienceMode can be specified only when AllowMultipathResilience is true.",
			HTTPStatus: http.StatusBadRequest,
		}
	case modeSet:
		set = append(set, "MultipathResilienceMode")
	}
	if opts.AllowMultipathResilience {
		opts.MultipathResilienceMode = ec2VpcPeeringMultipathAlwaysOn
	} else {
		opts.MultipathResilienceMode = ""
	}
	return set, nil
}

// --- Create ---

// createVpcPeeringConnection requests a connection from the caller's VPC to PeerVpcId.
//
// VpcId and PeerVpcId each say "You must specify this parameter in the request" and are
// MissingParameter when absent, and a VpcId naming no VPC of the caller's is InvalidVpcID.NotFound.
// PeerOwnerId defaults to the caller's account and PeerRegion to the request's Region.
//
// The accepter VPC is looked up in its own account and Region. One that does not exist, or whose
// CIDR block overlaps the requester's — "If you create a VPC peering connection request between
// VPCs with overlapping CIDR blocks, the VPC peering connection has a status of failed" — makes a
// connection that is failed from the start, with [ec2VpcPeeringFailedMessage], since that message
// covers both. A live connection — requested, pending or active, and not expired — already between
// the two VPCs, either way round, is VpcPeeringConnectionAlreadyExists: "You cannot have more than
// one VPC peering connection between two VPCs at the same time" (VPC peering limitations), with the
// client-error table's gloss as the message.
//
// The request's TagSpecification.N tags, scoped to vpc-peering-connection, go on the requester's
// copy alone. RequesterPeeringConnectionOptions, which carries the multipath members alone, applies
// to the requester's side.
func (p *EC2Plugin) createVpcPeeringConnection(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	vpcID, peerVpcID := req.Params["VpcId"], req.Params["PeerVpcId"]
	if vpcID == "" {
		return nil, ec2MissingParameter("VpcId")
	}
	if peerVpcID == "" {
		return nil, ec2MissingParameter("PeerVpcId")
	}
	tags := ec2TagSpecificationTags(req.Params, "", ec2VpcPeeringResourceType)
	if awsErr := ec2CheckTagRules(tags); awsErr != nil {
		return nil, awsErr
	}
	if awsErr := ec2CheckTagLimit(nil, tags); awsErr != nil {
		return nil, awsErr
	}
	var requesterOpts EC2VpcPeeringOptions
	if _, awsErr := ec2VpcPeeringOptionsFromParams(req.Params, "RequesterPeeringConnectionOptions", ec2VpcPeeringCreateOptionMembers(), &requesterOpts); awsErr != nil {
		return nil, awsErr
	}
	peerOwner, peerRegion := req.Params["PeerOwnerId"], req.Params["PeerRegion"]
	if peerOwner == "" {
		peerOwner = reqCtx.AccountID
	}
	if peerRegion == "" {
		peerRegion = reqCtx.Region
	}

	ctx := context.Background()
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	requesterVPC, found, err := p.loadVPCRecord(ctx, reqCtx.AccountID, reqCtx.Region, vpcID)
	if err != nil {
		return nil, fmt.Errorf("ec2 createVpcPeeringConnection: %w", err)
	}
	if reqErr := ec2RequireNamedResource(ec2VPCIDKind, "VpcId", vpcID, found); reqErr != nil {
		return nil, reqErr
	}
	accepterVPC, accepterFound, err := p.loadVPCRecord(ctx, peerOwner, peerRegion, peerVpcID)
	if err != nil {
		return nil, fmt.Errorf("ec2 createVpcPeeringConnection: %w", err)
	}
	if exists, err := p.vpcPeeringBetween(ctx, reqCtx, vpcID, peerVpcID); err != nil {
		return nil, err
	} else if exists {
		return nil, &AWSError{
			Code:       "VpcPeeringConnectionAlreadyExists",
			Message:    "A VPC peering connection between the VPCs already exists.",
			HTTPStatus: http.StatusBadRequest,
		}
	}

	now := p.tc.Now().UTC()
	pcx := EC2VpcPeeringConnection{
		VpcPeeringConnectionID: generateVpcPeeringConnectionID(reqCtx.IDs),
		Requester: EC2VpcPeeringSide{
			OwnerID: reqCtx.AccountID, VpcID: vpcID, Region: reqCtx.Region,
			CidrBlock: requesterVPC.CIDRBlock, Options: requesterOpts,
		},
		Accepter:  EC2VpcPeeringSide{OwnerID: peerOwner, VpcID: peerVpcID, Region: peerRegion},
		Status:    ec2PcxPendingAcceptance,
		CreatedAt: now,
		ExpiresAt: now.Add(ec2VpcPeeringRequestLifetime),
		Tags:      tags,
	}
	if accepterFound {
		pcx.Accepter.CidrBlock = accepterVPC.CIDRBlock
	}
	if !accepterFound || ec2CIDRsOverlap(requesterVPC.CIDRBlock, accepterVPC.CIDRBlock) {
		pcx.Status = ec2PcxFailed
		pcx.FailureMessage = ec2VpcPeeringFailedMessage
	}
	if _, err := p.commitVpcPeering(ctx, pcx, pcx.requesterKey(), false); err != nil {
		return nil, fmt.Errorf("ec2 createVpcPeeringConnection: %w", err)
	}
	obs, err := p.peekVpcPeering(ctx, pcx)
	if err != nil {
		return nil, err
	}
	type response struct {
		XMLName xml.Name                   `xml:"CreateVpcPeeringConnectionResponse"`
		XMLNS   string                     `xml:"xmlns,attr"`
		Item    ec2VpcPeeringConnectionXML `xml:"vpcPeeringConnection"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: ec2XMLNS, Item: ec2VpcPeeringItem(reqCtx, pcx, obs)})
}

// loadVPCRecord reads a VPC in any account and Region, the accepter's included.
func (p *EC2Plugin) loadVPCRecord(ctx context.Context, accountID, region, vpcID string) (EC2VPC, bool, error) {
	var vpc EC2VPC
	key := "vpc:" + accountID + "/" + region + "/" + vpcID
	data, err := p.state.Get(ctx, ec2Namespace, key)
	if err != nil {
		return vpc, false, fmt.Errorf("get %s: %w", key, err)
	}
	if data == nil {
		return vpc, false, nil
	}
	if err := json.Unmarshal(data, &vpc); err != nil {
		return vpc, false, fmt.Errorf("unmarshal %s: %w", key, err)
	}
	return vpc, true, nil
}

// vpcPeeringBetween reports whether a live connection joins vpcA and vpcB, either way round. Every
// connection of the caller's VPC has a copy in the caller's account and Region, so that scope is
// the one scanned. Live is what the connection observes now ([ec2VpcPeeringLive]).
func (p *EC2Plugin) vpcPeeringBetween(ctx context.Context, reqCtx *RequestContext, vpcA, vpcB string) (bool, error) {
	exists := false
	err := p.scanCallerVpcPeerings(ctx, reqCtx, func(_ string, pcx EC2VpcPeeringConnection, obs ec2VpcPeeringObservation) {
		joins := (pcx.Requester.VpcID == vpcA && pcx.Accepter.VpcID == vpcB) ||
			(pcx.Requester.VpcID == vpcB && pcx.Accepter.VpcID == vpcA)
		exists = exists || (joins && ec2VpcPeeringLive(obs.Code))
	})
	return exists, err
}

// ec2VpcPeeringLive reports whether a connection reporting code is live — requested, pending,
// provisioning or active — rather than finished.
func ec2VpcPeeringLive(code string) bool {
	switch code {
	case ec2PcxInitiatingRequest, ec2PcxPendingAcceptance, ec2PcxProvisioning, ec2PcxActive:
		return true
	default:
		return false
	}
}

// --- Accept, reject, delete ---

// acceptVpcPeeringConnection accepts a pending request.
//
// API_AcceptVpcPeeringConnection: "the VPC peering connection must be in the pending-acceptance
// state, and you must be the owner of the peer VPC", and "For an inter-Region VPC peering connection
// request, you must accept the VPC peering connection in the Region of the accepter VPC." A caller
// that is not the accepter's account in the accepter's Region is OperationNotPermitted
// ([ec2VpcPeeringNotPermittedError]); a connection in another state is InvalidStateTransition. "If
// the requester allows multipath resilience, accepting the request also allows multipath resilience
// for the accepter VPC". A seed restarts its countdown here, so the next observations report
// provisioning.
func (p *EC2Plugin) acceptVpcPeeringConnection(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	id := req.Params["VpcPeeringConnectionId"]
	if id == "" {
		return nil, ec2MissingParameter("VpcPeeringConnectionId")
	}
	ctx := context.Background()
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	pcx, obs, key, err := p.callerVpcPeering(ctx, reqCtx, id)
	if err != nil {
		return nil, err
	}
	if !pcx.callerIsAccepter(reqCtx) {
		return nil, ec2VpcPeeringNotPermittedError(reqCtx.AccountID, "accept", id)
	}
	if obs.Code != ec2PcxPendingAcceptance {
		return nil, ec2VpcPeeringStateTransitionError(id, obs.Code, ec2PcxProvisioning)
	}
	pcx.Status = ec2PcxActive
	pcx.Accepted = true
	if pcx.Requester.Options.AllowMultipathResilience {
		pcx.Accepter.Options.AllowMultipathResilience = true
		pcx.Accepter.Options.MultipathResilienceMode = pcx.Requester.Options.MultipathResilienceMode
	}
	if _, err := p.commitVpcPeering(ctx, pcx, key, true); err != nil {
		return nil, fmt.Errorf("ec2 acceptVpcPeeringConnection: %w", err)
	}
	if obs, err = p.peekVpcPeering(ctx, pcx); err != nil {
		return nil, err
	}
	type response struct {
		XMLName xml.Name                   `xml:"AcceptVpcPeeringConnectionResponse"`
		XMLNS   string                     `xml:"xmlns,attr"`
		Item    ec2VpcPeeringConnectionXML `xml:"vpcPeeringConnection"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLNS: ec2XMLNS, Item: ec2VpcPeeringItem(reqCtx, pcx, obs)})
}

// rejectVpcPeeringConnection rejects a pending request. API_RejectVpcPeeringConnection: "The VPC
// peering connection must be in the pending-acceptance state". Only the accepter rejects, as only
// the accepter accepts.
func (p *EC2Plugin) rejectVpcPeeringConnection(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	id := req.Params["VpcPeeringConnectionId"]
	if id == "" {
		return nil, ec2MissingParameter("VpcPeeringConnectionId")
	}
	ctx := context.Background()
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	pcx, obs, key, err := p.callerVpcPeering(ctx, reqCtx, id)
	if err != nil {
		return nil, err
	}
	if !pcx.callerIsAccepter(reqCtx) {
		return nil, ec2VpcPeeringNotPermittedError(reqCtx.AccountID, "reject", id)
	}
	if obs.Code != ec2PcxPendingAcceptance {
		return nil, ec2VpcPeeringStateTransitionError(id, obs.Code, ec2PcxRejected)
	}
	pcx.Status = ec2PcxRejected
	pcx.StatusChangedAt = p.tc.Now().UTC()
	pcx.StatusChangedBy = reqCtx.AccountID
	if _, err := p.commitVpcPeering(ctx, pcx, key, false); err != nil {
		return nil, fmt.Errorf("ec2 rejectVpcPeeringConnection: %w", err)
	}
	return ec2VpcPeeringReturn("RejectVpcPeeringConnectionResponse")
}

// deleteVpcPeeringConnection deletes a connection.
//
// API_DeleteVpcPeeringConnection: "Either the owner of the requester VPC or the owner of the
// accepter VPC can delete the VPC peering connection if it's in the active state. The owner of the
// requester VPC can delete a VPC peering connection in the pending-acceptance state. You cannot
// delete a VPC peering connection that's in the failed or rejected state." The accepter of a
// pending request is OperationNotPermitted — it rejects instead — and any state but those two is
// InvalidStateTransition, "… to deleting", which Terraform reads as already deleted. A seed
// restarts its countdown here, so the next observations report deleting.
func (p *EC2Plugin) deleteVpcPeeringConnection(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	id := req.Params["VpcPeeringConnectionId"]
	if id == "" {
		return nil, ec2MissingParameter("VpcPeeringConnectionId")
	}
	ctx := context.Background()
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	pcx, obs, key, err := p.callerVpcPeering(ctx, reqCtx, id)
	if err != nil {
		return nil, err
	}
	switch obs.Code {
	case ec2PcxActive:
	case ec2PcxPendingAcceptance:
		if !pcx.callerIsRequester(reqCtx) {
			return nil, ec2VpcPeeringNotPermittedError(reqCtx.AccountID, "delete", id)
		}
	default:
		return nil, ec2VpcPeeringStateTransitionError(id, obs.Code, ec2PcxDeleting)
	}
	if _, err := p.markVpcPeeringDeleted(ctx, reqCtx, pcx, key); err != nil {
		return nil, fmt.Errorf("ec2 deleteVpcPeeringConnection: %w", err)
	}
	return ec2VpcPeeringReturn("DeleteVpcPeeringConnectionResponse")
}

// markVpcPeeringDeleted settles pcx deleted by the caller, writing both copies and restarting a
// seed's countdown as one change ([EC2Plugin.commitVpcPeering]), and returns the undo that takes
// it back.
func (p *EC2Plugin) markVpcPeeringDeleted(ctx context.Context, reqCtx *RequestContext, pcx EC2VpcPeeringConnection, key string) (ec2VpcPeeringUndo, error) {
	pcx.Status = ec2PcxDeleted
	pcx.StatusChangedAt = p.tc.Now().UTC()
	pcx.StatusChangedBy = reqCtx.AccountID
	return p.commitVpcPeering(ctx, pcx, key, true)
}

// ec2VpcPeeringReturn answers an operation whose response is `<return>true</return>`.
func ec2VpcPeeringReturn(root string) (*AWSResponse, error) {
	type response struct {
		XMLName xml.Name
		XMLNS   string `xml:"xmlns,attr"`
		Return  bool   `xml:"return"`
	}
	return ec2XMLResponse(http.StatusOK, response{XMLName: xml.Name{Local: root}, XMLNS: ec2XMLNS, Return: true})
}

// --- Options ---

// ec2PeeringConnectionOptionsXML is a PeeringConnectionOptions element. Only the members the
// request set are rendered, as API_ModifyVpcPeeringConnectionOptions' sample answers the one it
// was sent.
type ec2PeeringConnectionOptionsXML struct {
	AllowDNSResolutionFromRemoteVpc            *bool  `xml:"allowDnsResolutionFromRemoteVpc,omitempty"`
	AllowEgressFromLocalClassicLinkToRemoteVpc *bool  `xml:"allowEgressFromLocalClassicLinkToRemoteVpc,omitempty"`
	AllowEgressFromLocalVpcToRemoteClassicLink *bool  `xml:"allowEgressFromLocalVpcToRemoteClassicLink,omitempty"`
	AllowMultipathResilience                   *bool  `xml:"allowMultipathResilience,omitempty"`
	MultipathResilienceMode                    string `xml:"multipathResilienceMode,omitempty"`
}

// ec2PeeringConnectionOptionsFor renders the members of opts named in set.
func ec2PeeringConnectionOptionsFor(opts EC2VpcPeeringOptions, set []string) *ec2PeeringConnectionOptionsXML {
	if len(set) == 0 {
		return nil
	}
	out := &ec2PeeringConnectionOptionsXML{}
	for _, name := range set {
		switch name {
		case "AllowDnsResolutionFromRemoteVpc":
			out.AllowDNSResolutionFromRemoteVpc = &opts.AllowDNSResolutionFromRemoteVpc
		case "AllowEgressFromLocalClassicLinkToRemoteVpc":
			out.AllowEgressFromLocalClassicLinkToRemoteVpc = &opts.AllowEgressFromLocalClassicLinkToRemoteVpc
		case "AllowEgressFromLocalVpcToRemoteClassicLink":
			out.AllowEgressFromLocalVpcToRemoteClassicLink = &opts.AllowEgressFromLocalVpcToRemoteClassicLink
		case "AllowMultipathResilience":
			out.AllowMultipathResilience = &opts.AllowMultipathResilience
		}
	}
	out.MultipathResilienceMode = opts.MultipathResilienceMode
	return out
}

// modifyVpcPeeringConnectionOptions sets one or both sides' peering options.
//
// The connection must be active; one that is not is OperationNotPermitted with EC2's observed
// wording, "Peering pcx-… is not active. Peering options can be added only to active peerings." (the
// comment on hashicorp/terraform-provider-aws's acceptVPCPeeringConnection). Each side is modified
// by its own owner in its own Region: "For peered VPCs in different AWS accounts, each AWS account
// owner must initiate a separate request to modify the peering connection options. For inter-region
// peering connections, you must use the Region for the requester VPC to modify the requester VPC
// peering options and the Region for the accepter VPC to modify the accepter VPC peering options."
// Options for a side the caller is not are OperationNotPermitted, with substrate's own message.
//
// Allowing DNS resolution needs DNS hostnames on both VPCs, the client-error table's
// InvalidVpcPeeringConnectionState.DnsHostnamesDisabled: "To enable DNS hostname resolution for the
// VPC peering connection, DNS hostname support must be enabled for the VPCs." The check is of a
// request that sets AllowDnsResolutionFromRemoteVpc true, which is what that gloss covers, so a side
// can always turn DNS resolution off, and a request changing only another member is not refused
// for a resolution the connection already allows. A VPC that no longer exists is not consulted.
func (p *EC2Plugin) modifyVpcPeeringConnectionOptions(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	id := req.Params["VpcPeeringConnectionId"]
	if id == "" {
		return nil, ec2MissingParameter("VpcPeeringConnectionId")
	}
	ctx := context.Background()
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	pcx, obs, key, err := p.callerVpcPeering(ctx, reqCtx, id)
	if err != nil {
		return nil, err
	}
	if obs.Code != ec2PcxActive {
		return nil, &AWSError{
			Code:       "OperationNotPermitted",
			Message:    "Peering " + id + " is not active. Peering options can be added only to active peerings.",
			HTTPStatus: http.StatusBadRequest,
		}
	}
	type sideChange struct {
		name    string
		prefix  string
		side    *EC2VpcPeeringSide
		allowed bool
		set     []string
	}
	changes := []*sideChange{
		{name: "accepter", prefix: "AccepterPeeringConnectionOptions", side: &pcx.Accepter, allowed: pcx.callerIsAccepter(reqCtx)},
		{name: "requester", prefix: "RequesterPeeringConnectionOptions", side: &pcx.Requester, allowed: pcx.callerIsRequester(reqCtx)},
	}
	allowsDNS := false
	for _, c := range changes {
		set, awsErr := ec2VpcPeeringOptionsFromParams(req.Params, c.prefix, ec2VpcPeeringModifyOptionMembers(), &c.side.Options)
		if awsErr != nil {
			return nil, awsErr
		}
		if len(set) > 0 && !c.allowed {
			return nil, &AWSError{
				Code:       "OperationNotPermitted",
				Message:    "User " + reqCtx.AccountID + " cannot modify the " + c.name + " options of peering " + id,
				HTTPStatus: http.StatusBadRequest,
			}
		}
		c.set = set
		allowsDNS = allowsDNS || (slices.Contains(set, "AllowDnsResolutionFromRemoteVpc") && c.side.Options.AllowDNSResolutionFromRemoteVpc)
	}
	if allowsDNS {
		if awsErr := p.checkVpcPeeringDNSHostnames(ctx, pcx); awsErr != nil {
			return nil, awsErr
		}
	}
	if _, err := p.commitVpcPeering(ctx, pcx, key, false); err != nil {
		return nil, fmt.Errorf("ec2 modifyVpcPeeringConnectionOptions: %w", err)
	}
	type response struct {
		XMLName   xml.Name                        `xml:"ModifyVpcPeeringConnectionOptionsResponse"`
		XMLNS     string                          `xml:"xmlns,attr"`
		Accepter  *ec2PeeringConnectionOptionsXML `xml:"accepterPeeringConnectionOptions,omitempty"`
		Requester *ec2PeeringConnectionOptionsXML `xml:"requesterPeeringConnectionOptions,omitempty"`
	}
	return ec2XMLResponse(http.StatusOK, response{
		XMLNS:     ec2XMLNS,
		Accepter:  ec2PeeringConnectionOptionsFor(pcx.Accepter.Options, changes[0].set),
		Requester: ec2PeeringConnectionOptionsFor(pcx.Requester.Options, changes[1].set),
	})
}

// checkVpcPeeringDNSHostnames refuses DNS resolution over a connection one of whose VPCs has DNS
// hostnames disabled; see [EC2Plugin.modifyVpcPeeringConnectionOptions].
func (p *EC2Plugin) checkVpcPeeringDNSHostnames(ctx context.Context, pcx EC2VpcPeeringConnection) error {
	for _, side := range []EC2VpcPeeringSide{pcx.Requester, pcx.Accepter} {
		vpc, found, err := p.loadVPCRecord(ctx, side.OwnerID, side.Region, side.VpcID)
		if err != nil {
			return fmt.Errorf("ec2 modifyVpcPeeringConnectionOptions: %w", err)
		}
		if found && !vpc.EnableDNSHostnames {
			return &AWSError{
				Code:       "InvalidVpcPeeringConnectionState.DnsHostnamesDisabled",
				Message:    "To enable DNS hostname resolution for the VPC peering connection, DNS hostname support must be enabled for the VPCs.",
				HTTPStatus: http.StatusBadRequest,
			}
		}
	}
	return nil
}

// --- Describe ---

// ec2VpcPeeringFilterSpec is DescribeVpcPeeringConnections' filter set, from
// https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_DescribeVpcPeeringConnections.html.
// Every documented name is evaluated.
func ec2VpcPeeringFilterSpec() ec2FilterSpec {
	return ec2FilterSpec{
		tagValueFilter: true,
		evaluated: []string{
			"accepter-vpc-info.cidr-block", "accepter-vpc-info.owner-id", "accepter-vpc-info.vpc-id",
			"expiration-time",
			"requester-vpc-info.cidr-block", "requester-vpc-info.owner-id", "requester-vpc-info.vpc-id",
			"status-code", "status-message", "tag-key", "vpc-peering-connection-id",
		},
	}
}

// ec2VpcPeeringMatchesFilters reports whether a connection, as observed, satisfies every filter.
// A filter matches what the connection renders ([ec2VpcPeeringItem]), so a member it does not
// carry — the accepter's CIDR block before the accept, expirationTime once accepted — matches no
// value, `*` included.
func ec2VpcPeeringMatchesFilters(pcx EC2VpcPeeringConnection, obs ec2VpcPeeringObservation, filters map[string][]string) bool {
	for name, values := range filters {
		if matched, isTag := ec2TagFilterMatch(pcx.Tags, name, values); isTag {
			if !matched {
				return false
			}
			continue
		}
		var v string
		switch name {
		case "accepter-vpc-info.cidr-block":
			if pcx.Accepted {
				v = pcx.Accepter.CidrBlock
			}
		case "accepter-vpc-info.owner-id":
			v = pcx.Accepter.OwnerID
		case "accepter-vpc-info.vpc-id":
			v = pcx.Accepter.VpcID
		case "expiration-time":
			if ec2VpcPeeringRendersExpiry(obs.Code) {
				v = pcx.ExpiresAt.Format(ec2VpcPeeringTimeFormat)
			}
		case "requester-vpc-info.cidr-block":
			v = pcx.Requester.CidrBlock
		case "requester-vpc-info.owner-id":
			v = pcx.Requester.OwnerID
		case "requester-vpc-info.vpc-id":
			v = pcx.Requester.VpcID
		case "status-code":
			v = obs.Code
		case "status-message":
			v = obs.Message
		case "vpc-peering-connection-id":
			v = pcx.VpcPeeringConnectionID
		default:
			continue
		}
		if v == "" || !ec2FilterAccepts(values, v) {
			return false
		}
	}
	return true
}

// describeVpcPeeringConnections lists the connections the caller sees in its account and Region.
//
// VpcPeeringConnectionId.N resolves each ID through [ec2VpcPeeringConnectionIDKind]; MaxResults is
// the published 5–1000 with NextToken, and the page states no rule against combining it with IDs.
// A connection the ID list leaves out is not observed, and one the caller no longer sees is left
// out as if it did not exist — naming it is NotFound — and not observed either, so polling one
// connection never spends another's seeded countdown. Every other connection is observed, its
// countdown advanced, before the filters run, for the reason [EC2Plugin.describeNatGateways]
// records ([EC2Plugin.readVpcPeering]).
func (p *EC2Plugin) describeVpcPeeringConnections(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	maxResults, awsErr := ec2MaxResults(req.Params, ec2MinPublishedMaxResults, ec2MaxPublishedMaxResults1000)
	if awsErr != nil {
		return nil, awsErr
	}
	offset, awsErr := ec2NextTokenOffset(req.Params)
	if awsErr != nil {
		return nil, awsErr
	}
	ids := newEC2IDFilter(extractIndexedParams(req.Params, "VpcPeeringConnectionId"), ec2VpcPeeringConnectionIDKind)
	if err := ids.validate(); err != nil {
		return nil, err
	}
	if err := ec2VpcPeeringFilterSpec().check(req.Params); err != nil {
		return nil, err
	}
	filters := extractEC2Filters(req.Params)
	ctx := context.Background()
	keys, err := p.state.List(ctx, ec2Namespace, ec2StatePrefix("pcx", reqCtx.AccountID, reqCtx.Region))
	if err != nil {
		return nil, fmt.Errorf("ec2 describeVpcPeeringConnections: %w", err)
	}
	var items []ec2VpcPeeringConnectionXML
	for _, key := range keys {
		if !ids.wants(ec2StateKeyTail(key)) {
			continue
		}
		r, readErr := p.readVpcPeering(ctx, reqCtx, key, true)
		if readErr != nil {
			return nil, fmt.Errorf("ec2 describeVpcPeeringConnections: %w", readErr)
		}
		if !r.visible || !ids.match(r.pcx.VpcPeeringConnectionID) {
			continue
		}
		if ec2VpcPeeringMatchesFilters(r.pcx, r.obs, filters) {
			items = append(items, ec2VpcPeeringItem(reqCtx, r.pcx, r.obs))
		}
	}
	if err := ids.unresolved(); err != nil {
		return nil, err
	}
	type response struct {
		XMLName   xml.Name                     `xml:"DescribeVpcPeeringConnectionsResponse"`
		XMLNS     string                       `xml:"xmlns,attr"`
		Items     []ec2VpcPeeringConnectionXML `xml:"vpcPeeringConnectionSet>item"`
		NextToken string                       `xml:"nextToken,omitempty"`
	}
	resp := response{XMLNS: ec2XMLNS}
	resp.Items, resp.NextToken = ec2Page(items, offset, maxResults)
	return ec2XMLResponse(http.StatusOK, resp)
}

// --- Rendering ---

// ec2VpcPeeringConnectionXML is a VpcPeeringConnection element, its members in the order the
// published samples render them.
type ec2VpcPeeringConnectionXML struct {
	VpcPeeringConnectionID    string                  `xml:"vpcPeeringConnectionId"`
	RequesterVpcInfo          ec2VpcPeeringVpcInfoXML `xml:"requesterVpcInfo"`
	AccepterVpcInfo           ec2VpcPeeringVpcInfoXML `xml:"accepterVpcInfo"`
	Status                    ec2VpcPeeringStatusXML  `xml:"status"`
	ExpirationTime            string                  `xml:"expirationTime,omitempty"`
	Tags                      ec2TagSetXML            `xml:"tagSet"`
	MultipathResilienceStatus string                  `xml:"multipathResilienceStatus,omitempty"`
}

// ec2VpcPeeringVpcInfoXML is a VpcPeeringConnectionVpcInfo element.
type ec2VpcPeeringVpcInfoXML struct {
	OwnerID        string                   `xml:"ownerId"`
	VpcID          string                   `xml:"vpcId"`
	CidrBlock      string                   `xml:"cidrBlock,omitempty"`
	CidrBlockSet   *ec2VpcPeeringCidrSetXML `xml:"cidrBlockSet,omitempty"`
	PeeringOptions *ec2VpcPeeringOptionsXML `xml:"peeringOptions,omitempty"`
	Region         string                   `xml:"region"`
}

// ec2VpcPeeringCidrSetXML is a cidrBlockSet.
type ec2VpcPeeringCidrSetXML struct {
	Items []struct {
		CidrBlock string `xml:"cidrBlock"`
	} `xml:"item"`
}

// ec2VpcPeeringOptionsXML is a VpcPeeringConnectionOptionsDescription element.
type ec2VpcPeeringOptionsXML struct {
	AllowEgressFromLocalClassicLinkToRemoteVpc bool   `xml:"allowEgressFromLocalClassicLinkToRemoteVpc"`
	AllowEgressFromLocalVpcToRemoteClassicLink bool   `xml:"allowEgressFromLocalVpcToRemoteClassicLink"`
	AllowDNSResolutionFromRemoteVpc            bool   `xml:"allowDnsResolutionFromRemoteVpc"`
	AllowMultipathResilience                   bool   `xml:"allowMultipathResilience"`
	MultipathResilienceMode                    string `xml:"multipathResilienceMode,omitempty"`
}

// ec2VpcPeeringStatusXML is a VpcPeeringConnectionStateReason element.
type ec2VpcPeeringStatusXML struct {
	Code    string `xml:"code"`
	Message string `xml:"message,omitempty"`
}

// ec2VpcPeeringItem renders a connection as the caller sees it.
//
// "CIDR block information is only returned when describing an active VPC peering connection"
// (VpcPeeringConnection's accepterVpcInfo), and every published sample renders the requester's
// block from the request on, so the accepter's is rendered once the connection is accepted and the
// requester's always. A side's peeringOptions are rendered to that side's owner in its Region — the
// samples render the caller's side alone, each side modifies its own, and a connection within one
// account and Region renders both — and the accepter's only once accepted. region is rendered on
// both sides; Terraform reads the accepter's as peer_region. expirationTime is rendered while the
// request is unaccepted, as the samples do, and multipathResilienceStatus for an inter-Region
// connection, the only kind multipath resilience applies to.
func ec2VpcPeeringItem(reqCtx *RequestContext, pcx EC2VpcPeeringConnection, obs ec2VpcPeeringObservation) ec2VpcPeeringConnectionXML {
	item := ec2VpcPeeringConnectionXML{
		VpcPeeringConnectionID: pcx.VpcPeeringConnectionID,
		RequesterVpcInfo:       ec2VpcPeeringVpcInfo(pcx.Requester, true, pcx.callerIsRequester(reqCtx)),
		AccepterVpcInfo:        ec2VpcPeeringVpcInfo(pcx.Accepter, pcx.Accepted, pcx.Accepted && pcx.callerIsAccepter(reqCtx)),
		Status:                 ec2VpcPeeringStatusXML(obs),
		Tags:                   ec2TagSetXML{Items: ec2TagItems(pcx.Tags)},
	}
	if ec2VpcPeeringRendersExpiry(obs.Code) {
		item.ExpirationTime = pcx.ExpiresAt.Format(ec2VpcPeeringTimeFormat)
	}
	if pcx.Requester.Region != pcx.Accepter.Region {
		switch requester, accepter := pcx.Requester.Options.AllowMultipathResilience, pcx.Accepter.Options.AllowMultipathResilience; {
		case requester && accepter:
			item.MultipathResilienceStatus = "enabled"
		case requester || accepter:
			item.MultipathResilienceStatus = "pending"
		default:
			item.MultipathResilienceStatus = "disabled"
		}
	}
	return item
}

// ec2VpcPeeringRendersExpiry reports whether a connection reporting code renders expirationTime:
// while its request is unaccepted, and once that request has expired.
func ec2VpcPeeringRendersExpiry(code string) bool {
	switch code {
	case ec2PcxInitiatingRequest, ec2PcxPendingAcceptance, ec2PcxExpired:
		return true
	default:
		return false
	}
}

// ec2VpcPeeringVpcInfo renders one side, with its CIDR block when withCIDR and its peering
// options when withOptions.
func ec2VpcPeeringVpcInfo(side EC2VpcPeeringSide, withCIDR, withOptions bool) ec2VpcPeeringVpcInfoXML {
	info := ec2VpcPeeringVpcInfoXML{OwnerID: side.OwnerID, VpcID: side.VpcID, Region: side.Region}
	if withCIDR && side.CidrBlock != "" {
		info.CidrBlock = side.CidrBlock
		info.CidrBlockSet = &ec2VpcPeeringCidrSetXML{Items: []struct {
			CidrBlock string `xml:"cidrBlock"`
		}{{CidrBlock: side.CidrBlock}}}
	}
	if withOptions {
		info.PeeringOptions = &ec2VpcPeeringOptionsXML{
			AllowEgressFromLocalClassicLinkToRemoteVpc: side.Options.AllowEgressFromLocalClassicLinkToRemoteVpc,
			AllowEgressFromLocalVpcToRemoteClassicLink: side.Options.AllowEgressFromLocalVpcToRemoteClassicLink,
			AllowDNSResolutionFromRemoteVpc:            side.Options.AllowDNSResolutionFromRemoteVpc,
			AllowMultipathResilience:                   side.Options.AllowMultipathResilience,
			MultipathResilienceMode:                    side.Options.MultipathResilienceMode,
		}
	}
	return info
}

// --- Routes and VPC deletes ---

// vpcPeeringRouteState resolves a route's VpcPeeringConnectionId for [EC2Plugin.resolveRouteTarget],
// for a route written to rtb.
//
// A connection the caller has no copy of, or no longer sees, is
// InvalidVpcPeeringConnectionID.NotFound, and a malformed ID InvalidVpcPeeringConnectionId.Malformed,
// as a NAT gateway's or an instance's are. A connection whose caller's side is not rtb's VPC is
// InvalidParameterValue, with EC2's observed wording, "route table rtb-73011816 and network gateway
// pcx-e0f00089 belong to different networks" (hashicorp/terraform#2185); the caller's side of a
// connection within one account and Region is either VPC. The state is
// [ec2VpcPeeringRouteStateFor]'s.
func (p *EC2Plugin) vpcPeeringRouteState(reqCtx *RequestContext, rtb EC2RouteTable, id string) (string, error) {
	pcx, obs, _, err := p.callerVpcPeering(context.Background(), reqCtx, id)
	if err != nil {
		return "", err
	}
	joins := (pcx.callerIsRequester(reqCtx) && pcx.Requester.VpcID == rtb.VPCID) ||
		(pcx.callerIsAccepter(reqCtx) && pcx.Accepter.VpcID == rtb.VPCID)
	if !joins {
		return "", &AWSError{
			Code:       "InvalidParameterValue",
			Message:    "route table " + rtb.RouteTableID + " and network gateway " + id + " belong to different networks",
			HTTPStatus: http.StatusBadRequest,
		}
	}
	return ec2VpcPeeringRouteStateFor(obs.Code), nil
}

// ec2VpcPeeringRouteStateFor returns the state of a route to a connection reporting code: active
// while the connection is active, and blackhole, API_Route's state for a target that "isn't
// available", otherwise. "You can add a route for a VPC peering connection that's in the
// pending-acceptance state. However, the route has a state of blackhole, and has no effect until
// the VPC peering connection is in the active state" (VPC Peering Guide, "Update your route tables
// for a VPC peering connection"), so a route to a requested, pending or provisioning connection is
// blackhole, as is one to a finished connection.
func ec2VpcPeeringRouteStateFor(code string) string {
	if code == ec2PcxActive {
		return ec2RouteActive
	}
	return ec2RouteBlackhole
}

// refreshVpcPeeringRouteStates sets each of rtb's routes to a VPC peering connection to the state
// [ec2VpcPeeringRouteStateFor] gives for what the connection observes now, spending no observation.
// A connection the caller no longer sees leaves its route blackhole.
//
// A route to a peering connection is the one route whose state is decided when it is read rather
// than when it is written: the guide's pending route "has no effect until the VPC peering
// connection is in the active state", so the route turns active with the accept, and blackhole
// again with a delete, a rejection or an expiry, without a write to the route table. A route to
// any other target keeps the state it was written with (#1552). rtb is one of the caller's.
func (p *EC2Plugin) refreshVpcPeeringRouteStates(ctx context.Context, reqCtx *RequestContext, rtb *EC2RouteTable) error {
	for i := range rtb.Routes {
		id := rtb.Routes[i].VpcPeeringConnectionID
		if id == "" {
			continue
		}
		r, err := p.readVpcPeering(ctx, reqCtx, ec2VpcPeeringKey(reqCtx.AccountID, reqCtx.Region, id), false)
		if err != nil {
			return fmt.Errorf("ec2 route to %s: %w", id, err)
		}
		state := ec2RouteBlackhole
		if r.visible {
			state = ec2VpcPeeringRouteStateFor(r.obs.Code)
		}
		rtb.Routes[i].State = state
	}
	return nil
}

// vpcPeeringHoldsVPC reports whether a connection holds vpcID against DeleteVpc: "You cannot delete
// a VPC for which you have a pending-acceptance request from a VPC in another account. You must
// first reject the VPC peering connection request." (VPC Peering Guide, "Delete a VPC peering
// connection"). The caller holds sgMu.
func (p *EC2Plugin) vpcPeeringHoldsVPC(ctx context.Context, reqCtx *RequestContext, vpcID string) (bool, error) {
	held := false
	err := p.scanCallerVpcPeerings(ctx, reqCtx, func(_ string, pcx EC2VpcPeeringConnection, obs ec2VpcPeeringObservation) {
		pending := obs.Code == ec2PcxPendingAcceptance || obs.Code == ec2PcxInitiatingRequest
		held = held || (pending && !pcx.sameAccount() && pcx.Accepter.VpcID == vpcID && pcx.callerIsAccepter(reqCtx))
	})
	return held, err
}

// deleteVPCPeeringConnections deletes the live connections of a VPC DeleteVpc is deleting: the
// guide's "Deleting a VPC ... that's part of an active VPC peering connection also deletes the VPC
// peering connection", and "If you have requested a VPC peering connection with a VPC in another
// account, and you delete your VPC before the other party has accepted the request, the VPC peering
// connection is also deleted." The caller holds sgMu and has already found the VPC free of a
// request [EC2Plugin.vpcPeeringHoldsVPC] refuses on.
//
// The connections are marked before the VPC's own records go, and the returned undo takes every
// mark back — each copy and each countdown as it was — for a DeleteVpc whose own deletes then
// fail. undo returns its cause joined with any restore that failed. A mark that fails part way
// takes back the marks already made before it returns, so a refused DeleteVpc leaves the VPC and
// its connections as they were, and a VPC that is gone leaves none of them live.
func (p *EC2Plugin) deleteVPCPeeringConnections(ctx context.Context, reqCtx *RequestContext, vpcID string) (undo func(cause error) error, err error) {
	type doomed struct {
		key string
		pcx EC2VpcPeeringConnection
	}
	var deletes []doomed
	err = p.scanCallerVpcPeerings(ctx, reqCtx, func(key string, pcx EC2VpcPeeringConnection, obs ec2VpcPeeringObservation) {
		mine := (pcx.Requester.VpcID == vpcID && pcx.callerIsRequester(reqCtx)) ||
			(pcx.Accepter.VpcID == vpcID && pcx.callerIsAccepter(reqCtx))
		if mine && ec2VpcPeeringLive(obs.Code) {
			deletes = append(deletes, doomed{key: key, pcx: pcx})
		}
	})
	if err != nil {
		return nil, err
	}
	var marks []ec2VpcPeeringUndo
	undo = func(cause error) error {
		errs := []error{cause}
		for i := len(marks) - 1; i >= 0; i-- {
			if err := p.undoVpcPeering(ctx, marks[i]); err != nil {
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}
	for _, d := range deletes {
		mark, err := p.markVpcPeeringDeleted(ctx, reqCtx, d.pcx, d.key)
		if err != nil {
			return nil, undo(fmt.Errorf("ec2 deleteVpc peering connection %s: %w", d.pcx.VpcPeeringConnectionID, err))
		}
		marks = append(marks, mark)
	}
	return undo, nil
}

// scanCallerVpcPeerings visits every copy in the caller's account and Region with what it would
// observe now, spending no observation ([EC2Plugin.readVpcPeering]).
func (p *EC2Plugin) scanCallerVpcPeerings(ctx context.Context, reqCtx *RequestContext, visit func(key string, pcx EC2VpcPeeringConnection, obs ec2VpcPeeringObservation)) error {
	keys, err := p.state.List(ctx, ec2Namespace, ec2StatePrefix("pcx", reqCtx.AccountID, reqCtx.Region))
	if err != nil {
		return fmt.Errorf("ec2 vpc peering connections: %w", err)
	}
	for _, key := range keys {
		r, err := p.readVpcPeering(ctx, reqCtx, key, false)
		if err != nil {
			return fmt.Errorf("ec2 vpc peering connections: %w", err)
		}
		if r.found {
			visit(key, r.pcx, r.obs)
		}
	}
	return nil
}

// vpcPeeringTagsHidden reports whether DescribeTags leaves out the copy at key: one the caller
// no longer sees, as DescribeVpcPeeringConnections leaves it out ([EC2Plugin.readVpcPeering]). A
// copy that cannot be read or decoded, or whose seed cannot be read, is left out, as
// [EC2Plugin.scanTags] skips any record it cannot read.
func (p *EC2Plugin) vpcPeeringTagsHidden(ctx context.Context, reqCtx *RequestContext, key string) bool {
	r, err := p.readVpcPeering(ctx, reqCtx, key, false)
	return err != nil || !r.visible
}

// --- Seeds ---

// ec2VpcPeeringCtrlNamespace is the state namespace of the VPC peering progression's seeds, the
// kind's own (see [progression]).
const ec2VpcPeeringCtrlNamespace = "ec2-pcx-ctrl"

// ec2VpcPeeringProgression is a seeded progression of a VPC peering connection's status, on the
// shared [progression] helper and in the shape of [ec2NatGatewayProgression].
//
// Unseeded, a connection is observed in the state each operation settles at once: born
// pending-acceptance, active from its accept, deleted from its delete. A seed with
// pendingObservations above zero makes each transition observable for that many
// DescribeVpcPeeringConnections observations: a requested connection reports State (default
// initiating-request) and then FinalState (default the state its create settled); an accept
// restarts the countdown, which then reports provisioning before active, and a delete restarts
// it again, reporting deleting before deleted. FinalState failed is the seedable failure, with
// StatusMessage (default [ec2VpcPeeringFailedMessage]), visible to the requester while the seed
// governs it. A seed governs what an observation reports and never rewrites the record, and the
// operations decide from the same observation, so a request still initiating cannot yet be
// accepted.
type ec2VpcPeeringProgression struct {
	// VpcPeeringConnectionID is the connection the seed applies to, or "*" for any.
	VpcPeeringConnectionID string `json:"vpcPeeringConnectionId"`

	// PendingObservations is the number of observations that report each transitional state.
	PendingObservations int `json:"pendingObservations"`

	// State is what a requested connection reports while the countdown runs. Defaults to
	// initiating-request, the only state before pending-acceptance the lifecycle publishes.
	State string `json:"state"`

	// FinalState is what a requested connection reports once the countdown is exhausted:
	// pending-acceptance or failed. Defaults to the state its create settled.
	FinalState string `json:"finalState"`

	// StatusMessage is the status message of a seeded failure.
	StatusMessage string `json:"statusMessage"`
}

// ec2VpcPeeringProgressions is the VPC peering kind's seeded countdown.
var ec2VpcPeeringProgressions = newProgression[ec2VpcPeeringProgression](ec2VpcPeeringCtrlNamespace, "vpcPeeringConnectionId", "pendingObservations")

// progressionID implements [progressionSeed].
func (seed ec2VpcPeeringProgression) progressionID() string { return seed.VpcPeeringConnectionID }

// progressionObservations implements [progressionSeed].
func (seed ec2VpcPeeringProgression) progressionObservations() int {
	return seed.PendingObservations
}

// validateProgression implements [progressionSeed]: State must be initiating-request and
// FinalState pending-acceptance or failed, and a status message is accepted only with a failed
// final state.
func (seed ec2VpcPeeringProgression) validateProgression() error {
	if err := progressionStates("VPC peering connection", []string{ec2PcxInitiatingRequest}, seed.State); err != nil {
		return err
	}
	if err := progressionStates("VPC peering connection final", []string{ec2PcxPendingAcceptance, ec2PcxFailed}, seed.FinalState); err != nil {
		return err
	}
	if seed.StatusMessage != "" && seed.FinalState != ec2PcxFailed {
		return fmt.Errorf("statusMessage applies only to finalState %q", ec2PcxFailed)
	}
	return nil
}

// handleEC2SeedVpcPeeringState handles POST /v1/ec2/vpc-peering-connection-state. Body:
// {"vpcPeeringConnectionId","pendingObservations","state","finalState","statusMessage"}.
func (s *Server) handleEC2SeedVpcPeeringState(w http.ResponseWriter, r *http.Request) {
	ec2VpcPeeringProgressions.serveSeed(w, r, s.state, s.logger)
}

// handleEC2ClearVpcPeeringState handles DELETE /v1/ec2/vpc-peering-connection-state. With
// ?vpcPeeringConnectionId=... it removes that seed; without it removes all.
func (s *Server) handleEC2ClearVpcPeeringState(w http.ResponseWriter, r *http.Request) {
	ec2VpcPeeringProgressions.serveClear(w, r, s.state, s.logger)
}
