package emulator

import (
	"context"
	"fmt"
	"net/http"
)

// ec2VpcEndpointCtrlNamespace is the state namespace for VPC endpoint control-plane (seed) data, the
// endpoint kind's own, so a prefix-sweeping DELETE of these seeds cannot clear another kind's (see
// [progression]).
const ec2VpcEndpointCtrlNamespace = "ec2-vpce-ctrl"

// ec2VpcEndpointProgression is a seeded progression of a VPC endpoint's state (#1718), on the
// shared [progression] helper and in the shape of [ec2NatGatewayProgression].
//
// The Terraform AWS provider waits on every endpoint it creates or modifies — pending until
// available or pendingAcceptance — and on every one it deletes, through deleting and deleted until
// the endpoint is gone; AWS's CreateVpcEndpoint sample for an interface endpoint answers
// `<state>pending</state>`. Substrate's record settles available at once, so the default count is
// zero and an unseeded endpoint reads available from its create on. A seed makes the transitions
// observable: pendingObservations DescribeVpcEndpoints observations report State (default pending)
// before the endpoint reports FinalState (default available). CreateVpcEndpoint and
// ModifyVpcEndpoint start the countdown; DeleteVpcEndpoints restarts it, and the same count then
// reports deleting before deleted. As for every progression, the seed governs what an observation
// reports and never rewrites the record.
//
// FinalState may be any outcome the endpoint states enumerate that a consumer's wait loop has to
// handle: failed, rejected, expired, partial, or pendingAcceptance, which an endpoint to a service
// requiring acceptance reports. FailureCode and FailureMessage, with finalState failed, render as
// the endpoint's lastError, which the provider's waiter reports when an endpoint fails; with
// neither set a failed endpoint carries no lastError.
type ec2VpcEndpointProgression struct {
	// VpcEndpointID is the endpoint the seed applies to, or "*" for any.
	VpcEndpointID string `json:"vpcEndpointId"`

	// PendingObservations is the number of DescribeVpcEndpoints observations that report State (or
	// deleting, after a delete) before the endpoint reaches FinalState (or deleted).
	PendingObservations int `json:"pendingObservations"`

	// State is what a creating or modified endpoint reports while the countdown runs: pending
	// (the default) or pendingAcceptance.
	State string `json:"state"`

	// FinalState is what it reports once the countdown is exhausted. Defaults to available.
	FinalState string `json:"finalState"`

	// FailureCode and FailureMessage are rendered as lastError when the endpoint reports failed.
	FailureCode    string `json:"failureCode"`
	FailureMessage string `json:"failureMessage"`
}

// ec2VpcEndpointProgressions is the endpoint kind's seeded countdown, in
// [ec2VpcEndpointCtrlNamespace]. Its counters are per endpoint even under the "*" wildcard.
var ec2VpcEndpointProgressions = newProgression[ec2VpcEndpointProgression](ec2VpcEndpointCtrlNamespace, "vpcEndpointId", "pendingObservations")

// progressionID implements [progressionSeed].
func (seed ec2VpcEndpointProgression) progressionID() string { return seed.VpcEndpointID }

// progressionObservations implements [progressionSeed].
func (seed ec2VpcEndpointProgression) progressionObservations() int {
	return seed.PendingObservations
}

// validateProgression implements [progressionSeed]: State is one of the two transient states an
// endpoint passes through on its way to a final one, FinalState one of the outcomes, both from
// VpcEndpoint.state's values, and a failure code or message comes only with finalState failed.
func (seed ec2VpcEndpointProgression) validateProgression() error {
	if err := progressionStates("VPC endpoint", []string{"pending", "pendingAcceptance"}, seed.State); err != nil {
		return err
	}
	if err := progressionStates("VPC endpoint final", []string{
		ec2VpcEndpointAvailable, "pendingAcceptance", "failed", "rejected", "expired", "partial",
	}, seed.FinalState); err != nil {
		return err
	}
	if (seed.FailureCode != "" || seed.FailureMessage != "") && seed.FinalState != "failed" {
		return fmt.Errorf("failureCode and failureMessage apply only to finalState %q", "failed")
	}
	return nil
}

// ec2VpcEndpointObservation is what one observation of an endpoint reports.
type ec2VpcEndpointObservation struct {
	State          string
	FailureCode    string
	FailureMessage string
}

// observation returns what the seen-th observation of a seeded endpoint reports, counting from
// zero. A deleted record selects the deleting transition.
func (seed ec2VpcEndpointProgression) observation(ep EC2VpcEndpoint, seen int) ec2VpcEndpointObservation {
	if ep.State == ec2VpcEndpointDeleted {
		state, _ := countdownState(seen, seed.PendingObservations, "", "", ec2VpcEndpointDeleting, ec2VpcEndpointDeleted)
		return ec2VpcEndpointObservation{State: state}
	}
	state, _ := countdownState(seen, seed.PendingObservations, seed.State, seed.FinalState, "pending", ep.State)
	if state != "failed" {
		return ec2VpcEndpointObservation{State: state}
	}
	return ec2VpcEndpointObservation{State: state, FailureCode: seed.FailureCode, FailureMessage: seed.FailureMessage}
}

// peekVpcEndpointState reports what the endpoint would observe now without spending an
// observation, for CreateVpcEndpoint's answer and a ClientToken retry, neither of which is a poll.
func (p *EC2Plugin) peekVpcEndpointState(ep EC2VpcEndpoint) (ec2VpcEndpointObservation, error) {
	seed, seen, err := ec2VpcEndpointProgressions.peek(context.Background(), p.state, ep.VpcEndpointID)
	if err != nil {
		return ec2VpcEndpointObservation{}, fmt.Errorf("ec2 peekVpcEndpointState: %w", err)
	}
	if seed == nil {
		return ec2VpcEndpointObservation{State: ep.State}, nil
	}
	return seed.observation(ep, seen), nil
}

// observeVpcEndpointState reports what this DescribeVpcEndpoints observation of the endpoint sees,
// and spends one observation, under [EC2Plugin.seedMu].
func (p *EC2Plugin) observeVpcEndpointState(ep EC2VpcEndpoint) (ec2VpcEndpointObservation, error) {
	seed, seen, err := ec2VpcEndpointProgressions.observe(context.Background(), p.state, &p.seedMu, ep.VpcEndpointID)
	if err != nil {
		return ec2VpcEndpointObservation{}, fmt.Errorf("ec2 observeVpcEndpointState: %w", err)
	}
	if seed == nil {
		return ec2VpcEndpointObservation{State: ep.State}, nil
	}
	return seed.observation(ep, seen), nil
}

// handleEC2SeedVpcEndpointState handles POST /v1/ec2/vpc-endpoint-state. Body:
// {"vpcEndpointId","pendingObservations","state","finalState","failureCode","failureMessage"}.
// Seeding resets the countdown of every endpoint the seed governs.
func (s *Server) handleEC2SeedVpcEndpointState(w http.ResponseWriter, r *http.Request) {
	ec2VpcEndpointProgressions.serveSeed(w, r, s.state, s.logger)
}

// handleEC2ClearVpcEndpointState handles DELETE /v1/ec2/vpc-endpoint-state. With ?vpcEndpointId=…
// it removes that seed; without it removes all, and the countdowns they governed.
func (s *Server) handleEC2ClearVpcEndpointState(w http.ResponseWriter, r *http.Request) {
	ec2VpcEndpointProgressions.serveClear(w, r, s.state, s.logger)
}
