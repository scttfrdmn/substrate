package e2e_test

import (
	"fmt"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
)

// journeyEpoch is the instant the journeys that run under emulator.RunTwice pin the clock at
// (#1628).
//
// Each such journey runs twice, against two fresh servers in deterministic-run mode, and fails
// unless the two recorded the same events with byte-identical response bodies. That is the
// conformance check deterministic-run mode (#1598) promises and its own acceptance test covers
// for only a handful of operations: a body whose order comes from iterating a Go map, on a path
// nobody audited, shows up here as a difference between the runs.
//
// A journey qualifies when it starts its own server, issues its requests one at a time, and
// neither reads the wall clock nor moves the simulated one. The journeys that share TestMain's
// server, run requests concurrently, or exercise the clock itself (time travel, the vCPU quota
// window) are left as they are.
var journeyEpoch = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// journeyTokens is an ec2.IdempotencyTokenProvider handing out journey-token-1, journey-token-2
// and so on, so a RunTwice journey sends the same ClientToken on each run.
//
// The SDK fills an unset idempotency token, such as RunInstances' ClientToken, with a random UUID.
// EC2 records the token and echoes it as clientToken (#1758), so the SDK's default would put a
// different value in each run's state and response bodies, which RunTwice reports as differences.
// Each token is distinct, so two launches in one journey stay two launches.
type journeyTokens struct{ n atomic.Int64 }

// GetIdempotencyToken returns the next token.
func (p *journeyTokens) GetIdempotencyToken() (string, error) {
	return fmt.Sprintf("journey-token-%d", p.n.Add(1)), nil
}

// journeyEC2Client is the EC2 client a RunTwice journey uses: one attempt per call, and
// [journeyTokens] for its idempotency tokens.
func journeyEC2Client(cfg aws.Config) *ec2.Client {
	return ec2.NewFromConfig(cfg, func(o *ec2.Options) {
		o.RetryMaxAttempts = 1
		o.IdempotencyTokenProvider = &journeyTokens{}
	})
}
