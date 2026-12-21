package emulator

import "context"

// RecordScopedClientTokenForTest records a CreateVpcEndpoint client token for resourceID, scoped
// to each of scopes in account 123456789012 and us-east-1, through a write journal on state, as an
// endpoint request records its token. A write that fails fails the journal, which puts back every
// key it wrote, and its error is returned.
func RecordScopedClientTokenForTest(state StateManager, scopes []string, resourceID string) error {
	p := &EC2Plugin{state: state}
	j := p.newWriteJournal(context.Background())
	token := ec2ClientToken{kind: ec2ClientTokenKindVpcEndpoint, value: "scoped", scopes: scopes, fingerprint: "fingerprint"}
	reqCtx := &RequestContext{AccountID: "123456789012", Region: "us-east-1"}
	if err := j.recordClientToken(reqCtx, token, resourceID, nil); err != nil {
		return j.fail(err)
	}
	return nil
}
