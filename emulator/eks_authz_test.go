package emulator_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// eksAuthzEnv is an EKS test server holding a dev and a prod cluster with one of each child, and
// an AuthController over the same state that decides for a user whose one policy a test sets.
type eksAuthzEnv struct {
	*eksEnv
	auth *emulator.AuthController
	arns map[string]map[string]string
}

const (
	eksAuthzPolicyARN = "arn:aws:iam::123456789012:policy/EKS"
	eksAuthzUser      = "eks-user"
	eksAuthzPrincipal = "arn:aws:iam::123456789012:role/team/ops"
	eksAuthzBase      = "arn:aws:eks:us-east-1:123456789012:"
)

func newEKSAuthzEnv(t *testing.T) *eksAuthzEnv {
	t.Helper()
	e := &eksAuthzEnv{eksEnv: newEKSEnv(t), arns: map[string]map[string]string{}}
	for _, c := range []string{"dev", "prod"} {
		arns := map[string]string{}
		arns["cluster"] = e.apiCluster(c)["arn"].(string)
		e.ok("POST", "/tags/"+url.PathEscape(arns["cluster"]), map[string]any{"tags": map[string]string{"env": c}})
		arns["nodegroup"] = e.ok("POST", "/clusters/"+c+"/node-groups", e.nodegroupBody("ng", nil))["nodegroup"].(map[string]any)["nodegroupArn"].(string)
		arns["fargateprofile"] = e.ok("POST", "/clusters/"+c+"/fargate-profiles", map[string]any{"fargateProfileName": "fp",
			"podExecutionRoleArn": "arn:aws:iam::123456789012:role/pods", "selectors": []any{map[string]any{"namespace": "a"}}})["fargateProfile"].(map[string]any)["fargateProfileArn"].(string)
		arns["addon"] = e.ok("POST", "/clusters/"+c+"/addons", map[string]any{"addonName": "vpc-cni"})["addon"].(map[string]any)["addonArn"].(string)
		arns["access-entry"] = e.ok("POST", "/clusters/"+c+"/access-entries", map[string]any{"principalArn": eksAuthzPrincipal})["accessEntry"].(map[string]any)["accessEntryArn"].(string)
		e.ok("POST", "/clusters/"+c+"/identity-provider-configs/associate", map[string]any{"oidc": map[string]any{
			"identityProviderConfigName": "corp", "issuerUrl": "https://issuer.example.com", "clientId": "k"}})
		ref := map[string]any{"identityProviderConfig": map[string]any{"type": "oidc", "name": "corp"}}
		arns["identityproviderconfig"] = e.ok("POST", "/clusters/"+c+"/identity-provider-configs/describe", ref)["identityProviderConfig"].(map[string]any)["oidc"].(map[string]any)["identityProviderConfigArn"].(string)
		e.arns[c] = arns
	}
	e.auth = emulator.NewAuthController(e.ts.StateManager(), emulator.NewDefaultLogger(slog.LevelError, false))
	return e
}

// policy replaces the user's one policy with statements.
func (e *eksAuthzEnv) policy(t *testing.T, statements ...emulator.PolicyStatement) {
	t.Helper()
	ctx := context.Background()
	state := e.ts.StateManager()
	put := func(key string, v any) {
		raw, err := json.Marshal(v)
		require.NoError(t, err)
		require.NoError(t, state.Put(ctx, "iam", key, raw))
	}
	put(emulator.IAMUserKeyForTest("123456789012", eksAuthzUser), emulator.IAMUser{
		UserName: eksAuthzUser, UserID: "AIDAEKS", ARN: "arn:aws:iam::123456789012:user/" + eksAuthzUser, Path: "/",
	})
	put(emulator.IAMAttachedPoliciesKeyForTest("123456789012", "user", eksAuthzUser), []string{eksAuthzPolicyARN})
	put(emulator.IAMPolicyKeyForTest(eksAuthzPolicyARN), emulator.IAMPolicy{
		PolicyName: "EKS", PolicyID: "ANPAEKS", ARN: eksAuthzPolicyARN, Path: "/", DefaultVersionID: "v1", IsAttachable: true,
		Document: emulator.PolicyDocument{Version: "2012-10-17", Statement: statements},
	})
}

// allowed parses one EKS request as the server would and reports whether the user may send it.
func (e *eksAuthzEnv) allowed(t *testing.T, method, path string, body any) bool {
	t.Helper()
	err := e.check(t, e.auth, method, path, body)
	if err == nil {
		return true
	}
	var awsErr *emulator.AWSError
	require.True(t, errors.As(err, &awsErr), "%T: %v", err, err)
	require.Equal(t, "AccessDeniedException", awsErr.Code)
	return false
}

// check parses one EKS request as the server would and returns auth's decision on it.
func (e *eksAuthzEnv) check(t *testing.T, auth *emulator.AuthController, method, path string, body any) error {
	t.Helper()
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		require.NoError(t, err)
	}
	r, err := http.NewRequestWithContext(t.Context(), method, "http://eks.us-east-1.amazonaws.com"+path, bytes.NewReader(raw))
	require.NoError(t, err)
	req, reqCtx, err := emulator.ParseAWSRequest(r)
	require.NoError(t, err)
	req.Body = raw
	reqCtx.AccountID = "123456789012"
	reqCtx.Region = "us-east-1"
	reqCtx.Principal = &emulator.Principal{ARN: "arn:aws:iam::123456789012:user/" + eksAuthzUser, Type: "IAMUser"}
	return auth.CheckAccess(reqCtx, req)
}

func eksStatement(effect, action string, resources ...string) emulator.PolicyStatement {
	return emulator.PolicyStatement{Effect: effect, Action: emulator.StringOrSlice{action}, Resource: emulator.StringOrSlice(resources)}
}

// TestEKS_AuthzScopesEachResourceType checks, per resource type, that an Allow naming the dev
// cluster's resource admits a request about it and not about prod's, and that a Deny naming prod's
// refuses prod's alone.
func TestEKS_AuthzScopesEachResourceType(t *testing.T) {
	t.Parallel()
	e := newEKSAuthzEnv(t)
	entry := func(c string) string {
		return "/clusters/" + c + "/access-entries/" + url.PathEscape(eksAuthzPrincipal)
	}
	idp := map[string]any{"identityProviderConfig": map[string]any{"type": "oidc", "name": "corp"}}
	for _, tc := range []struct {
		kind, action, method string
		path                 func(c string) string
		body                 any
	}{
		{"cluster", "eks:DeleteCluster", "DELETE", func(c string) string { return "/clusters/" + c }, nil},
		{"cluster", "eks:CreateNodegroup", "POST", func(c string) string { return "/clusters/" + c + "/node-groups" }, map[string]any{"nodegroupName": "x"}},
		{"cluster", "eks:ListAccessEntries", "GET", func(c string) string { return "/clusters/" + c + "/access-entries" }, nil},
		{"nodegroup", "eks:DeleteNodegroup", "DELETE", func(c string) string { return "/clusters/" + c + "/node-groups/ng" }, nil},
		{"nodegroup", "eks:UpdateNodegroupConfig", "POST", func(c string) string { return "/clusters/" + c + "/node-groups/ng/update-config" }, map[string]any{}},
		{"nodegroup", "eks:DescribeUpdate", "GET", func(c string) string { return "/clusters/" + c + "/updates/u1?nodegroupName=ng" }, nil},
		{"fargateprofile", "eks:DeleteFargateProfile", "DELETE", func(c string) string { return "/clusters/" + c + "/fargate-profiles/fp" }, nil},
		{"addon", "eks:DeleteAddon", "DELETE", func(c string) string { return "/clusters/" + c + "/addons/vpc-cni" }, nil},
		{"addon", "eks:ListUpdates", "GET", func(c string) string { return "/clusters/" + c + "/updates?addonName=vpc-cni" }, nil},
		{"access-entry", "eks:DeleteAccessEntry", "DELETE", entry, nil},
		{"access-entry", "eks:AssociateAccessPolicy", "POST", func(c string) string { return entry(c) + "/access-policies" }, map[string]any{}},
		{"identityproviderconfig", "eks:DisassociateIdentityProviderConfig", "POST", func(c string) string { return "/clusters/" + c + "/identity-provider-configs/disassociate" }, idp},
		{"cluster", "eks:TagResource", "POST", func(c string) string { return "/tags/" + url.PathEscape(e.arns[c]["cluster"]) }, map[string]any{}},
		{"nodegroup", "eks:UntagResource", "DELETE", func(c string) string { return "/tags/" + url.PathEscape(e.arns[c]["nodegroup"]) + "?tagKeys=a" }, nil},
	} {
		t.Run(tc.action+" "+tc.kind, func(t *testing.T) {
			e.policy(t, eksStatement("Allow", tc.action, e.arns["dev"][tc.kind]))
			assert.True(t, e.allowed(t, tc.method, tc.path("dev"), tc.body), "an Allow on dev's %s admits dev", tc.kind)
			assert.False(t, e.allowed(t, tc.method, tc.path("prod"), tc.body), "an Allow on dev's %s does not reach prod", tc.kind)

			e.policy(t, eksStatement("Allow", "eks:*", "*"), eksStatement("Deny", tc.action, e.arns["prod"][tc.kind]))
			assert.True(t, e.allowed(t, tc.method, tc.path("dev"), tc.body), "a Deny on prod's %s leaves dev", tc.kind)
			assert.False(t, e.allowed(t, tc.method, tc.path("prod"), tc.body), "a Deny on prod's %s refuses prod", tc.kind)
		})
	}
}

// TestEKS_AuthzNamesWhatDoesNotExistByPattern checks that a child that does not exist is decided
// against its ARN with the UUID as "*", that the operations AWS scopes to no resource are decided
// against "*", and that aws:ResourceTag reads the stored record's tags.
func TestEKS_AuthzNamesWhatDoesNotExistByPattern(t *testing.T) {
	t.Parallel()
	e := newEKSAuthzEnv(t)
	e.policy(t, eksStatement("Allow", "eks:DescribeNodegroup", eksAuthzBase+"nodegroup/dev/new/*"))
	assert.True(t, e.allowed(t, "GET", "/clusters/dev/node-groups/new", nil))
	assert.False(t, e.allowed(t, "GET", "/clusters/dev/node-groups/ng", nil), "ng exists, with its own UUID")

	e.policy(t, eksStatement("Allow", "eks:DescribeIdentityProviderConfig", eksAuthzBase+"identityproviderconfig/dev/oidc/other/*"))
	assert.True(t, e.allowed(t, "POST", "/clusters/dev/identity-provider-configs/describe",
		map[string]any{"identityProviderConfig": map[string]any{"type": "oidc", "name": "other"}}))
	assert.False(t, e.allowed(t, "POST", "/clusters/dev/identity-provider-configs/describe", "not an object"))

	e.policy(t, eksStatement("Allow", "eks:*", eksAuthzBase+"cluster/dev"))
	assert.False(t, e.allowed(t, "POST", "/clusters", map[string]any{"name": "x"}), "CreateCluster supports no resource type")
	assert.False(t, e.allowed(t, "GET", "/clusters", nil))
	assert.False(t, e.allowed(t, "GET", "/tags/"+url.PathEscape(e.arns["dev"]["access-entry"]), nil),
		"ListTagsForResource supports no access-entry type, so an access entry's is decided against *")
	e.policy(t, eksStatement("Allow", "eks:ListClusters", "*"), eksStatement("Allow", "eks:ListTagsForResource", "*"))
	assert.True(t, e.allowed(t, "GET", "/clusters", nil))
	assert.True(t, e.allowed(t, "GET", "/tags/not-an-arn", nil))

	e.policy(t, emulator.PolicyStatement{Effect: "Allow", Action: emulator.StringOrSlice{"eks:DescribeCluster"}, Resource: emulator.StringOrSlice{"*"},
		Condition: map[string]map[string]emulator.StringOrSlice{"StringEquals": {"aws:ResourceTag/env": {"dev"}}}})
	assert.True(t, e.allowed(t, "GET", "/clusters/dev", nil))
	assert.False(t, e.allowed(t, "GET", "/clusters/prod", nil))
	assert.False(t, e.allowed(t, "GET", "/clusters/absent", nil))
}

// eksAuthzFaultState fails Get and List in the eks namespace for keys under prefix.
type eksAuthzFaultState struct {
	emulator.StateManager
	prefix string
}

var errEKSAuthzFault = errors.New("eks authz test store fault")

func (s *eksAuthzFaultState) Get(ctx context.Context, ns, key string) ([]byte, error) {
	if ns == "eks" && strings.HasPrefix(key, s.prefix) {
		return nil, errEKSAuthzFault
	}
	return s.StateManager.Get(ctx, ns, key)
}

func (s *eksAuthzFaultState) List(ctx context.Context, ns, prefix string) ([]string, error) {
	if ns == "eks" && strings.HasPrefix(prefix, s.prefix) {
		return nil, errEKSAuthzFault
	}
	return s.StateManager.List(ctx, ns, prefix)
}

// TestEKS_AuthzRefusesWhatItCannotRead checks that a store failure reading the resource a request
// names refuses the request, rather than deciding it without the tags a tag-conditioned Deny
// matches, and that an ARN naming nothing stored is still decided.
func TestEKS_AuthzRefusesWhatItCannotRead(t *testing.T) {
	t.Parallel()
	e := newEKSAuthzEnv(t)
	e.policy(t, eksStatement("Allow", "eks:*", "*"), emulator.PolicyStatement{Effect: "Deny", Action: emulator.StringOrSlice{"eks:*"},
		Resource:  emulator.StringOrSlice{"*"},
		Condition: map[string]map[string]emulator.StringOrSlice{"StringEquals": {"aws:ResourceTag/env": {"prod"}}}})
	logger := emulator.NewDefaultLogger(slog.LevelError, false)
	for _, tc := range []struct {
		name, prefix, method, path string
	}{
		{"a cluster's record", "cluster:", "DELETE", "/clusters/prod"},
		{"a node group's record", "nodegroup:", "DELETE", "/clusters/prod/node-groups/ng"},
		{"a tag route's record", "cluster:", "POST", "/tags/" + url.PathEscape(e.arns["prod"]["cluster"])},
		{"a tag route's access entries", "accessentry:", "POST", "/tags/" + url.PathEscape(e.arns["prod"]["access-entry"])},
	} {
		t.Run(tc.name, func(t *testing.T) {
			faulty := emulator.NewAuthController(&eksAuthzFaultState{StateManager: e.ts.StateManager(), prefix: tc.prefix}, logger)
			assert.ErrorIs(t, e.check(t, faulty, tc.method, tc.path, map[string]any{}), errEKSAuthzFault)
		})
	}
	assert.False(t, e.allowed(t, "DELETE", "/clusters/prod", nil), "the Deny reads prod's tags")
	assert.True(t, e.allowed(t, "DELETE", "/clusters/dev", nil))
	assert.True(t, e.allowed(t, "POST", "/tags/"+url.PathEscape(eksAuthzBase+"cluster/absent"), map[string]any{}),
		"an ARN naming nothing stored is decided, with no tags")
}
