package emulator_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// s3controlAuthzReq builds a parsed S3 Control request for the default account.
func s3controlAuthzReq(method, path string, body string, query map[string][]string) *emulator.AWSRequest {
	req := &emulator.AWSRequest{
		Service: "s3control", Operation: method, HTTPMethod: method, Path: path,
		Headers:          map[string]string{"x-amz-account-id": "123456789012"},
		Params:           map[string]string{},
		MultiValueParams: query,
		Body:             []byte(body),
	}
	emulator.ResolveOperationNameForTest(req)
	return req
}

// s3controlAuthzCheck runs CheckAccess for req as a user holding doc, after seed has written to the
// state.
func s3controlAuthzCheck(t *testing.T, doc emulator.PolicyDocument, req *emulator.AWSRequest,
	seed func(state emulator.StateManager)) error {
	t.Helper()
	const user = "s3ctl"
	state := newAuthTestState(t, user, "arn:aws:iam::123456789012:policy/s3ctl-policy", doc)
	if seed != nil {
		seed(state)
	}
	auth := emulator.NewAuthController(state, emulator.NewDefaultLogger(slog.LevelError, false))
	return auth.CheckAccess(newAuthTestReqCtx("arn:aws:iam::123456789012:user/"+user), req)
}

// s3controlAllowOn is an Allow of actions on resource, with an optional condition.
func s3controlAllowOn(actions []string, resource string, cond map[string]map[string]emulator.StringOrSlice) emulator.PolicyDocument {
	return emulator.PolicyDocument{Version: "2012-10-17", Statement: []emulator.PolicyStatement{{
		Effect: "Allow", Action: emulator.StringOrSlice(actions), Resource: emulator.StringOrSlice{resource},
		Condition: cond,
	}}}
}

// TestS3ControlAuthz_AccountPublicAccessBlockActions pins the account-level Block Public Access
// operations to the actions the S3 User Guide's permissions table names: Get is
// s3:GetAccountPublicAccessBlock, and Put and Delete are both s3:PutAccountPublicAccessBlock.
func TestS3ControlAuthz_AccountPublicAccessBlockActions(t *testing.T) {
	const path = "/v20180820/configuration/publicAccessBlock"
	getOnly := s3AuthzPolicy([]string{"s3:GetAccountPublicAccessBlock"})
	cases := []struct {
		name    string
		doc     emulator.PolicyDocument
		method  string
		allowed bool
		action  string
	}{
		{"Get allowed by its action", getOnly, http.MethodGet, true, ""},
		{"Put needs its own action", getOnly, http.MethodPut, false, "s3:PutAccountPublicAccessBlock"},
		{"Delete is the Put action", getOnly, http.MethodDelete, false, "s3:PutAccountPublicAccessBlock"},
		{"Delete allowed by the Put action", s3AuthzPolicy([]string{"s3:PutAccountPublicAccessBlock"}), http.MethodDelete, true, ""},
		{"the bucket-level action is another action", s3AuthzPolicy([]string{"s3:GetBucketPublicAccessBlock"}),
			http.MethodGet, false, "s3:GetAccountPublicAccessBlock"},
		{"s3control:* grants nothing", s3AuthzPolicy([]string{"s3control:*"}), http.MethodGet, false, "s3:GetAccountPublicAccessBlock"},
		{"s3:* grants it", s3AuthzPolicy([]string{"s3:*"}), http.MethodPut, true, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := s3controlAuthzCheck(t, tc.doc, s3controlAuthzReq(tc.method, path, "", nil), nil)
			if tc.allowed {
				assert.NoError(t, err)
				return
			}
			requireS3Denied(t, err, tc.action)
		})
	}
}

// TestS3ControlAuthz_AccessPointResource asserts an access point operation is authorized against
// the access point's ARN, under its own s3: action.
func TestS3ControlAuthz_AccessPointResource(t *testing.T) {
	const allowed = "arn:aws:s3:us-east-1:123456789012:accesspoint/allowed"
	doc := s3controlAllowOn([]string{"s3:GetAccessPoint", "s3:PutAccessPointPolicy", "s3:GetAccessPointPolicyStatus"}, allowed, nil)
	cases := []struct {
		name, method, path string
		allowed            bool
		action             string
	}{
		{"named access point", http.MethodGet, "/v20180820/accesspoint/allowed", true, ""},
		{"another access point", http.MethodGet, "/v20180820/accesspoint/other", false, "s3:GetAccessPoint"},
		{"policy on the named one", http.MethodPut, "/v20180820/accesspoint/allowed/policy", true, ""},
		{"policy status", http.MethodGet, "/v20180820/accesspoint/allowed/policyStatus", true, ""},
		{"policy delete is its own action", http.MethodDelete, "/v20180820/accesspoint/allowed/policy", false, "s3:DeleteAccessPointPolicy"},
		{"create is its own action", http.MethodPut, "/v20180820/accesspoint/allowed", false, "s3:CreateAccessPoint"},
		{"listing names no access point", http.MethodGet, "/v20180820/accesspoint", false, "s3:ListAccessPoints"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := s3controlAuthzCheck(t, doc, s3controlAuthzReq(tc.method, tc.path, "", nil), nil)
			if tc.allowed {
				assert.NoError(t, err)
				return
			}
			requireS3Denied(t, err, tc.action)
		})
	}
}

// TestS3ControlAuthz_TagConditions asserts the tagging operations publish the ARN they name and
// the aws:RequestTag, aws:TagKeys and aws:ResourceTag keys a policy conditions on.
func TestS3ControlAuthz_TagConditions(t *testing.T) {
	const apARN = "arn:aws:s3:us-east-1:123456789012:accesspoint/tagged"
	seedAP := func(team string) func(emulator.StateManager) {
		return func(state emulator.StateManager) {
			require.NoError(t, state.Put(context.Background(), "s3control", "access_point:123456789012/us-east-1/tagged",
				[]byte(`{"Name":"tagged","Bucket":"b","account_id":"123456789012","region":"us-east-1","Tags":{"team":"`+team+`"}}`)))
		}
	}
	seedBucket := func(state emulator.StateManager) {
		require.NoError(t, state.Put(context.Background(), "s3", "bucket:tagged-bucket",
			[]byte(`{"Name":"tagged-bucket","account_id":"123456789012","Tags":{"team":"a"}}`)))
	}
	denyProd := emulator.PolicyStatement{
		Effect: "Deny", Action: emulator.StringOrSlice{"s3:TagResource", "s3:CreateAccessPoint"}, Resource: emulator.StringOrSlice{"*"},
		Condition: map[string]map[string]emulator.StringOrSlice{"StringEquals": {"aws:RequestTag/env": {"prod"}}},
	}
	denyProtected := emulator.PolicyStatement{
		Effect: "Deny", Action: emulator.StringOrSlice{"s3:UntagResource"}, Resource: emulator.StringOrSlice{"*"},
		Condition: map[string]map[string]emulator.StringOrSlice{"ForAnyValue:StringEquals": {"aws:TagKeys": {"protected"}}},
	}
	tagAll := s3AuthzPolicy([]string{"s3:TagResource", "s3:UntagResource", "s3:CreateAccessPoint"}, denyProd, denyProtected)
	teamA := s3controlAllowOn([]string{"s3:GetAccessPoint", "s3:ListTagsForResource"}, "*",
		map[string]map[string]emulator.StringOrSlice{"StringEquals": {"aws:ResourceTag/team": {"a"}}})
	ownAccount := s3controlAllowOn([]string{"s3:GetAccessPoint"}, "*",
		map[string]map[string]emulator.StringOrSlice{"StringEquals": {"s3:ResourceAccount": {"123456789012"}}})
	onlyBucket := s3controlAllowOn([]string{"s3:TagResource"}, "arn:aws:s3:::tagged-bucket", nil)

	cases := []struct {
		name    string
		doc     emulator.PolicyDocument
		req     *emulator.AWSRequest
		seed    func(emulator.StateManager)
		allowed bool
		action  string
	}{
		{"an allowed tag", tagAll, s3controlAuthzReq(http.MethodPost, "/v20180820/tags/"+apARN, s3controlTagBody("env", "dev"), nil), nil, true, ""},
		{"a denied tag", tagAll, s3controlAuthzReq(http.MethodPost, "/v20180820/tags/"+apARN, s3controlTagBody("env", "prod"), nil), nil, false, "s3:TagResource"},
		{"a denied tag on create", tagAll, s3controlAuthzReq(http.MethodPut, "/v20180820/accesspoint/x",
			s3controlCreateBody("b", "<Tags><Tag><Key>env</Key><Value>prod</Value></Tag></Tags>"), nil), nil, false, "s3:CreateAccessPoint"},
		{"an allowed key removed", tagAll, s3controlAuthzReq(http.MethodDelete, "/v20180820/tags/"+apARN, "",
			map[string][]string{"tagKeys": {"scratch"}}), nil, true, ""},
		{"a protected key removed", tagAll, s3controlAuthzReq(http.MethodDelete, "/v20180820/tags/"+apARN, "",
			map[string][]string{"tagKeys": {"scratch", "protected"}}), nil, false, "s3:UntagResource"},
		{"the access point's own tag", teamA, s3controlAuthzReq(http.MethodGet, "/v20180820/accesspoint/tagged", "", nil), seedAP("a"), true, ""},
		{"another team's access point", teamA, s3controlAuthzReq(http.MethodGet, "/v20180820/accesspoint/tagged", "", nil), seedAP("b"), false, "s3:GetAccessPoint"},
		{"tags listed by the access point's tag", teamA, s3controlAuthzReq(http.MethodGet, "/v20180820/tags/"+apARN, "", nil), seedAP("a"), true, ""},
		{"tags listed by the bucket's tag", teamA, s3controlAuthzReq(http.MethodGet, "/v20180820/tags/arn:aws:s3:::tagged-bucket", "", nil), seedBucket, true, ""},
		{"an absent access point has no tags", teamA, s3controlAuthzReq(http.MethodGet, "/v20180820/accesspoint/tagged", "", nil), nil, false, "s3:GetAccessPoint"},
		{"s3:ResourceAccount", ownAccount, s3controlAuthzReq(http.MethodGet, "/v20180820/accesspoint/any", "", nil), nil, true, ""},
		{"the bucket ARN named", onlyBucket, s3controlAuthzReq(http.MethodPost, "/v20180820/tags/arn:aws:s3:::tagged-bucket", s3controlTagBody("k", "v"), nil), nil, true, ""},
		{"another bucket ARN", onlyBucket, s3controlAuthzReq(http.MethodPost, "/v20180820/tags/arn:aws:s3:::other", s3controlTagBody("k", "v"), nil), nil, false, "s3:TagResource"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := s3controlAuthzCheck(t, tc.doc, tc.req, tc.seed)
			if tc.allowed {
				assert.NoError(t, err)
				return
			}
			requireS3Denied(t, err, tc.action)
		})
	}
}

// s3controlSeedAP returns a seed writing the access point name, restricted to vpc when vpc is set.
func s3controlSeedAP(t *testing.T, name, vpc string) func(emulator.StateManager) {
	t.Helper()
	return func(state emulator.StateManager) {
		rec := `{"Name":"` + name + `","Bucket":"b","account_id":"123456789012","region":"us-east-1"`
		if vpc != "" {
			rec += `,"vpc_id":"` + vpc + `"`
		}
		require.NoError(t, state.Put(context.Background(), "s3control", "access_point:123456789012/us-east-1/"+name, []byte(rec+"}")))
	}
}

// TestS3ControlAuthz_AccessPointConditionKeys asserts the access point condition keys the Service
// Authorization Reference lists on the access point operations are reported:
// s3:AccessPointNetworkOrigin from CreateAccessPoint's VpcConfiguration or the stored access point,
// and s3:DataAccessPointAccount and s3:DataAccessPointArn from the access point named.
//
// The first two policies are the two ways an organization writes "access points only from a VPC".
// The S3 User Guide's own service control policy (Configuring IAM policies for using access points,
// Example 4) denies s3:CreateAccessPoint when s3:AccessPointNetworkOrigin is StringNotEquals "VPC",
// which with the key unreported would deny every create. The other form denies when the key
// StringEquals "Internet", which with the key unreported would deny none.
func TestS3ControlAuthz_AccessPointConditionKeys(t *testing.T) {
	cond := func(op, key string, values ...string) map[string]map[string]emulator.StringOrSlice {
		return map[string]map[string]emulator.StringOrSlice{op: {key: emulator.StringOrSlice(values)}}
	}
	denyWhere := func(action string, c map[string]map[string]emulator.StringOrSlice) emulator.PolicyDocument {
		return s3AuthzPolicy([]string{"s3:*"}, emulator.PolicyStatement{
			Effect: "Deny", Action: emulator.StringOrSlice{action}, Resource: emulator.StringOrSlice{"*"}, Condition: c,
		})
	}
	vpcOnlySCP := denyWhere("s3:CreateAccessPoint", cond("StringNotEquals", "s3:AccessPointNetworkOrigin", "VPC"))
	noInternet := denyWhere("s3:CreateAccessPoint", cond("StringEquals", "s3:AccessPointNetworkOrigin", "Internet"))
	keepVPC := denyWhere("s3:DeleteAccessPoint", cond("StringEquals", "s3:AccessPointNetworkOrigin", "VPC"))
	ownAccount := s3controlAllowOn([]string{"s3:GetAccessPoint"}, "*", cond("StringEquals", "s3:DataAccessPointAccount", "123456789012"))
	otherAccount := s3controlAllowOn([]string{"s3:GetAccessPoint"}, "*", cond("StringEquals", "s3:DataAccessPointAccount", "999999999999"))
	prodOnly := s3controlAllowOn([]string{"s3:GetAccessPointPolicy"}, "*",
		cond("StringLike", "s3:DataAccessPointArn", "arn:aws:s3:us-east-1:123456789012:accesspoint/prod-*"))
	putIfVPC := s3controlAllowOn([]string{"s3:PutAccessPointPolicy"}, "*", cond("StringEquals", "s3:AccessPointNetworkOrigin", "VPC"))

	vpcBody := s3controlCreateBody("b", "<VpcConfiguration><VpcId>vpc-1</VpcId></VpcConfiguration>")
	internetBody := s3controlCreateBody("b", "")
	cases := []struct {
		name    string
		doc     emulator.PolicyDocument
		req     *emulator.AWSRequest
		seed    func(emulator.StateManager)
		allowed bool
		action  string
	}{
		{"the documented SCP admits a VPC create", vpcOnlySCP,
			s3controlAuthzReq(http.MethodPut, "/v20180820/accesspoint/ap", vpcBody, nil), nil, true, ""},
		{"the documented SCP refuses an Internet create", vpcOnlySCP,
			s3controlAuthzReq(http.MethodPut, "/v20180820/accesspoint/ap", internetBody, nil), nil, false, "s3:CreateAccessPoint"},
		{"the documented SCP refuses a VpcConfiguration naming no VPC", vpcOnlySCP,
			s3controlAuthzReq(http.MethodPut, "/v20180820/accesspoint/ap",
				s3controlCreateBody("b", "<VpcConfiguration></VpcConfiguration>"), nil), nil, false, "s3:CreateAccessPoint"},
		{"a Deny on Internet refuses an Internet create", noInternet,
			s3controlAuthzReq(http.MethodPut, "/v20180820/accesspoint/ap", internetBody, nil), nil, false, "s3:CreateAccessPoint"},
		{"a Deny on Internet admits a VPC create", noInternet,
			s3controlAuthzReq(http.MethodPut, "/v20180820/accesspoint/ap", vpcBody, nil), nil, true, ""},
		{"the stored origin protects a VPC access point", keepVPC,
			s3controlAuthzReq(http.MethodDelete, "/v20180820/accesspoint/ap", "", nil), s3controlSeedAP(t, "ap", "vpc-1"), false, "s3:DeleteAccessPoint"},
		{"the stored origin admits an Internet access point", keepVPC,
			s3controlAuthzReq(http.MethodDelete, "/v20180820/accesspoint/ap", "", nil), s3controlSeedAP(t, "ap", ""), true, ""},
		{"the owning account", ownAccount,
			s3controlAuthzReq(http.MethodGet, "/v20180820/accesspoint/ap", "", nil), s3controlSeedAP(t, "ap", ""), true, ""},
		{"another owning account", otherAccount,
			s3controlAuthzReq(http.MethodGet, "/v20180820/accesspoint/ap", "", nil), s3controlSeedAP(t, "ap", ""), false, "s3:GetAccessPoint"},
		{"an access point ARN the pattern matches", prodOnly,
			s3controlAuthzReq(http.MethodGet, "/v20180820/accesspoint/prod-a/policy", "", nil), nil, true, ""},
		{"an access point ARN it does not", prodOnly,
			s3controlAuthzReq(http.MethodGet, "/v20180820/accesspoint/dev-a/policy", "", nil), nil, false, "s3:GetAccessPointPolicy"},
		// PutAccessPointPolicy's row lists none of the three keys, so a condition on one is unmet.
		{"PutAccessPointPolicy carries no network origin", putIfVPC,
			s3controlAuthzReq(http.MethodPut, "/v20180820/accesspoint/ap/policy", "", nil), s3controlSeedAP(t, "ap", "vpc-1"), false,
			"s3:PutAccessPointPolicy"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := s3controlAuthzCheck(t, tc.doc, tc.req, tc.seed)
			if tc.allowed {
				assert.NoError(t, err)
				return
			}
			requireS3Denied(t, err, tc.action)
		})
	}
}

// TestS3ControlAuthz_UnreadableRecordFailsClosed asserts a state failure reading the record an
// access point or bucket condition is decided against, or a record that does not decode, refuses
// the request with that failure, rather than deciding it with the network origin or tags missing.
func TestS3ControlAuthz_UnreadableRecordFailsClosed(t *testing.T) {
	doc := s3AuthzPolicy([]string{"s3:*"}, emulator.PolicyStatement{
		Effect: "Deny", Action: emulator.StringOrSlice{"s3:DeleteAccessPoint", "s3:TagResource"}, Resource: emulator.StringOrSlice{"*"},
		Condition: map[string]map[string]emulator.StringOrSlice{"StringEquals": {"s3:AccessPointNetworkOrigin": {"VPC"}}},
	})
	cases := []struct {
		name, namespace, prefix, key string
		req                          *emulator.AWSRequest
	}{
		{"an access point", "s3control", "access_point:", "access_point:123456789012/us-east-1/ap",
			s3controlAuthzReq(http.MethodDelete, "/v20180820/accesspoint/ap", "", nil)},
		{"an access point's tags", "s3control", "access_point:", "access_point:123456789012/us-east-1/ap",
			s3controlAuthzReq(http.MethodPost, "/v20180820/tags/arn:aws:s3:us-east-1:123456789012:accesspoint/ap",
				s3controlTagBody("k", "v"), nil)},
		{"a bucket's tags", "s3", "bucket:", "bucket:b", s3controlAuthzReq(http.MethodPost, "/v20180820/tags/arn:aws:s3:::b",
			s3controlTagBody("k", "v"), nil)},
	}
	for _, tc := range cases {
		t.Run(tc.name+" that does not decode", func(t *testing.T) {
			err := s3controlAuthzCheck(t, doc, tc.req, func(state emulator.StateManager) {
				require.NoError(t, state.Put(context.Background(), tc.namespace, tc.key, []byte("{")))
			})
			require.Error(t, err)
			var awsErr *emulator.AWSError
			assert.False(t, errors.As(err, &awsErr), "a record that does not decode is a failure, not a decision: %v", err)
			assert.Contains(t, err.Error(), "unmarshal")
		})
		t.Run(tc.name, func(t *testing.T) {
			const user = "s3ctl"
			state := &s3controlKeyFaultState{
				StateManager: newAuthTestState(t, user, "arn:aws:iam::123456789012:policy/s3ctl-policy", doc),
			}
			state.arm(tc.namespace, tc.prefix, "get")
			auth := emulator.NewAuthController(state, emulator.NewDefaultLogger(slog.LevelError, false))
			err := auth.CheckAccess(newAuthTestReqCtx("arn:aws:iam::123456789012:user/"+user), tc.req)
			require.Error(t, err)
			assert.ErrorIs(t, err, errInjectedStore)
			assert.Positive(t, state.hits)
		})
	}
}
