package emulator_test

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// s3controlKeyFaultState wraps a working StateManager and, once armed, fails one kind of call
// ("get", "put", "delete" or "list") on the keys in one namespace that start with prefix. Scoping
// the failure to a key lets a test fail the one read or write an operation makes after the reads
// it shares with the rest of the server.
type s3controlKeyFaultState struct {
	emulator.StateManager
	mu                      sync.Mutex
	namespace, prefix, fail string
	hits                    int
}

// arm makes the kind of call on namespace keys starting with prefix fail from now on.
func (s *s3controlKeyFaultState) arm(namespace, prefix, kind string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.namespace, s.prefix, s.fail = namespace, prefix, kind
}

// hit reports whether the call is one the armed fault fails, and counts it.
func (s *s3controlKeyFaultState) hit(kind, namespace, key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != kind || namespace != s.namespace || !strings.HasPrefix(key, s.prefix) {
		return false
	}
	s.hits++
	return true
}

func (s *s3controlKeyFaultState) Get(ctx context.Context, namespace, key string) ([]byte, error) {
	if s.hit("get", namespace, key) {
		return nil, errInjectedStore
	}
	return s.StateManager.Get(ctx, namespace, key)
}

func (s *s3controlKeyFaultState) Put(ctx context.Context, namespace, key string, value []byte) error {
	if s.hit("put", namespace, key) {
		return errInjectedStore
	}
	return s.StateManager.Put(ctx, namespace, key, value)
}

func (s *s3controlKeyFaultState) Delete(ctx context.Context, namespace, key string) error {
	if s.hit("delete", namespace, key) {
		return errInjectedStore
	}
	return s.StateManager.Delete(ctx, namespace, key)
}

func (s *s3controlKeyFaultState) List(ctx context.Context, namespace, prefix string) ([]string, error) {
	if s.hit("list", namespace, prefix) {
		return nil, errInjectedStore
	}
	return s.StateManager.List(ctx, namespace, prefix)
}

// TestS3Control_StoreFailures asserts a state failure is never answered as success or as an AWS
// refusal: each operation, and each S3 write the account configuration takes part in, answers
// InternalFailure at 500 carrying the injected failure.
func TestS3Control_StoreFailures(t *testing.T) {
	const (
		bucket   = "fault-data"
		apPath   = "/v20180820/accesspoint/fault-ap"
		apARN    = "arn:aws:s3:us-east-1:123456789012:accesspoint/fault-ap"
		bktARN   = "arn:aws:s3:::fault-data"
		apKey    = "access_point:"
		bktKey   = "bucket:" + bucket
		acctPAB  = "account_public_access_block:"
		bktPAB   = "bucket_public_access_block:"
		s3NS     = "s3"
		s3ctlNS  = "s3control"
		newAP    = "/v20180820/accesspoint/fault-new"
		tagsPath = "/v20180820/tags/"
	)
	type call struct {
		s3      bool
		method  string
		path    string
		body    string
		query   url.Values
		headers map[string]string
	}
	cases := []struct {
		name                    string
		call                    call
		namespace, prefix, kind string
	}{
		{"GetPublicAccessBlock", call{method: http.MethodGet, path: s3controlPABPath}, s3NS, acctPAB, "get"},
		{"PutPublicAccessBlock", call{method: http.MethodPut, path: s3controlPABPath,
			body: s3controlPABBody(true, true, true, true)}, s3NS, acctPAB, "put"},
		{"DeletePublicAccessBlock", call{method: http.MethodDelete, path: s3controlPABPath}, s3NS, acctPAB, "delete"},
		{"CreateAccessPoint reading the access point", call{method: http.MethodPut, path: newAP,
			body: s3controlCreateBody(bucket, "")}, s3ctlNS, apKey, "get"},
		{"CreateAccessPoint reading the bucket", call{method: http.MethodPut, path: newAP,
			body: s3controlCreateBody(bucket, "")}, s3NS, bktKey, "get"},
		{"CreateAccessPoint writing", call{method: http.MethodPut, path: newAP,
			body: s3controlCreateBody(bucket, "")}, s3ctlNS, apKey, "put"},
		{"GetAccessPoint", call{method: http.MethodGet, path: apPath}, s3ctlNS, apKey, "get"},
		{"DeleteAccessPoint", call{method: http.MethodDelete, path: apPath}, s3ctlNS, apKey, "delete"},
		{"ListAccessPoints listing", call{method: http.MethodGet, path: "/v20180820/accesspoint"}, s3ctlNS, apKey, "list"},
		{"ListAccessPoints reading", call{method: http.MethodGet, path: "/v20180820/accesspoint"}, s3ctlNS, apKey, "get"},
		{"PutAccessPointPolicy reading the account's block", call{method: http.MethodPut, path: apPath + "/policy",
			body: s3controlPolicyBody(s3controlPublicPolicy("fault-ap"))}, s3NS, acctPAB, "get"},
		{"PutAccessPointPolicy reading the bucket's block", call{method: http.MethodPut, path: apPath + "/policy",
			body: s3controlPolicyBody(s3controlPublicPolicy("fault-ap"))}, s3NS, bktPAB, "get"},
		{"PutAccessPointPolicy writing", call{method: http.MethodPut, path: apPath + "/policy",
			body: s3controlPolicyBody(s3controlPrivatePolicy("fault-ap"))}, s3ctlNS, apKey, "put"},
		{"GetAccessPointPolicy", call{method: http.MethodGet, path: apPath + "/policy"}, s3ctlNS, apKey, "get"},
		{"DeleteAccessPointPolicy reading", call{method: http.MethodDelete, path: apPath + "/policy"}, s3ctlNS, apKey, "get"},
		{"DeleteAccessPointPolicy writing", call{method: http.MethodDelete, path: apPath + "/policy"}, s3ctlNS, apKey, "put"},
		{"GetAccessPointPolicyStatus", call{method: http.MethodGet, path: apPath + "/policyStatus"}, s3ctlNS, apKey, "get"},
		{"TagResource on an access point reading", call{method: http.MethodPost, path: tagsPath + apARN,
			body: s3controlTagBody("k", "v")}, s3ctlNS, apKey, "get"},
		{"TagResource on an access point writing", call{method: http.MethodPost, path: tagsPath + apARN,
			body: s3controlTagBody("k", "v")}, s3ctlNS, apKey, "put"},
		{"UntagResource on an access point", call{method: http.MethodDelete, path: tagsPath + apARN,
			query: url.Values{"tagKeys": {"team"}}}, s3ctlNS, apKey, "get"},
		{"ListTagsForResource on an access point", call{method: http.MethodGet, path: tagsPath + apARN}, s3ctlNS, apKey, "get"},
		{"TagResource on a bucket reading", call{method: http.MethodPost, path: tagsPath + bktARN,
			body: s3controlTagBody("k", "v")}, s3NS, bktKey, "get"},
		{"TagResource on a bucket writing", call{method: http.MethodPost, path: tagsPath + bktARN,
			body: s3controlTagBody("k", "v")}, s3NS, bktKey, "put"},
		{"ListTagsForResource on a bucket", call{method: http.MethodGet, path: tagsPath + bktARN}, s3NS, bktKey, "get"},
		{"S3 PutBucketAcl reading the bucket's block", call{s3: true, method: http.MethodPut, path: "/" + bucket + "?acl",
			headers: map[string]string{"x-amz-acl": "public-read"}}, s3NS, bktPAB, "get"},
		{"S3 PutBucketAcl reading the account's block", call{s3: true, method: http.MethodPut, path: "/" + bucket + "?acl",
			headers: map[string]string{"x-amz-acl": "public-read"}}, s3NS, acctPAB, "get"},
		{"S3 CreateBucket with a public ACL", call{s3: true, method: http.MethodPut, path: "/fault-public",
			headers: map[string]string{"x-amz-acl": "public-read", "x-amz-object-ownership": "ObjectWriter"}}, s3NS, acctPAB, "get"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			state := &s3controlKeyFaultState{StateManager: emulator.NewMemoryStateManager()}
			env := newS3ControlEnvWith(t, state)
			env.bucket(t, s3controlAccount, bucket)
			for _, setup := range []s3controlReq{
				{method: http.MethodPut, path: s3controlPABPath, body: s3controlPABBody(false, false, false, false)},
				{method: http.MethodPut, path: apPath, body: s3controlCreateBody(bucket, s3controlOpenBlock)},
				{method: http.MethodPut, path: apPath + "/policy", body: s3controlPolicyBody(s3controlPrivatePolicy("fault-ap"))},
				{method: http.MethodPost, path: tagsPath + apARN, body: s3controlTagBody("team", "a")},
			} {
				w := env.do(t, setup)
				require.Less(t, w.Code, 300, "setup %s %s: %s", setup.method, setup.path, w.Body.String())
			}

			state.arm(tc.namespace, tc.prefix, tc.kind)
			c := tc.call
			var code int
			var body string
			if c.s3 {
				w := env.s3Call(t, s3controlAccount, c.method, c.path, c.body, c.headers)
				code, body = w.Code, w.Body.String()
			} else {
				w := env.do(t, s3controlReq{method: c.method, path: c.path, body: c.body, query: c.query})
				code, body = w.Code, w.Body.String()
			}
			assert.Positive(t, state.hits, "the armed fault was never reached")
			assert.Equal(t, http.StatusInternalServerError, code, "body: %s", body)
			assert.Contains(t, body, "InternalFailure")
			assert.Contains(t, body, errInjectedStore.Error())
		})
	}
}

// TestS3Control_UnroutedPairs asserts a method and path pair outside the routed operations'
// requestUris is refused as InvalidAction, before the account header is read.
func TestS3Control_UnroutedPairs(t *testing.T) {
	env := newS3ControlEnv(t)
	cases := []struct{ method, path string }{
		{http.MethodPost, s3controlPABPath},
		{http.MethodPut, "/v20180820/tags/arn:aws:s3:::b"},
		{http.MethodPost, "/v20180820/accesspoint"},
		{http.MethodGet, "/v20180820/accesspoint/"},
		{http.MethodGet, "/v20180820/accesspoint/ap1/"},
		{http.MethodPost, "/v20180820/accesspoint/ap1"},
		{http.MethodPost, "/v20180820/accesspoint/ap1/policy"},
		{http.MethodPut, "/v20180820/accesspoint/ap1/policyStatus"},
		{http.MethodGet, "/v20180820/accesspoint/ap1/unknown"},
		{http.MethodGet, "/v20180820/configuration/other"},
	}
	for _, tc := range cases {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			w := env.do(t, s3controlReq{method: tc.method, path: tc.path})
			requireS3ControlError(t, w, http.StatusBadRequest, "InvalidAction")
		})
	}
}

// TestS3Control_TagARNShapes asserts each tagging operation refuses an ARN naming neither an
// access point nor a general purpose bucket as InvalidRequest, and that an access point ARN must
// carry its Region and account.
func TestS3Control_TagARNShapes(t *testing.T) {
	env := newS3ControlEnv(t)
	arns := []string{
		"arn:aws:s3:::",
		"arn:aws:s3:::bucket/key",
		"arn:aws:s3:us-east-1:123456789012:job/1",
		"arn:aws:s3:us-east-1::accesspoint/ap1",
		"arn::s3:us-east-1:123456789012:accesspoint/ap1",
		"arn:aws:s3::123456789012:accesspoint/ap1",
		"arn:aws:s3:us-east-1:123456789012:accesspoint/",
		"arn:aws:s3:us-east-1:123456789012:accesspoint/ap1/object/k",
	}
	for _, arn := range arns {
		for _, r := range []s3controlReq{
			{method: http.MethodGet},
			{method: http.MethodPost, body: s3controlTagBody("k", "v")},
			{method: http.MethodDelete, query: url.Values{"tagKeys": {"k"}}},
		} {
			t.Run(r.method+" "+arn, func(t *testing.T) {
				r.path = "/v20180820/tags/" + arn
				requireS3ControlError(t, env.do(t, r), http.StatusBadRequest, "InvalidRequest")
			})
		}
	}
}

// TestS3Control_TagEdges covers the tag merges at their limits: removing an access point's last
// tag leaves none listed, an UntagResource sent with one tagKeys value removes it, and a bucket's
// merged set is held to 50 tags as PutBucketTagging holds it.
func TestS3Control_TagEdges(t *testing.T) {
	env := newS3ControlEnv(t)
	env.bucket(t, s3controlAccount, "edge-data")
	w := env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/edge",
		body: s3controlCreateBody("edge-data", "<Tags><Tag><Key>only</Key><Value>v</Value></Tag></Tags>")})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	apARN := "arn:aws:s3:us-east-1:123456789012:accesspoint/edge"

	w = env.do(t, s3controlReq{method: http.MethodDelete, path: "/v20180820/tags/" + apARN,
		query: url.Values{"tagKeys": {"only"}}})
	require.Equal(t, http.StatusNoContent, w.Code, "body: %s", w.Body.String())
	assert.Empty(t, s3controlTags(t, env, apARN))

	bucketARN := "arn:aws:s3:::edge-data"
	first := make([]string, 0, 60)
	second := make([]string, 0, 60)
	for i := range 30 {
		first = append(first, fmt.Sprintf("a%02d", i), "v")
		second = append(second, fmt.Sprintf("b%02d", i), "v")
	}
	w = env.do(t, s3controlReq{method: http.MethodPost, path: "/v20180820/tags/" + bucketARN, body: s3controlTagBody(first...)})
	require.Equal(t, http.StatusNoContent, w.Code, "body: %s", w.Body.String())
	w = env.do(t, s3controlReq{method: http.MethodPost, path: "/v20180820/tags/" + bucketARN, body: s3controlTagBody(second...)})
	requireS3ControlError(t, w, http.StatusBadRequest, "InvalidTag")
	assert.Len(t, s3controlTags(t, env, bucketARN), 30, "a refused merge changes nothing")
}

// TestS3Control_AccessPointPolicyStatus_Conditions pins which conditions keep an access point
// policy that grants every principal non-public. The rule is a bucket policy's, except that
// "an access point policy that grants access to a set of access points using
// s3:DataAccessPointArn is considered public" (S3 User Guide, Blocking public access, Access
// points): a wildcard there makes the policy public where a bucket policy would not be.
func TestS3Control_AccessPointPolicyStatus_Conditions(t *testing.T) {
	env := newS3ControlEnv(t)
	env.bucket(t, s3controlAccount, "status-data")
	w := env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/status",
		body: s3controlCreateBody("status-data", s3controlOpenBlock)})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())

	policy := func(condition string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject",` +
			`"Resource":"arn:aws:s3:us-east-1:123456789012:accesspoint/status/object/*","Condition":` + condition + `}]}`
	}
	cases := []struct {
		name      string
		condition string
		public    bool
	}{
		{"a fixed source account", `{"StringEquals":{"aws:SourceAccount":"123456789012"}}`, false},
		{"a fixed data access point", `{"StringEquals":{"s3:DataAccessPointArn":` +
			`"arn:aws:s3:us-east-1:123456789012:accesspoint/status"}}`, false},
		{"several fixed data access points", `{"StringEquals":{"s3:DataAccessPointArn":[` +
			`"arn:aws:s3:us-east-1:123456789012:accesspoint/status","arn:aws:s3:us-east-1:123456789012:accesspoint/other"]}}`, false},
		{"a wildcard data access point", `{"StringLike":{"s3:DataAccessPointArn":` +
			`"arn:aws:s3:us-east-1:123456789012:accesspoint/*"}}`, true},
		{"one wildcard among fixed data access points", `{"StringLike":{"s3:DataAccessPointArn":[` +
			`"arn:aws:s3:us-east-1:123456789012:accesspoint/status","arn:aws:s3:us-east-1:123456789012:accesspoint/*"]}}`, true},
		{"an empty data access point list", `{"StringEquals":{"s3:DataAccessPointArn":[]}}`, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/status/policy",
				body: s3controlPolicyBody(policy(tc.condition))})
			require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
			assert.Equal(t, tc.public, s3controlPolicyStatus(t, env, "status"))
		})
	}
}
