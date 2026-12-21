package emulator_test

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

const (
	// s3controlAccount is the default account every unsigned or default-key request resolves to.
	s3controlAccount = "123456789012"
	// s3controlOther is a second account, reached by signing with its registered key.
	s3controlOther = "210987654321"
)

// s3controlClock is the simulated time every S3 Control test server is frozen at.
var s3controlClock = time.Date(2026, 3, 1, 9, 30, 0, 0, time.UTC)

// s3controlEnv is a server with the default plugins, frozen at s3controlClock, whose credential
// registry also holds s3controlOther's key.
type s3controlEnv struct {
	srv   *emulator.Server
	state emulator.StateManager
}

// newS3ControlEnv builds an s3controlEnv.
func newS3ControlEnv(t *testing.T) *s3controlEnv {
	t.Helper()
	return newS3ControlEnvWith(t, emulator.NewMemoryStateManager())
}

// newS3ControlEnvWith builds an s3controlEnv over state.
func newS3ControlEnvWith(t *testing.T, state emulator.StateManager) *s3controlEnv {
	t.Helper()
	cfg := emulator.DefaultConfig()
	tc := emulator.NewTimeController(s3controlClock)
	tc.SetScale(0)
	logger := emulator.NewDefaultLogger(slog.LevelError, false)
	store := emulator.NewEventStore(cfg.EventStore.ToEventStoreConfig(), emulator.WithTimeController(tc))
	registry := emulator.NewPluginRegistry()
	require.NoError(t, emulator.RegisterDefaultPlugins(context.Background(), registry, state, tc, logger, store, nil))
	creds := emulator.NewCredentialRegistry()
	creds.Register(testCredentialsFor(s3controlOther))
	return &s3controlEnv{
		srv:   emulator.NewServer(*cfg, registry, store, state, tc, logger, emulator.ServerOptions{Credentials: creds}),
		state: state,
	}
}

// s3controlAccessKey is the access key that resolves to account.
func s3controlAccessKey(account string) string {
	if account == s3controlOther {
		return testCredentialsFor(s3controlOther).AccessKeyID
	}
	return "AKIATEST12345678901"
}

// s3controlReq describes one S3 Control call. caller signs the request; header is the
// x-amz-account-id value, defaulting to caller, and "-" omits it.
type s3controlReq struct {
	method, path, body string
	caller, header     string
	host               string
	query              url.Values
}

// do sends r the way an SDK pointed at a custom endpoint does: to "{AccountId}.localhost:4566",
// signed for s3, with the x-amz-account-id header.
func (e *s3controlEnv) do(t *testing.T, r s3controlReq) *httptest.ResponseRecorder {
	t.Helper()
	if r.caller == "" {
		r.caller = s3controlAccount
	}
	header := r.header
	if header == "" {
		header = r.caller
	}
	host := r.host
	if host == "" {
		host = header + ".localhost:4566"
		if header == "-" {
			host = "localhost:4566"
		}
	}
	target := "http://" + host + r.path
	if len(r.query) > 0 {
		target += "?" + r.query.Encode()
	}
	var body io.Reader
	if r.body != "" {
		body = strings.NewReader(r.body)
	}
	req := httptest.NewRequest(r.method, target, body)
	req.Host = host
	req.Header.Set("Authorization", principalAuthHeader(s3controlAccessKey(r.caller), "s3"))
	if header != "-" {
		req.Header.Set("x-amz-account-id", header)
	}
	w := httptest.NewRecorder()
	e.srv.ServeHTTP(w, req)
	return w
}

// s3Call sends an S3 request, path-style, signed by caller.
func (e *s3controlEnv) s3Call(t *testing.T, caller, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, "http://s3.us-east-1.amazonaws.com"+path, rd)
	req.Host = "s3.us-east-1.amazonaws.com"
	req.Header.Set("Authorization", principalAuthHeader(s3controlAccessKey(caller), "s3"))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	e.srv.ServeHTTP(w, req)
	return w
}

// bucket creates a bucket owned by caller, with ACLs enabled so a test can write one.
func (e *s3controlEnv) bucket(t *testing.T, caller, name string) {
	t.Helper()
	w := e.s3Call(t, caller, http.MethodPut, "/"+name, "", map[string]string{"x-amz-object-ownership": "ObjectWriter"})
	require.Equal(t, http.StatusOK, w.Code, "CreateBucket %s: %s", name, w.Body.String())
}

// s3controlErrorCode decodes the <ErrorResponse> S3 Control answers a refusal with.
func s3controlErrorCode(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	var out struct {
		XMLName xml.Name `xml:"ErrorResponse"`
		Code    string   `xml:"Error>Code"`
	}
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &out), "decode error: %s", w.Body.String())
	return out.Code
}

// requireS3ControlError requires w to be a refusal with status and code.
func requireS3ControlError(t *testing.T, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	require.Equal(t, status, w.Code, "body: %s", w.Body.String())
	assert.Equal(t, code, s3controlErrorCode(t, w))
}

const s3controlPABPath = "/v20180820/configuration/publicAccessBlock"

// s3controlPABBody is a PutPublicAccessBlock body with the four settings.
func s3controlPABBody(acls, ignore, policy, restrict bool) string {
	b := func(v bool) string {
		if v {
			return "true"
		}
		return "false"
	}
	return `<PublicAccessBlockConfiguration xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/">` +
		"<BlockPublicAcls>" + b(acls) + "</BlockPublicAcls>" +
		"<IgnorePublicAcls>" + b(ignore) + "</IgnorePublicAcls>" +
		"<BlockPublicPolicy>" + b(policy) + "</BlockPublicPolicy>" +
		"<RestrictPublicBuckets>" + b(restrict) + "</RestrictPublicBuckets>" +
		"</PublicAccessBlockConfiguration>"
}

func TestS3Control_AccountPublicAccessBlock_RoundTrip(t *testing.T) {
	env := newS3ControlEnv(t)

	w := env.do(t, s3controlReq{method: http.MethodGet, path: s3controlPABPath})
	requireS3ControlError(t, w, http.StatusNotFound, "NoSuchPublicAccessBlockConfiguration")

	w = env.do(t, s3controlReq{method: http.MethodPut, path: s3controlPABPath, body: s3controlPABBody(true, false, true, false)})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	assert.Empty(t, w.Body.String())

	w = env.do(t, s3controlReq{method: http.MethodGet, path: s3controlPABPath})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	var got pabConfig
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &got))
	assert.True(t, got.BlockPublicAcls)
	assert.False(t, got.IgnorePublicAcls)
	assert.True(t, got.BlockPublicPolicy)
	assert.False(t, got.RestrictPublicBuckets)

	// Another account's configuration is its own.
	w = env.do(t, s3controlReq{method: http.MethodGet, path: s3controlPABPath, caller: s3controlOther})
	requireS3ControlError(t, w, http.StatusNotFound, "NoSuchPublicAccessBlockConfiguration")

	w = env.do(t, s3controlReq{method: http.MethodDelete, path: s3controlPABPath})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	w = env.do(t, s3controlReq{method: http.MethodGet, path: s3controlPABPath})
	requireS3ControlError(t, w, http.StatusNotFound, "NoSuchPublicAccessBlockConfiguration")

	w = env.do(t, s3controlReq{method: http.MethodPut, path: s3controlPABPath, body: "<not-xml"})
	requireS3ControlError(t, w, http.StatusBadRequest, "MalformedXML")
}

func TestS3Control_AccountHeader(t *testing.T) {
	env := newS3ControlEnv(t)
	cases := []struct {
		name   string
		req    s3controlReq
		status int
		code   string
	}{
		{
			name: "missing on the real endpoint",
			req: s3controlReq{method: http.MethodGet, path: s3controlPABPath, header: "-",
				host: "s3-control.us-east-1.amazonaws.com"},
			status: http.StatusBadRequest, code: "InvalidRequest",
		},
		{
			name:   "not an account ID",
			req:    s3controlReq{method: http.MethodGet, path: s3controlPABPath, header: "12345", host: "12345.s3-control.us-east-1.amazonaws.com"},
			status: http.StatusBadRequest, code: "InvalidRequest",
		},
		{
			name:   "another account's",
			req:    s3controlReq{method: http.MethodGet, path: s3controlPABPath, header: s3controlOther},
			status: http.StatusForbidden, code: "AccessDenied",
		},
		{
			name:   "an operation the plugin does not route",
			req:    s3controlReq{method: http.MethodGet, path: "/v20180820/jobs"},
			status: http.StatusBadRequest, code: "InvalidAction",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			requireS3ControlError(t, env.do(t, tc.req), tc.status, tc.code)
		})
	}
}

// s3controlCreateBody is a CreateAccessPoint body for bucket, with extra elements appended.
func s3controlCreateBody(bucket, extra string) string {
	return `<CreateAccessPointRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/">` +
		"<Bucket>" + bucket + "</Bucket>" + extra + "</CreateAccessPointRequest>"
}

// s3controlAP is GetAccessPoint's result as a test reads it.
type s3controlAP struct {
	Name            string   `xml:"Name"`
	Bucket          string   `xml:"Bucket"`
	NetworkOrigin   string   `xml:"NetworkOrigin"`
	VpcID           string   `xml:"VpcConfiguration>VpcId"`
	BlockPublicAcls bool     `xml:"PublicAccessBlockConfiguration>BlockPublicAcls"`
	BlockPublicPol  bool     `xml:"PublicAccessBlockConfiguration>BlockPublicPolicy"`
	CreationDate    string   `xml:"CreationDate"`
	Alias           string   `xml:"Alias"`
	AccessPointArn  string   `xml:"AccessPointArn"`
	BucketAccountID string   `xml:"BucketAccountId"`
	EndpointKeys    []string `xml:"Endpoints>entry>key"`
	EndpointValues  []string `xml:"Endpoints>entry>value"`
}

func TestS3Control_AccessPoint_Lifecycle(t *testing.T) {
	env := newS3ControlEnv(t)
	env.bucket(t, s3controlAccount, "ap-data")

	w := env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/finance-ap",
		body: s3controlCreateBody("ap-data", "")})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	var created struct {
		Arn   string `xml:"AccessPointArn"`
		Alias string `xml:"Alias"`
	}
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &created))
	assert.Equal(t, "arn:aws:s3:us-east-1:123456789012:accesspoint/finance-ap", created.Arn)
	assert.True(t, strings.HasPrefix(created.Alias, "finance-ap-"), created.Alias)
	assert.True(t, strings.HasSuffix(created.Alias, "-s3alias"), created.Alias)
	assert.Len(t, created.Alias, len("finance-ap")+1+34+len("-s3alias"))

	w = env.do(t, s3controlReq{method: http.MethodGet, path: "/v20180820/accesspoint/finance-ap"})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	var got s3controlAP
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &got))
	assert.Equal(t, "finance-ap", got.Name)
	assert.Equal(t, "ap-data", got.Bucket)
	assert.Equal(t, "Internet", got.NetworkOrigin)
	assert.Empty(t, got.VpcID)
	assert.True(t, got.BlockPublicAcls, "an access point created without the element blocks public access")
	assert.True(t, got.BlockPublicPol)
	assert.Equal(t, s3controlClock.Format(time.RFC3339), got.CreationDate)
	assert.Equal(t, created.Alias, got.Alias)
	assert.Equal(t, created.Arn, got.AccessPointArn)
	assert.Equal(t, s3controlAccount, got.BucketAccountID)
	assert.Equal(t, []string{"ipv4", "fips", "fips_dualstack", "dualstack"}, got.EndpointKeys)
	assert.Equal(t, "s3-accesspoint.us-east-1.amazonaws.com", got.EndpointValues[0])

	w = env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/finance-ap",
		body: s3controlCreateBody("ap-data", "")})
	requireS3ControlError(t, w, http.StatusConflict, "AccessPointAlreadyOwnedByYou")

	w = env.do(t, s3controlReq{method: http.MethodDelete, path: "/v20180820/accesspoint/finance-ap"})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	w = env.do(t, s3controlReq{method: http.MethodGet, path: "/v20180820/accesspoint/finance-ap"})
	requireS3ControlError(t, w, http.StatusNotFound, "NoSuchAccessPoint")
	w = env.do(t, s3controlReq{method: http.MethodDelete, path: "/v20180820/accesspoint/finance-ap"})
	requireS3ControlError(t, w, http.StatusNotFound, "NoSuchAccessPoint")
}

func TestS3Control_AccessPoint_VPCAndExplicitBlock(t *testing.T) {
	env := newS3ControlEnv(t)
	env.bucket(t, s3controlAccount, "ap-vpc")

	w := env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/vpc-ap",
		body: s3controlCreateBody("ap-vpc",
			"<VpcConfiguration><VpcId>vpc-0abc</VpcId></VpcConfiguration>"+
				"<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls></PublicAccessBlockConfiguration>")})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())

	w = env.do(t, s3controlReq{method: http.MethodGet, path: "/v20180820/accesspoint/vpc-ap"})
	require.Equal(t, http.StatusOK, w.Code)
	var got s3controlAP
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &got))
	assert.Equal(t, "VPC", got.NetworkOrigin)
	assert.Equal(t, "vpc-0abc", got.VpcID)
	assert.True(t, got.BlockPublicAcls)
	assert.False(t, got.BlockPublicPol, "a member the element omits is false")

	// A VPC access point's policy is never public, so BlockPublicPolicy cannot refuse one.
	w = env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/vpc-ap/policy",
		body: s3controlPolicyBody(s3controlPublicPolicy("vpc-ap"))})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	assert.False(t, s3controlPolicyStatus(t, env, "vpc-ap"))
}

func TestS3Control_CreateAccessPoint_Refusals(t *testing.T) {
	env := newS3ControlEnv(t)
	env.bucket(t, s3controlAccount, "ap-refusals")
	env.bucket(t, s3controlOther, "ap-foreign")
	require.NoError(t, env.state.Put(context.Background(), "s3", "bucket:ap-west",
		[]byte(`{"Name":"ap-west","Region":"us-west-2","account_id":"123456789012"}`)))

	cases := []struct {
		name, apName, body string
		status             int
		code               string
	}{
		{"uppercase name", "Finance", s3controlCreateBody("ap-refusals", ""), http.StatusBadRequest, "InvalidAccessPoint"},
		{"short name", "ab", s3controlCreateBody("ap-refusals", ""), http.StatusBadRequest, "InvalidAccessPoint"},
		{"leading hyphen", "-abc", s3controlCreateBody("ap-refusals", ""), http.StatusBadRequest, "InvalidAccessPoint"},
		{"reserved suffix", "data-s3alias", s3controlCreateBody("ap-refusals", ""), http.StatusBadRequest, "InvalidAccessPoint"},
		{"no bucket element", "nobucket", `<CreateAccessPointRequest/>`, http.StatusBadRequest, "MalformedXML"},
		{"unparsable body", "badbody", `<CreateAccessPointRequest>`, http.StatusBadRequest, "MalformedXML"},
		{"empty VpcId", "emptyvpc", s3controlCreateBody("ap-refusals", "<VpcConfiguration/>"), http.StatusBadRequest, "MalformedXML"},
		{"bad BucketAccountId", "badowner", s3controlCreateBody("ap-refusals", "<BucketAccountId>1</BucketAccountId>"), http.StatusBadRequest, "InvalidRequest"},
		{"missing bucket", "missing", s3controlCreateBody("ap-nope", ""), http.StatusNotFound, "NoSuchBucket"},
		{"bucket in another Region", "west", s3controlCreateBody("ap-west", ""), http.StatusBadRequest, "InvalidRequest"},
		{"another account's bucket unnamed", "foreign", s3controlCreateBody("ap-foreign", ""), http.StatusForbidden, "AccessDenied"},
		{"reserved tag key", "awstag", s3controlCreateBody("ap-refusals", "<Tags><Tag><Key>aws:x</Key><Value>v</Value></Tag></Tags>"), http.StatusBadRequest, "InvalidTag"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/" + tc.apName, body: tc.body})
			requireS3ControlError(t, w, tc.status, tc.code)
		})
	}

	// A cross-account access point names the bucket's owner.
	w := env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/cross",
		body: s3controlCreateBody("ap-foreign", "<BucketAccountId>"+s3controlOther+"</BucketAccountId>")})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	w = env.do(t, s3controlReq{method: http.MethodGet, path: "/v20180820/accesspoint/cross"})
	var got s3controlAP
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &got))
	assert.Equal(t, s3controlOther, got.BucketAccountID)
}

func TestS3Control_ListAccessPoints(t *testing.T) {
	env := newS3ControlEnv(t)
	env.bucket(t, s3controlAccount, "list-a")
	env.bucket(t, s3controlAccount, "list-b")
	for _, ap := range []struct{ name, bucket string }{{"ap-c", "list-a"}, {"ap-a", "list-a"}, {"ap-b", "list-b"}} {
		w := env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/" + ap.name,
			body: s3controlCreateBody(ap.bucket, "")})
		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	}
	// Another account's access point is not listed.
	env.bucket(t, s3controlOther, "list-other")
	w := env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/ap-other", caller: s3controlOther,
		body: s3controlCreateBody("list-other", "")})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())

	type listed struct {
		Names     []string `xml:"AccessPointList>AccessPoint>Name"`
		Buckets   []string `xml:"AccessPointList>AccessPoint>Bucket"`
		NextToken string   `xml:"NextToken"`
	}
	list := func(q url.Values) (listed, *httptest.ResponseRecorder) {
		w := env.do(t, s3controlReq{method: http.MethodGet, path: "/v20180820/accesspoint", query: q})
		var out listed
		if w.Code == http.StatusOK {
			require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &out))
		}
		return out, w
	}

	all, _ := list(nil)
	assert.Equal(t, []string{"ap-a", "ap-b", "ap-c"}, all.Names)
	assert.Empty(t, all.NextToken)

	byBucket, _ := list(url.Values{"bucket": {"list-a"}})
	assert.Equal(t, []string{"ap-a", "ap-c"}, byBucket.Names)

	first, _ := list(url.Values{"maxResults": {"2"}})
	assert.Equal(t, []string{"ap-a", "ap-b"}, first.Names)
	require.NotEmpty(t, first.NextToken)
	second, _ := list(url.Values{"maxResults": {"2"}, "nextToken": {first.NextToken}})
	assert.Equal(t, []string{"ap-c"}, second.Names)
	assert.Empty(t, second.NextToken)

	everything, _ := list(url.Values{"dataSourceType": {"ALL"}})
	assert.Len(t, everything.Names, 3)
	fsx, _ := list(url.Values{"dataSourceType": {"FSX_OPENZFS"}})
	assert.Empty(t, fsx.Names)

	_, w = list(url.Values{"maxResults": {"1001"}})
	requireS3ControlError(t, w, http.StatusBadRequest, "InvalidArgument")
	_, w = list(url.Values{"nextToken": {"garbage"}})
	requireS3ControlError(t, w, http.StatusBadRequest, "InvalidArgument")
}

// s3controlPolicyBody is a PutAccessPointPolicy body carrying policy.
func s3controlPolicyBody(policy string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(policy))
	return `<PutAccessPointPolicyRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/"><Policy>` +
		b.String() + `</Policy></PutAccessPointPolicyRequest>`
}

// s3controlPublicPolicy grants every principal GetObject through the access point.
func s3controlPublicPolicy(name string) string {
	return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject",` +
		`"Resource":"arn:aws:s3:us-east-1:123456789012:accesspoint/` + name + `/object/*"}]}`
}

// s3controlPrivatePolicy grants one role GetObject through the access point.
func s3controlPrivatePolicy(name string) string {
	return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` +
		`"Principal":{"AWS":"arn:aws:iam::123456789012:role/reader"},"Action":"s3:GetObject",` +
		`"Resource":"arn:aws:s3:us-east-1:123456789012:accesspoint/` + name + `/object/*"}]}`
}

// s3controlPolicyStatus reads GetAccessPointPolicyStatus' IsPublic.
func s3controlPolicyStatus(t *testing.T, env *s3controlEnv, name string) bool {
	t.Helper()
	w := env.do(t, s3controlReq{method: http.MethodGet, path: "/v20180820/accesspoint/" + name + "/policyStatus"})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	var out struct {
		XMLName  xml.Name `xml:"GetAccessPointPolicyStatusResult"`
		IsPublic bool     `xml:"PolicyStatus>IsPublic"`
	}
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &out))
	return out.IsPublic
}

// s3controlOpenBlock is a CreateAccessPoint element turning all four settings off.
const s3controlOpenBlock = "<PublicAccessBlockConfiguration><BlockPublicAcls>false</BlockPublicAcls>" +
	"<IgnorePublicAcls>false</IgnorePublicAcls><BlockPublicPolicy>false</BlockPublicPolicy>" +
	"<RestrictPublicBuckets>false</RestrictPublicBuckets></PublicAccessBlockConfiguration>"

func TestS3Control_AccessPointPolicy(t *testing.T) {
	env := newS3ControlEnv(t)
	env.bucket(t, s3controlAccount, "pol-data")
	for _, ap := range []struct{ name, extra string }{{"locked", ""}, {"open", s3controlOpenBlock}} {
		w := env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/" + ap.name,
			body: s3controlCreateBody("pol-data", ap.extra)})
		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	}

	w := env.do(t, s3controlReq{method: http.MethodGet, path: "/v20180820/accesspoint/open/policy"})
	requireS3ControlError(t, w, http.StatusNotFound, "NoSuchAccessPointPolicy")
	w = env.do(t, s3controlReq{method: http.MethodGet, path: "/v20180820/accesspoint/open/policyStatus"})
	requireS3ControlError(t, w, http.StatusNotFound, "NoSuchAccessPointPolicy")

	// A private policy is stored and read back verbatim.
	w = env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/locked/policy",
		body: s3controlPolicyBody(s3controlPrivatePolicy("locked"))})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	w = env.do(t, s3controlReq{method: http.MethodGet, path: "/v20180820/accesspoint/locked/policy"})
	require.Equal(t, http.StatusOK, w.Code)
	var pol struct {
		XMLName xml.Name `xml:"GetAccessPointPolicyResult"`
		Policy  string   `xml:"Policy"`
	}
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &pol))
	assert.JSONEq(t, s3controlPrivatePolicy("locked"), pol.Policy)
	assert.False(t, s3controlPolicyStatus(t, env, "locked"))

	// The access point's own BlockPublicPolicy, on by default, refuses a public policy.
	w = env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/locked/policy",
		body: s3controlPolicyBody(s3controlPublicPolicy("locked"))})
	requireS3ControlError(t, w, http.StatusForbidden, "AccessDenied")

	// With every setting off, a public policy is accepted and reported public.
	w = env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/open/policy",
		body: s3controlPolicyBody(s3controlPublicPolicy("open"))})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	assert.True(t, s3controlPolicyStatus(t, env, "open"))

	w = env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/open/policy",
		body: s3controlPolicyBody("{not json")})
	requireS3ControlError(t, w, http.StatusBadRequest, "MalformedPolicy")
	w = env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/open/policy",
		body: "<PutAccessPointPolicyRequest/>"})
	requireS3ControlError(t, w, http.StatusBadRequest, "MalformedXML")
	w = env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/absent/policy",
		body: s3controlPolicyBody(s3controlPrivatePolicy("absent"))})
	requireS3ControlError(t, w, http.StatusNotFound, "NoSuchAccessPoint")

	// Delete is idempotent.
	for range 2 {
		w = env.do(t, s3controlReq{method: http.MethodDelete, path: "/v20180820/accesspoint/open/policy"})
		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	}
	w = env.do(t, s3controlReq{method: http.MethodGet, path: "/v20180820/accesspoint/open/policy"})
	requireS3ControlError(t, w, http.StatusNotFound, "NoSuchAccessPointPolicy")
}

// TestS3Control_AccessPointPolicy_BlockedByAccountAndBucket asserts the most restrictive of the
// access point's, the account's and the same-account bucket's settings decides.
func TestS3Control_AccessPointPolicy_BlockedByAccountAndBucket(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T, env *s3controlEnv)
	}{
		{"account BlockPublicPolicy", func(t *testing.T, env *s3controlEnv) {
			w := env.do(t, s3controlReq{method: http.MethodPut, path: s3controlPABPath, body: s3controlPABBody(false, false, true, false)})
			require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
		}},
		{"bucket BlockPublicPolicy", func(t *testing.T, env *s3controlEnv) {
			w := env.s3Call(t, s3controlAccount, http.MethodPut, "/blk-data?publicAccessBlock", pabAllTrue, nil)
			require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newS3ControlEnv(t)
			env.bucket(t, s3controlAccount, "blk-data")
			w := env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/open",
				body: s3controlCreateBody("blk-data", s3controlOpenBlock)})
			require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
			tc.setup(t, env)

			w = env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/open/policy",
				body: s3controlPolicyBody(s3controlPublicPolicy("open"))})
			requireS3ControlError(t, w, http.StatusForbidden, "AccessDenied")
			w = env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/open/policy",
				body: s3controlPolicyBody(s3controlPrivatePolicy("open"))})
			require.Equal(t, http.StatusOK, w.Code, "a private policy is not blocked: %s", w.Body.String())
		})
	}
}

// s3controlTagBody is a TagResource body with the tags, in order.
func s3controlTagBody(kv ...string) string {
	var b strings.Builder
	b.WriteString(`<TagResourceRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/"><Tags>`)
	for i := 0; i+1 < len(kv); i += 2 {
		b.WriteString("<Tag><Key>" + kv[i] + "</Key><Value>" + kv[i+1] + "</Value></Tag>")
	}
	b.WriteString("</Tags></TagResourceRequest>")
	return b.String()
}

// s3controlTags lists a resource's tags as key=value strings.
func s3controlTags(t *testing.T, env *s3controlEnv, arn string) []string {
	t.Helper()
	w := env.do(t, s3controlReq{method: http.MethodGet, path: "/v20180820/tags/" + arn})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	var out struct {
		XMLName xml.Name `xml:"ListTagsForResourceResult"`
		Tags    []struct {
			Key   string `xml:"Key"`
			Value string `xml:"Value"`
		} `xml:"Tags>Tag"`
	}
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &out))
	kv := make([]string, 0, len(out.Tags))
	for _, tag := range out.Tags {
		kv = append(kv, tag.Key+"="+tag.Value)
	}
	return kv
}

func TestS3Control_Tagging(t *testing.T) {
	env := newS3ControlEnv(t)
	env.bucket(t, s3controlAccount, "tag-data")
	w := env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/tagged",
		body: s3controlCreateBody("tag-data", "<Tags><Tag><Key>team</Key><Value>a</Value></Tag></Tags>")})
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	apARN := "arn:aws:s3:us-east-1:123456789012:accesspoint/tagged"
	bucketARN := "arn:aws:s3:::tag-data"

	assert.Equal(t, []string{"team=a"}, s3controlTags(t, env, apARN), "CreateAccessPoint's Tags are the access point's")

	t.Run("access point", func(t *testing.T) {
		w := env.do(t, s3controlReq{method: http.MethodPost, path: "/v20180820/tags/" + apARN, body: s3controlTagBody("env", "dev", "team", "b")})
		require.Equal(t, http.StatusNoContent, w.Code, "body: %s", w.Body.String())
		assert.Equal(t, []string{"env=dev", "team=b"}, s3controlTags(t, env, apARN))

		w = env.do(t, s3controlReq{method: http.MethodDelete, path: "/v20180820/tags/" + apARN,
			query: url.Values{"tagKeys": {"team", "absent"}}})
		require.Equal(t, http.StatusNoContent, w.Code, "body: %s", w.Body.String())
		assert.Equal(t, []string{"env=dev"}, s3controlTags(t, env, apARN))
	})

	t.Run("general purpose bucket", func(t *testing.T) {
		w := env.do(t, s3controlReq{method: http.MethodPost, path: "/v20180820/tags/" + bucketARN, body: s3controlTagBody("cost", "42")})
		require.Equal(t, http.StatusNoContent, w.Code, "body: %s", w.Body.String())
		assert.Equal(t, []string{"cost=42"}, s3controlTags(t, env, bucketARN))

		// The bucket's own tag set, which GetBucketTagging reads.
		w = env.s3Call(t, s3controlAccount, http.MethodGet, "/tag-data?tagging", "", nil)
		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
		assert.Contains(t, w.Body.String(), "<Key>cost</Key>")

		w = env.do(t, s3controlReq{method: http.MethodDelete, path: "/v20180820/tags/" + bucketARN, query: url.Values{"tagKeys": {"cost"}}})
		require.Equal(t, http.StatusNoContent, w.Code, "body: %s", w.Body.String())
		assert.Empty(t, s3controlTags(t, env, bucketARN))
	})

	cases := []struct {
		name   string
		req    s3controlReq
		status int
		code   string
	}{
		{"unsupported ARN", s3controlReq{method: http.MethodGet, path: "/v20180820/tags/arn:aws:sqs:us-east-1:123456789012:q"},
			http.StatusBadRequest, "InvalidRequest"},
		{"another account's access point", s3controlReq{method: http.MethodGet,
			path: "/v20180820/tags/arn:aws:s3:us-east-1:210987654321:accesspoint/x"}, http.StatusForbidden, "AccessDenied"},
		{"unknown access point", s3controlReq{method: http.MethodPost, path: "/v20180820/tags/arn:aws:s3:us-east-1:123456789012:accesspoint/none",
			body: s3controlTagBody("k", "v")}, http.StatusNotFound, "NoSuchAccessPoint"},
		{"unknown bucket", s3controlReq{method: http.MethodPost, path: "/v20180820/tags/arn:aws:s3:::no-such-bucket",
			body: s3controlTagBody("k", "v")}, http.StatusNotFound, "NoSuchBucket"},
		{"unknown bucket listed", s3controlReq{method: http.MethodGet, path: "/v20180820/tags/arn:aws:s3:::no-such-bucket"},
			http.StatusNotFound, "NoSuchBucket"},
		{"reserved key", s3controlReq{method: http.MethodPost, path: "/v20180820/tags/" + apARN, body: s3controlTagBody("aws:k", "v")},
			http.StatusBadRequest, "InvalidTag"},
		{"reserved key removed", s3controlReq{method: http.MethodDelete, path: "/v20180820/tags/" + apARN,
			query: url.Values{"tagKeys": {"aws:k"}}}, http.StatusBadRequest, "InvalidTag"},
		{"unparsable body", s3controlReq{method: http.MethodPost, path: "/v20180820/tags/" + apARN, body: "<TagResourceRequest>"},
			http.StatusBadRequest, "MalformedXML"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			requireS3ControlError(t, env.do(t, tc.req), tc.status, tc.code)
		})
	}

	t.Run("fifty tags at most", func(t *testing.T) {
		kv := make([]string, 0, 100)
		for i := range 50 {
			kv = append(kv, "k"+strings.Repeat("x", i), "v")
		}
		w := env.do(t, s3controlReq{method: http.MethodPost, path: "/v20180820/tags/" + apARN, body: s3controlTagBody(kv...)})
		requireS3ControlError(t, w, http.StatusBadRequest, "InvalidTag")
		assert.Equal(t, []string{"env=dev"}, s3controlTags(t, env, apARN), "a refused merge changes nothing")
	})
}

// TestS3Control_TagResource_ForeignBucket asserts a bucket another account owns cannot be tagged
// or listed through S3 Control.
func TestS3Control_TagResource_ForeignBucket(t *testing.T) {
	env := newS3ControlEnv(t)
	env.bucket(t, s3controlOther, "foreign-tags")
	w := env.do(t, s3controlReq{method: http.MethodPost, path: "/v20180820/tags/arn:aws:s3:::foreign-tags", body: s3controlTagBody("k", "v")})
	requireS3ControlError(t, w, http.StatusForbidden, "AccessDenied")
	w = env.do(t, s3controlReq{method: http.MethodGet, path: "/v20180820/tags/arn:aws:s3:::foreign-tags"})
	requireS3ControlError(t, w, http.StatusForbidden, "AccessDenied")
}

// TestS3Control_AccessPointRecordIsInternal asserts the stored record's bookkeeping fields never
// reach the wire: GetAccessPoint renders its own result shape.
func TestS3Control_AccessPointRecordIsInternal(t *testing.T) {
	env := newS3ControlEnv(t)
	env.bucket(t, s3controlAccount, "rec-data")
	create := env.do(t, s3controlReq{method: http.MethodPut, path: "/v20180820/accesspoint/rec", body: s3controlCreateBody("rec-data", "")})
	require.Equal(t, http.StatusOK, create.Code, "body: %s", create.Body.String())

	raw, err := env.state.Get(context.Background(), "s3control", "access_point:123456789012/us-east-1/rec")
	require.NoError(t, err)
	var rec map[string]any
	require.NoError(t, json.Unmarshal(raw, &rec))
	assert.Equal(t, "123456789012", rec["account_id"])
	assert.Equal(t, "us-east-1", rec["region"])

	bodies := map[string]string{"CreateAccessPoint": create.Body.String()}
	for op, path := range map[string]string{"GetAccessPoint": "/v20180820/accesspoint/rec", "ListAccessPoints": "/v20180820/accesspoint"} {
		w := env.do(t, s3controlReq{method: http.MethodGet, path: path})
		require.Equal(t, http.StatusOK, w.Code)
		bodies[op] = w.Body.String()
	}
	for op, body := range bodies {
		for _, field := range []string{"account_id", "region", "bucket_account_id", "AccountID", "<Region>", "<Policy>", "<Tags>"} {
			assert.NotContains(t, body, field, "%s leaks %s", op, field)
		}
	}
}
