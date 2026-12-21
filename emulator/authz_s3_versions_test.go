package emulator_test

import (
	"bytes"
	"encoding/xml"
	"io"
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// s3AuthzAllowDeny allows allow and denies deny, both on every resource.
func s3AuthzAllowDeny(allow, deny string) emulator.PolicyDocument {
	return s3AuthzPolicy([]string{allow}, emulator.PolicyStatement{
		Effect: "Deny", Action: emulator.StringOrSlice{deny}, Resource: emulator.StringOrSlice{"*"},
	})
}

// TestS3Authz_VersionScopedRequestsAuthorizeAsTheVersionAction requires each object operation
// naming a version to authorize as its version action, so the guard against permanent deletion,
// "Allow s3:DeleteObject, Deny s3:DeleteObjectVersion", refuses the versioned request and allows
// the plain one.
func TestS3Authz_VersionScopedRequestsAuthorizeAsTheVersionAction(t *testing.T) {
	t.Parallel()
	cases := []struct {
		op, method string
		params     map[string]string
		plain      string
		versioned  string
	}{
		{op: "DeleteObject", method: http.MethodDelete, plain: "s3:DeleteObject", versioned: "s3:DeleteObjectVersion"},
		{op: "GetObject", method: http.MethodGet, plain: "s3:GetObject", versioned: "s3:GetObjectVersion"},
		{op: "HeadObject", method: http.MethodHead, plain: "s3:GetObject", versioned: "s3:GetObjectVersion"},
		{op: "GetObjectAcl", method: http.MethodGet, params: map[string]string{"acl": ""},
			plain: "s3:GetObjectAcl", versioned: "s3:GetObjectVersionAcl"},
		{op: "PutObjectAcl", method: http.MethodPut, params: map[string]string{"acl": ""},
			plain: "s3:PutObjectAcl", versioned: "s3:PutObjectVersionAcl"},
		{op: "GetObjectTagging", method: http.MethodGet, params: map[string]string{"tagging": ""},
			plain: "s3:GetObjectTagging", versioned: "s3:GetObjectVersionTagging"},
		{op: "PutObjectTagging", method: http.MethodPut, params: map[string]string{"tagging": ""},
			plain: "s3:PutObjectTagging", versioned: "s3:PutObjectVersionTagging"},
		{op: "DeleteObjectTagging", method: http.MethodDelete, params: map[string]string{"tagging": ""},
			plain: "s3:DeleteObjectTagging", versioned: "s3:DeleteObjectVersionTagging"},
	}
	for _, tc := range cases {
		t.Run(tc.op, func(t *testing.T) {
			t.Parallel()
			req := func(versionID string) *emulator.AWSRequest {
				params := map[string]string{}
				for k, v := range tc.params {
					params[k] = v
				}
				if versionID != "" {
					params["versionId"] = versionID
				}
				return &emulator.AWSRequest{Service: "s3", Operation: tc.op, HTTPMethod: tc.method,
					Path: "/b/k", Params: params, Headers: map[string]string{}}
			}
			guard := s3AuthzAllowDeny(tc.plain, tc.versioned)
			requireS3Denied(t, s3AuthzCheck(t, "guarded", guard, req("v1")), tc.versioned)
			requireS3Denied(t, s3AuthzCheck(t, "guarded", guard, req("null")), tc.versioned)
			assert.NoError(t, s3AuthzCheck(t, "guarded", guard, req("")), "the plain request needs only %s", tc.plain)
			assert.NoError(t, s3AuthzCheck(t, "versioner", s3AuthzPolicy([]string{tc.versioned}), req("v1")))
			requireS3Denied(t, s3AuthzCheck(t, "plain", s3AuthzPolicy([]string{tc.plain}), req("v1")), tc.versioned)
		})
	}
}

// TestS3Authz_ObjectReadsWithoutAnActionOfTheirOwn requires the object reads that have no IAM
// action of their own to authorize as s3:GetObject, and a version-scoped retention read, which
// has no version action, as its plain action.
func TestS3Authz_ObjectReadsWithoutAnActionOfTheirOwn(t *testing.T) {
	t.Parallel()
	cases := []struct {
		op, method, action string
		params             map[string]string
	}{
		{op: "HeadObject", method: http.MethodHead, action: "s3:GetObject"},
		{op: "SelectObjectContent", method: http.MethodPost, action: "s3:GetObject",
			params: map[string]string{"select": "", "select-type": "2"}},
		{op: "GetObjectAttributes", method: http.MethodGet, action: "s3:GetObject",
			params: map[string]string{"attributes": ""}},
		{op: "GetObjectAttributes", method: http.MethodGet, action: "s3:GetObjectVersion",
			params: map[string]string{"attributes": "", "versionId": "v1"}},
		{op: "GetObjectRetention", method: http.MethodGet, action: "s3:GetObjectRetention",
			params: map[string]string{"retention": "", "versionId": "v1"}},
	}
	for _, tc := range cases {
		t.Run(tc.op+" as "+tc.action, func(t *testing.T) {
			t.Parallel()
			req := &emulator.AWSRequest{Service: "s3", Operation: tc.op, HTTPMethod: tc.method,
				Path: "/b/k", Params: tc.params, Headers: map[string]string{}}
			assert.NoError(t, s3AuthzCheck(t, "reader", s3AuthzPolicy([]string{tc.action}), req))
			requireS3Denied(t, s3AuthzCheck(t, "named", s3AuthzPolicy([]string{"s3:" + tc.op + "Version"}), req), tc.action)
		})
	}
}

// TestS3Authz_DeleteObjectsIsDecidedPerObject requires a DeleteObjects request to be authorized
// against each object it names rather than against the bucket, and a request naming no object to
// keep the request-level decision.
func TestS3Authz_DeleteObjectsIsDecidedPerObject(t *testing.T) {
	t.Parallel()
	objectsOnly := emulator.PolicyDocument{Version: "2012-10-17", Statement: []emulator.PolicyStatement{{
		Effect: "Allow", Action: emulator.StringOrSlice{"s3:DeleteObject"},
		Resource: emulator.StringOrSlice{"arn:aws:s3:::b/*"},
	}}}
	bucketOnly := emulator.PolicyDocument{Version: "2012-10-17", Statement: []emulator.PolicyStatement{{
		Effect: "Allow", Action: emulator.StringOrSlice{"s3:DeleteObject"},
		Resource: emulator.StringOrSlice{"arn:aws:s3:::b"},
	}}}
	req := func(body string) *emulator.AWSRequest {
		return &emulator.AWSRequest{Service: "s3", Operation: "DeleteObjects", HTTPMethod: http.MethodPost,
			Path: "/b", Params: map[string]string{"delete": ""}, Headers: map[string]string{}, Body: []byte(body)}
	}
	const entries = `<Delete><Object><Key>k</Key></Object></Delete>`

	assert.NoError(t, s3AuthzCheck(t, "objects", objectsOnly, req(entries)),
		"an object-scoped grant reaches the objects the request names")
	assert.NoError(t, s3AuthzCheck(t, "objects", objectsOnly,
		req(`<Delete><Object><Key>k</Key></Object><Object><Key>k</Key></Object></Delete>`)),
		"an entry named twice is decided once")
	// A refused entry is the handler's to report, so the request itself is not refused.
	assert.NoError(t, s3AuthzCheck(t, "bucket", bucketOnly, req(entries)))
	// A body naming no object, or one that does not parse, deletes nothing, and is decided at
	// the bucket as one request.
	for _, body := range []string{"", `<Delete></Delete>`, `<Delete><Object><Key></Key></Object></Delete>`, "<Delete"} {
		assert.NoError(t, s3AuthzCheck(t, "bucket", bucketOnly, req(body)), "body %q", body)
		requireS3Denied(t, s3AuthzCheck(t, "objects", objectsOnly, req(body)), "s3:DeleteObject")
	}
}

// s3AsCall sends an S3 request to ts signed (unverified) with accessKeyID.
func s3AsCall(t *testing.T, ts *emulator.TestServer, method, path, accessKeyID string, body []byte,
	headers map[string]string) (int, http.Header, string) {
	t.Helper()
	r, err := http.NewRequestWithContext(t.Context(), method, ts.URL+path, bytes.NewReader(body))
	require.NoError(t, err)
	r.Header.Set("Authorization", trustAuthHeader(accessKeyID, "s3"))
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	out, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, resp.Header, string(out)
}

// TestS3Authz_VersionGuardHoldsOverTheWire runs the guard against permanent deletion and its read
// counterpart through the server: a session allowed every S3 action but s3:DeleteObjectVersion
// and s3:GetObjectVersion cannot delete or read a version, by DeleteObject, DeleteObjects, GetObject,
// HeadObject or a copy, and can still make the plain calls.
func TestS3Authz_VersionGuardHoldsOverTheWire(t *testing.T) {
	t.Parallel()
	ts := emulator.StartTestServer(t)
	const setup = "AKIAIOSFODNN7EXAMPLE"
	const bucket = "/version-guard"
	call := func(key, method, path string, body []byte, headers map[string]string) (int, http.Header, string) {
		t.Helper()
		return s3AsCall(t, ts, method, path, key, body, headers)
	}
	status, _, body := call(setup, http.MethodPut, bucket, nil, nil)
	require.Equal(t, http.StatusOK, status, body)
	status, _, body = call(setup, http.MethodPut, bucket+"?versioning", []byte(
		`<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`), nil)
	require.Equal(t, http.StatusOK, status, body)
	status, hdr, body := call(setup, http.MethodPut, bucket+"/k", []byte("v1"), nil)
	require.Equal(t, http.StatusOK, status, body)
	v1 := hdr.Get("x-amz-version-id")
	require.NotEmpty(t, v1)
	status, _, body = call(setup, http.MethodPut, bucket+"/other", []byte("other"), nil)
	require.Equal(t, http.StatusOK, status, body)
	versionPath := bucket + "/k?versionId=" + url.QueryEscape(v1)

	key := tsAdminSession(t, ts, url.Values{"Policy": {`{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"s3:*","Resource":"*"},
		{"Effect":"Deny","Action":["s3:DeleteObjectVersion","s3:GetObjectVersion"],"Resource":"*"}]}`}})

	status, _, body = call(key, http.MethodGet, versionPath, nil, nil)
	assert.Equal(t, http.StatusForbidden, status, "GetObject of a version: %s", body)
	status, _, _ = call(key, http.MethodHead, versionPath, nil, nil)
	assert.Equal(t, http.StatusForbidden, status, "HeadObject of a version")
	status, _, body = call(key, http.MethodPut, bucket+"/copy", nil,
		map[string]string{"x-amz-copy-source": versionPath})
	assert.Equal(t, http.StatusForbidden, status, "a copy of a version: %s", body)
	status, _, body = call(key, http.MethodDelete, versionPath, nil, nil)
	assert.Equal(t, http.StatusForbidden, status, "DeleteObject of a version: %s", body)

	status, _, body = call(key, http.MethodGet, bucket+"/k", nil, nil)
	assert.Equal(t, http.StatusOK, status, "GetObject: %s", body)
	status, _, _ = call(key, http.MethodHead, bucket+"/k", nil, nil)
	assert.Equal(t, http.StatusOK, status, "HeadObject")

	// One batch naming a version and a plain key: the version is refused under <Error>, and the
	// plain key is deleted.
	status, _, body = call(key, http.MethodPost, bucket+"?delete", []byte(
		`<Delete><Object><Key>k</Key><VersionId>`+v1+`</VersionId></Object><Object><Key>other</Key></Object></Delete>`), nil)
	require.Equal(t, http.StatusOK, status, body)
	var result struct {
		Deleted []struct {
			Key string `xml:"Key"`
		} `xml:"Deleted"`
		Errors []struct {
			Key       string `xml:"Key"`
			VersionID string `xml:"VersionId"`
			Code      string `xml:"Code"`
			Message   string `xml:"Message"`
		} `xml:"Error"`
	}
	require.NoError(t, xml.Unmarshal([]byte(body), &result), body)
	require.Len(t, result.Errors, 1, body)
	assert.Equal(t, "k", result.Errors[0].Key)
	assert.Equal(t, v1, result.Errors[0].VersionID)
	assert.Equal(t, "AccessDenied", result.Errors[0].Code)
	assert.Equal(t, "Access Denied", result.Errors[0].Message)
	require.Len(t, result.Deleted, 1, body)
	assert.Equal(t, "other", result.Deleted[0].Key)

	// The plain delete is allowed, and leaves a delete marker over the version.
	status, _, body = call(key, http.MethodDelete, bucket+"/k", nil, nil)
	assert.Equal(t, http.StatusNoContent, status, "DeleteObject: %s", body)

	// Every refused call left the version where it was.
	status, _, body = call(setup, http.MethodGet, versionPath, nil, nil)
	require.Equal(t, http.StatusOK, status, body)
	assert.Equal(t, "v1", body)
	status, _, _ = call(setup, http.MethodHead, bucket+"/copy", nil, nil)
	assert.Equal(t, http.StatusNotFound, status, "the refused copy wrote nothing")

	// A caller holding s3:DeleteObjectVersion removes the version through the same batch.
	status, _, body = call(setup, http.MethodPost, bucket+"?delete", []byte(
		`<Delete><Object><Key>k</Key><VersionId>`+v1+`</VersionId></Object></Delete>`), nil)
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, "<VersionId>"+v1+"</VersionId>")
	assert.NotContains(t, body, "<Error>")
	status, _, _ = call(setup, http.MethodGet, versionPath, nil, nil)
	assert.Equal(t, http.StatusNotFound, status, "the version is gone")
}
