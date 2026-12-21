package emulator_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// s3controlParse parses a raw request to host and path, signed for s3, with the
// x-amz-account-id header when account is non-empty.
func s3controlParse(t *testing.T, method, host, path, account string) *emulator.AWSRequest {
	t.Helper()
	r := httptest.NewRequest(method, "http://"+host+path, nil)
	r.Host = host
	r.Header.Set("Authorization", principalAuthHeader("AKIATEST12345678901", "s3"))
	if account != "" {
		r.Header.Set("x-amz-account-id", account)
	}
	req, _, err := emulator.ParseAWSRequest(r)
	require.NoError(t, err)
	return req
}

// TestS3Control_Routing pins how a request signed for s3 is told apart from an S3 one (#1717).
// Both APIs sign with s3; a custom endpoint carries the account ID where a virtual-hosted bucket
// would sit, so the /v20180820/ path and the x-amz-account-id header together decide.
func TestS3Control_Routing(t *testing.T) {
	const pab = "/v20180820/configuration/publicAccessBlock"
	cases := []struct {
		name, method, host, path, account string
		service, path2, operation         string
	}{
		{
			name: "custom endpoint with the account host prefix", method: http.MethodGet,
			host: "123456789012.localhost:4566", path: pab, account: "123456789012",
			service: "s3control", path2: pab, operation: "GetPublicAccessBlock",
		},
		{
			name: "custom endpoint without the host prefix", method: http.MethodPut,
			host: "localhost:4566", path: "/v20180820/accesspoint/ap1", account: "123456789012",
			service: "s3control", path2: "/v20180820/accesspoint/ap1", operation: "CreateAccessPoint",
		},
		{
			name: "loopback address", method: http.MethodPost,
			host: "127.0.0.1:4566", path: "/v20180820/tags/arn:aws:s3:::b", account: "123456789012",
			service: "s3control", path2: "/v20180820/tags/arn:aws:s3:::b", operation: "TagResource",
		},
		{
			// The guard: a bucket literally named v20180820, path-style, is S3. No S3
			// operation sends x-amz-account-id.
			name: "bucket named v20180820, path-style", method: http.MethodPut,
			host: "localhost:4566", path: "/v20180820/configuration/publicAccessBlock",
			service: "s3", path2: "/v20180820/configuration/publicAccessBlock", operation: "PutObject",
		},
		{
			name: "bucket named v20180820, virtual-hosted", method: http.MethodGet,
			host: "v20180820.localhost:4566", path: "/key",
			service: "s3", path2: "/v20180820/key", operation: "GetObject",
		},
		{
			// Without the header the account prefix reads as a bucket, as it always has.
			name: "custom endpoint, no header", method: http.MethodGet,
			host: "123456789012.localhost:4566", path: pab,
			service: "s3", path2: "/123456789012" + pab, operation: "GetObject",
		},
		{
			// An amazonaws.com S3 host names S3, whatever headers ride along.
			name: "S3's own host with the header", method: http.MethodGet,
			host: "s3.us-east-1.amazonaws.com", path: pab, account: "123456789012",
			service: "s3", path2: pab, operation: "GetObject",
		},
		{
			name: "S3 Control's own host", method: http.MethodDelete,
			host: "123456789012.s3-control.us-west-2.amazonaws.com", path: pab, account: "123456789012",
			service: "s3control", path2: pab, operation: "DeletePublicAccessBlock",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := s3controlParse(t, tc.method, tc.host, tc.path, tc.account)
			assert.Equal(t, tc.service, req.Service)
			assert.Equal(t, tc.path2, req.Path)
			assert.Equal(t, tc.operation, req.Operation)
		})
	}
}

// TestS3Control_Hosts pins every S3 Control endpoint shape to the plugin, and the Region each
// carries: plain, FIPS and dualstack, each with and without the "{AccountId}." host prefix the
// s3control model gives its account-scoped operations.
func TestS3Control_Hosts(t *testing.T) {
	cases := []struct {
		host, service, region string
	}{
		{"s3-control.us-east-1.amazonaws.com", "s3control", "us-east-1"},
		{"123456789012.s3-control.us-west-2.amazonaws.com", "s3control", "us-west-2"},
		{"s3-control-fips.us-east-2.amazonaws.com", "s3control", "us-east-2"},
		{"123456789012.s3-control-fips.us-gov-west-1.amazonaws.com", "s3control", "us-gov-west-1"},
		{"s3-control.dualstack.eu-west-1.amazonaws.com", "s3control", "eu-west-1"},
		{"123456789012.s3-control.dualstack.ap-southeast-2.amazonaws.com", "s3control", "ap-southeast-2"},
		{"s3-control-fips.dualstack.us-east-1.amazonaws.com", "s3control", "us-east-1"},
		{"123456789012.s3-control-fips.dualstack.ca-central-1.amazonaws.com", "s3control", "ca-central-1"},
		// A label that is not an account ID ahead of s3-control is not S3 Control's shape.
		{"mybucket.s3-control.us-east-1.amazonaws.com", "mybucket", ""},
		// The label after s3-control must be a Region or "dualstack", as the endpoint shapes are.
		{"123456789012.s3-control.notaregion.amazonaws.com", "123456789012", ""},
		{"s3-control.dualstack.notaregion.amazonaws.com", "s3-control", ""},
		{"s3-control.dualstack.amazonaws.com", "s3-control", ""},
		{"s3-control.amazonaws.com", "s3-control", ""},
	}
	for _, tc := range cases {
		t.Run(tc.host, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "http://"+tc.host+"/v20180820/jobs", nil)
			r.Host = tc.host
			req, reqCtx, err := emulator.ParseAWSRequest(r)
			require.NoError(t, err)
			assert.Equal(t, tc.service, req.Service)
			if tc.region != "" {
				assert.Equal(t, tc.region, reqCtx.Region)
			}
		})
	}
}

// TestS3Control_BucketNamedLikeTheVersionServesS3 drives the guard through the server: a bucket
// named v20180820 holds an object whose key looks like an S3 Control path, and S3 serves both.
func TestS3Control_BucketNamedLikeTheVersionServesS3(t *testing.T) {
	env := newS3ControlEnv(t)
	send := func(method, path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "http://localhost:4566"+path, strings.NewReader(body))
		r.Host = "localhost:4566"
		r.Header.Set("Authorization", principalAuthHeader("AKIATEST12345678901", "s3"))
		w := httptest.NewRecorder()
		env.srv.ServeHTTP(w, r)
		return w
	}
	w := send(http.MethodPut, "/v20180820", "")
	require.Equal(t, http.StatusOK, w.Code, "CreateBucket: %s", w.Body.String())
	w = send(http.MethodPut, "/v20180820/configuration/publicAccessBlock", "object body")
	require.Equal(t, http.StatusOK, w.Code, "PutObject: %s", w.Body.String())
	w = send(http.MethodGet, "/v20180820/configuration/publicAccessBlock", "")
	require.Equal(t, http.StatusOK, w.Code, "GetObject: %s", w.Body.String())
	assert.Equal(t, "object body", w.Body.String())
}
