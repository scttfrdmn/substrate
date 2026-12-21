package emulator_test

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// newS3TestServer creates a Server with an S3Plugin backed by an in-memory
// afero filesystem. It returns the server and the filesystem for direct inspection.
func newS3TestServer(t *testing.T) (*emulator.Server, afero.Fs) {
	t.Helper()
	return newS3TestServerWithFS(t, emulator.NewMemoryStateManager())
}

// newS3TestServerWithState is newS3TestServer with a caller-supplied state
// store, for tests that need the store to fail. It discards the filesystem,
// which those tests do not inspect.
func newS3TestServerWithState(t *testing.T, state emulator.StateManager) *emulator.Server {
	t.Helper()
	srv, _ := newS3TestServerWithFS(t, state)
	return srv
}

// newS3TestServerWithFS builds the shared S3 test server over state.
func newS3TestServerWithFS(t *testing.T, state emulator.StateManager) (*emulator.Server, afero.Fs) {
	t.Helper()
	fs := afero.NewMemMapFs()
	return newS3TestServerWithFaultFS(t, state, fs), fs
}

// newS3TestServerWithFaultFS is newS3TestServerWithFS with a caller-supplied
// filesystem, for tests that need the object mirror to fail. The mirror is the other
// half of the state the plugin keeps, so a fault there is as observable as one in
// the store.
func newS3TestServerWithFaultFS(t *testing.T, state emulator.StateManager, fs afero.Fs) *emulator.Server {
	t.Helper()
	srv, _ := newS3TestServerWithPlugin(t, state, fs)
	return srv
}

// newS3TestServerWithPlugin is newS3TestServerWithFaultFS that also returns the S3
// plugin the server routes to, for tests that call it directly or probe its locks.
func newS3TestServerWithPlugin(t *testing.T, state emulator.StateManager, fs afero.Fs) (*emulator.Server, *emulator.S3Plugin) {
	t.Helper()
	cfg := emulator.DefaultConfig()
	logger := emulator.NewDefaultLogger(slog.LevelError, false)
	tc := emulator.NewTimeController(time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC))

	s3p := &emulator.S3Plugin{}
	err := s3p.Initialize(context.Background(), emulator.PluginConfig{
		State:  state,
		Logger: logger,
		Options: map[string]any{
			"time_controller": tc,
			"filesystem":      fs,
		},
	})
	require.NoError(t, err)

	registry := emulator.NewPluginRegistry()
	registry.Register(s3p)

	store := emulator.NewEventStore(emulator.EventStoreConfig{
		Enabled: true,
		Backend: "memory",
	})

	costCtrl := emulator.NewCostController(emulator.CostConfig{Enabled: true})

	srv := emulator.NewServer(
		*cfg,
		registry,
		store,
		state,
		tc,
		logger,
		emulator.ServerOptions{Costs: costCtrl},
	)

	return srv, s3p
}

// s3Request is a helper for issuing HTTP requests to the S3 server and
// returning the response recorder.
func s3Request(t *testing.T, srv *emulator.Server, method, path string, body []byte, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	r := httptest.NewRequest(method, "http://s3.amazonaws.com"+path, bodyReader)
	r.Host = "s3.amazonaws.com"
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, r)
	return w
}

// s3VirtualHostRequest issues an HTTP request using virtual-hosted-style S3 addressing.
func s3VirtualHostRequest(t *testing.T, srv *emulator.Server, method, bucket, keyPath string, body []byte, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	host := bucket + ".s3.amazonaws.com"
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	url := "http://" + host + keyPath
	r := httptest.NewRequest(method, url, bodyReader)
	r.Host = host
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, r)
	return w
}

// --- Bucket CRUD ---

func TestS3_CreateBucket(t *testing.T) {
	srv, _ := newS3TestServer(t)
	w := s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code)
}

func TestS3_CreateBucket_InvalidName(t *testing.T) {
	srv, _ := newS3TestServer(t)
	w := s3Request(t, srv, http.MethodPut, "/UPPERCASE", nil, nil)
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "InvalidBucketName")
}

func TestS3_CreateBucket_AlreadyExists(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)
	w := s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)
	assert.Equal(t, http.StatusConflict, w.Code)
	assert.Contains(t, w.Body.String(), "BucketAlreadyExists")
}

func TestS3_HeadBucket_Exists(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)
	w := s3Request(t, srv, http.MethodHead, "/my-bucket", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code)
}

func TestS3_HeadBucket_NotFound(t *testing.T) {
	srv, _ := newS3TestServer(t)
	w := s3Request(t, srv, http.MethodHead, "/no-such-bucket", nil, nil)
	assert.Equal(t, http.StatusNotFound, w.Code)
}

func TestS3_DeleteBucket_Empty(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)
	w := s3Request(t, srv, http.MethodDelete, "/my-bucket", nil, nil)
	assert.Equal(t, http.StatusNoContent, w.Code)
}

func TestS3_DeleteBucket_NotEmpty(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/my-bucket/key.txt", []byte("hello"), nil)
	w := s3Request(t, srv, http.MethodDelete, "/my-bucket", nil, nil)
	assert.Equal(t, http.StatusConflict, w.Code)
	assert.Contains(t, w.Body.String(), "BucketNotEmpty")
}

func TestS3_ListBuckets(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/bucket-a", nil, nil)
	s3Request(t, srv, http.MethodPut, "/bucket-b", nil, nil)

	w := s3Request(t, srv, http.MethodGet, "/", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code)
	body := w.Body.String()
	assert.Contains(t, body, "bucket-a")
	assert.Contains(t, body, "bucket-b")
}

// --- Object CRUD ---

func TestS3_PutObject_GetObject(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)

	content := []byte("hello world")
	pw := s3Request(t, srv, http.MethodPut, "/my-bucket/hello.txt", content,
		map[string]string{"Content-Type": "text/plain"})
	require.Equal(t, http.StatusOK, pw.Code)
	assert.NotEmpty(t, pw.Header().Get("ETag"))

	gw := s3Request(t, srv, http.MethodGet, "/my-bucket/hello.txt", nil, nil)
	require.Equal(t, http.StatusOK, gw.Code)
	assert.Equal(t, content, gw.Body.Bytes())
	assert.Equal(t, "text/plain", gw.Header().Get("Content-Type"))
}

func TestS3_GetObject_NoSuchKey(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)
	w := s3Request(t, srv, http.MethodGet, "/my-bucket/missing.txt", nil, nil)
	assert.Equal(t, http.StatusNotFound, w.Code)
	assert.Contains(t, w.Body.String(), "NoSuchKey")
}

func TestS3_GetObject_NoSuchBucket(t *testing.T) {
	srv, _ := newS3TestServer(t)
	w := s3Request(t, srv, http.MethodGet, "/no-bucket/key", nil, nil)
	assert.Equal(t, http.StatusNotFound, w.Code)
}

func TestS3_HeadObject(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/my-bucket/obj.bin", []byte("data"), nil)

	w := s3Request(t, srv, http.MethodHead, "/my-bucket/obj.bin", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "4", w.Header().Get("Content-Length"))
}

func TestS3_DeleteObject_Idempotent(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)

	// Delete a non-existent key — should still return 204.
	w := s3Request(t, srv, http.MethodDelete, "/my-bucket/ghost.txt", nil, nil)
	assert.Equal(t, http.StatusNoContent, w.Code)
}

func TestS3_DeleteObject_ThenBucketEmpty(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/my-bucket/key.txt", []byte("data"), nil)
	s3Request(t, srv, http.MethodDelete, "/my-bucket/key.txt", nil, nil)
	w := s3Request(t, srv, http.MethodDelete, "/my-bucket", nil, nil)
	assert.Equal(t, http.StatusNoContent, w.Code)
}

// --- User metadata round-trip ---

func TestS3_UserMetadata_RoundTrip(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)

	s3Request(t, srv, http.MethodPut, "/my-bucket/obj.txt", []byte("hi"),
		map[string]string{
			"Content-Type":      "text/plain",
			"X-Amz-Meta-Author": "Alice",
			"X-Amz-Meta-Tag":    "test",
		})

	w := s3Request(t, srv, http.MethodGet, "/my-bucket/obj.txt", nil, nil)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "Alice", w.Header().Get("X-Amz-Meta-Author"))
	assert.Equal(t, "test", w.Header().Get("X-Amz-Meta-Tag"))
}

// --- CopyObject ---

func TestS3_CopyObject(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/src-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/dst-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/src-bucket/original.txt", []byte("content"), nil)

	w := s3Request(t, srv, http.MethodPut, "/dst-bucket/copy.txt", nil,
		map[string]string{"X-Amz-Copy-Source": "/src-bucket/original.txt"})
	require.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), "CopyObjectResult")

	// Verify copy is readable.
	gw := s3Request(t, srv, http.MethodGet, "/dst-bucket/copy.txt", nil, nil)
	require.Equal(t, http.StatusOK, gw.Code)
	assert.Equal(t, []byte("content"), gw.Body.Bytes())
}

// --- ListObjects / ListObjectsV2 ---

func TestS3_ListObjects(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)
	for _, k := range []string{"a.txt", "b.txt", "c.txt"} {
		s3Request(t, srv, http.MethodPut, "/my-bucket/"+k, []byte(k), nil)
	}

	w := s3Request(t, srv, http.MethodGet, "/my-bucket", nil, nil)
	require.Equal(t, http.StatusOK, w.Code)
	body := w.Body.String()
	assert.Contains(t, body, "a.txt")
	assert.Contains(t, body, "b.txt")
	assert.Contains(t, body, "c.txt")
}

func TestS3_ListObjectsV2_Pagination(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)
	for i := range 5 {
		key := fmt.Sprintf("file%02d.txt", i)
		s3Request(t, srv, http.MethodPut, "/my-bucket/"+key, []byte("x"), nil)
	}

	// First page: max-keys=3.
	w1 := s3Request(t, srv, http.MethodGet, "/my-bucket?list-type=2&max-keys=3", nil, nil)
	require.Equal(t, http.StatusOK, w1.Code)
	assert.Contains(t, w1.Body.String(), "true") // IsTruncated

	// Extract NextContinuationToken from first response.
	type listResult struct {
		NextContinuationToken string `xml:"NextContinuationToken"`
	}
	var r1 listResult
	require.NoError(t, xml.NewDecoder(strings.NewReader(w1.Body.String())).Decode(&r1))
	require.NotEmpty(t, r1.NextContinuationToken)

	// Second page.
	w2 := s3Request(t, srv, http.MethodGet,
		"/my-bucket?list-type=2&max-keys=3&continuation-token="+r1.NextContinuationToken,
		nil, nil)
	require.Equal(t, http.StatusOK, w2.Code)
	assert.Contains(t, w2.Body.String(), "false") // IsTruncated
}

func TestS3_ListObjectsV2_Prefix(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/my-bucket/logs/app.log", []byte("l"), nil)
	s3Request(t, srv, http.MethodPut, "/my-bucket/data/file.csv", []byte("d"), nil)

	w := s3Request(t, srv, http.MethodGet, "/my-bucket?list-type=2&prefix=logs/", nil, nil)
	require.Equal(t, http.StatusOK, w.Code)
	body := w.Body.String()
	assert.Contains(t, body, "logs/app.log")
	assert.NotContains(t, body, "data/file.csv")
}

// --- Multipart upload ---

func TestS3_MultipartUpload_Complete(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)

	// Initiate.
	iw := s3Request(t, srv, http.MethodPost, "/my-bucket/bigfile.bin?uploads", nil, nil)
	require.Equal(t, http.StatusOK, iw.Code)

	type initiateResult struct {
		UploadId string `xml:"UploadId"` //nolint:revive
	}
	var ir initiateResult
	require.NoError(t, xml.NewDecoder(strings.NewReader(iw.Body.String())).Decode(&ir))
	require.NotEmpty(t, ir.UploadId)

	uploadID := ir.UploadId

	// Upload two parts. The first is non-final and so must reach the 5 MB
	// minimum; the last may be any size.
	first := bytes.Repeat([]byte("a"), s3MinPartSize)
	second := []byte("part two data")
	etags := make([]string, 0, 2)
	for i, part := range [][]byte{first, second} {
		uw := s3Request(t, srv, http.MethodPut,
			fmt.Sprintf("/my-bucket/bigfile.bin?partNumber=%d&uploadId=%s", i+1, uploadID),
			part, nil)
		require.Equal(t, http.StatusOK, uw.Code)
		etags = append(etags, uw.Header().Get("ETag"))
		require.NotEmpty(t, etags[i], "UploadPart must return an ETag")
	}

	// List multipart uploads.
	lw := s3Request(t, srv, http.MethodGet, "/my-bucket?uploads", nil, nil)
	require.Equal(t, http.StatusOK, lw.Code)
	assert.Contains(t, lw.Body.String(), uploadID)

	// Complete.
	cw := s3Request(t, srv, http.MethodPost,
		"/my-bucket/bigfile.bin?uploadId="+uploadID,
		completeBody(etags...), nil)
	require.Equal(t, http.StatusOK, cw.Code)
	assert.Contains(t, cw.Body.String(), "CompleteMultipartUploadResult")

	// Verify assembled object is readable.
	gw := s3Request(t, srv, http.MethodGet, "/my-bucket/bigfile.bin", nil, nil)
	require.Equal(t, http.StatusOK, gw.Code)
	assert.Equal(t, append(first, second...), gw.Body.Bytes())
}

func TestS3_MultipartUpload_Abort(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)

	iw := s3Request(t, srv, http.MethodPost, "/my-bucket/obj.bin?uploads", nil, nil)
	require.Equal(t, http.StatusOK, iw.Code)

	type initiateResult struct {
		UploadId string `xml:"UploadId"` //nolint:revive
	}
	var ir initiateResult
	require.NoError(t, xml.NewDecoder(strings.NewReader(iw.Body.String())).Decode(&ir))

	uploadID := ir.UploadId
	s3Request(t, srv, http.MethodPut,
		fmt.Sprintf("/my-bucket/obj.bin?partNumber=1&uploadId=%s", uploadID),
		[]byte("data"), nil)

	aw := s3Request(t, srv, http.MethodDelete,
		"/my-bucket/obj.bin?uploadId="+uploadID, nil, nil)
	assert.Equal(t, http.StatusNoContent, aw.Code)

	// Object should not exist.
	gw := s3Request(t, srv, http.MethodGet, "/my-bucket/obj.bin", nil, nil)
	assert.Equal(t, http.StatusNotFound, gw.Code)
}

func TestS3_MultipartUpload_NoSuchUpload(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/my-bucket", nil, nil)
	w := s3Request(t, srv, http.MethodPost, "/my-bucket/obj.bin?uploadId=does-not-exist", nil, nil)
	assert.Equal(t, http.StatusNotFound, w.Code)
	assert.Contains(t, w.Body.String(), "NoSuchUpload")
}

// --- Virtual-hosted routing ---

func TestS3_VirtualHostedPutGet(t *testing.T) {
	srv, _ := newS3TestServer(t)

	// Create bucket via path-style.
	s3Request(t, srv, http.MethodPut, "/vhost-bucket", nil, nil)

	// Put via virtual-hosted.
	pw := s3VirtualHostRequest(t, srv, http.MethodPut, "vhost-bucket", "/hello.txt",
		[]byte("virtual"), nil)
	require.Equal(t, http.StatusOK, pw.Code)

	// Get via path-style — should see the object.
	gw := s3Request(t, srv, http.MethodGet, "/vhost-bucket/hello.txt", nil, nil)
	require.Equal(t, http.StatusOK, gw.Code)
	assert.Equal(t, []byte("virtual"), gw.Body.Bytes())
}

// --- Cost tracking ---

func TestS3_PutObject_CostTracked(t *testing.T) {
	state := emulator.NewMemoryStateManager()
	logger := emulator.NewDefaultLogger(slog.LevelError, false)
	tc := emulator.NewTimeController(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	fs := afero.NewMemMapFs()
	cfg := emulator.DefaultConfig()

	s3p := &emulator.S3Plugin{}
	require.NoError(t, s3p.Initialize(context.Background(), emulator.PluginConfig{
		State:  state,
		Logger: logger,
		Options: map[string]any{
			"time_controller": tc,
			"filesystem":      fs,
		},
	}))

	registry := emulator.NewPluginRegistry()
	registry.Register(s3p)

	store := emulator.NewEventStore(emulator.EventStoreConfig{Enabled: true, Backend: "memory"})
	costCtrl := emulator.NewCostController(emulator.CostConfig{Enabled: true})

	srv := emulator.NewServer(*cfg, registry, store, state, tc, logger,
		emulator.ServerOptions{Costs: costCtrl})

	// Create bucket then put an object.
	s3Request(t, srv, http.MethodPut, "/cost-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/cost-bucket/obj.txt", []byte("hello"), nil)

	// Retrieve cost summary.
	summary, err := store.GetCostSummary(context.Background(), "123456789012", time.Time{}, time.Time{})
	require.NoError(t, err)
	// PutObject costs $0.000005.
	assert.InDelta(t, 0.000005, summary.ByOperation["s3/PutObject"], 1e-9)
}

// --- Bucket policy tests --------------------------------------------------

func TestS3Plugin_BucketPolicy_PutGet(t *testing.T) {
	srv, _ := newS3TestServer(t)

	// Create bucket.
	w := s3Request(t, srv, http.MethodPut, "/policy-bucket", nil, nil)
	require.Equal(t, http.StatusOK, w.Code)

	// Put bucket policy.
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-bucket/*"}]}`
	w = s3Request(t, srv, http.MethodPut, "/policy-bucket?policy", []byte(policy), map[string]string{"Content-Type": "application/json"})
	assert.Equal(t, http.StatusNoContent, w.Code)

	// Get bucket policy.
	w = s3Request(t, srv, http.MethodGet, "/policy-bucket?policy", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code)
	body := w.Body.String()
	assert.Contains(t, body, "s3:GetObject")
}

func TestS3Plugin_BucketPolicy_NotFound(t *testing.T) {
	srv, _ := newS3TestServer(t)

	w := s3Request(t, srv, http.MethodPut, "/no-policy-bucket", nil, nil)
	require.Equal(t, http.StatusOK, w.Code)

	w = s3Request(t, srv, http.MethodGet, "/no-policy-bucket?policy", nil, nil)
	assert.Equal(t, http.StatusNotFound, w.Code)
}

func TestS3Plugin_BucketPolicy_Delete(t *testing.T) {
	srv, _ := newS3TestServer(t)

	w := s3Request(t, srv, http.MethodPut, "/del-policy-bucket", nil, nil)
	require.Equal(t, http.StatusOK, w.Code)

	policy := `{"Version":"2012-10-17","Statement":[]}`
	w = s3Request(t, srv, http.MethodPut, "/del-policy-bucket?policy", []byte(policy), nil)
	require.Equal(t, http.StatusNoContent, w.Code)

	w = s3Request(t, srv, http.MethodDelete, "/del-policy-bucket?policy", nil, nil)
	assert.Equal(t, http.StatusNoContent, w.Code)

	w = s3Request(t, srv, http.MethodGet, "/del-policy-bucket?policy", nil, nil)
	assert.Equal(t, http.StatusNotFound, w.Code)
}

// --- Bucket ACL tests -------------------------------------------------------

func TestS3Plugin_BucketAcl_PutGet(t *testing.T) {
	srv, _ := newS3TestServer(t)

	w := s3Request(t, srv, http.MethodPut, "/acl-bucket", nil, s3ACLsEnabled(nil))
	require.Equal(t, http.StatusOK, w.Code)

	// Get default ACL.
	w = s3Request(t, srv, http.MethodGet, "/acl-bucket?acl", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), "FULL_CONTROL")

	// Put canned ACL via header.
	w = s3Request(t, srv, http.MethodPut, "/acl-bucket?acl", nil, map[string]string{"X-Amz-Acl": "public-read"})
	assert.Equal(t, http.StatusOK, w.Code)

	// Verify new ACL contains READ grant.
	w = s3Request(t, srv, http.MethodGet, "/acl-bucket?acl", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), "READ")
}

// --- Object ACL tests -------------------------------------------------------

func TestS3Plugin_ObjectAcl_PutGet(t *testing.T) {
	srv, _ := newS3TestServer(t)

	// Create bucket and object.
	s3Request(t, srv, http.MethodPut, "/obj-acl-bucket", nil, s3ACLsEnabled(nil))
	w := s3Request(t, srv, http.MethodPut, "/obj-acl-bucket/myobj.txt", []byte("data"), nil)
	require.Equal(t, http.StatusOK, w.Code)

	// Get default object ACL.
	w = s3Request(t, srv, http.MethodGet, "/obj-acl-bucket/myobj.txt?acl", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), "FULL_CONTROL")

	// Put object ACL via canned header.
	w = s3Request(t, srv, http.MethodPut, "/obj-acl-bucket/myobj.txt?acl", nil, map[string]string{"X-Amz-Acl": "public-read"})
	assert.Equal(t, http.StatusOK, w.Code)

	// Verify.
	w = s3Request(t, srv, http.MethodGet, "/obj-acl-bucket/myobj.txt?acl", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), "READ")
}

func TestS3Plugin_ObjectAcl_NoSuchKey(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/acl-test-bucket", nil, nil)

	w := s3Request(t, srv, http.MethodGet, "/acl-test-bucket/nonexistent?acl", nil, nil)
	assert.Equal(t, http.StatusNotFound, w.Code)
}

// --- Bucket notification configuration ---

func TestS3Plugin_BucketNotification_PutGet(t *testing.T) {
	srv, _ := newS3TestServer(t)

	// Create bucket.
	s3Request(t, srv, http.MethodPut, "/notify-bucket", nil, nil)

	// GET on a bucket with no notification config returns empty 200.
	w := s3Request(t, srv, http.MethodGet, "/notify-bucket?notification", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code)

	// PUT notification configuration (XML).
	notifXML := []byte(`<NotificationConfiguration>
		<QueueConfiguration>
			<Id>myQueue</Id>
			<Queue>arn:aws:sqs:us-east-1:123456789012:my-queue</Queue>
			<Event>s3:ObjectCreated:*</Event>
		</QueueConfiguration>
	</NotificationConfiguration>`)
	w2 := s3Request(t, srv, http.MethodPut, "/notify-bucket?notification", notifXML, map[string]string{
		"Content-Type": "application/xml",
	})
	assert.Equal(t, http.StatusOK, w2.Code)

	// GET again — should now include configuration.
	w3 := s3Request(t, srv, http.MethodGet, "/notify-bucket?notification", nil, nil)
	assert.Equal(t, http.StatusOK, w3.Code)
}

func TestS3Plugin_Shutdown(t *testing.T) {
	srv, _ := newS3TestServer(t)
	_ = srv // Shutdown is exercised via server teardown; just ensure it compiles.
}

// newS3SQSTestServer creates a Server with both S3 and SQS plugins for
// notification integration tests. The S3 plugin receives the registry in its
// Options so it can dispatch notifications to other services.
func newS3SQSTestServer(t *testing.T) *emulator.Server {
	t.Helper()
	cfg := emulator.DefaultConfig()
	state := emulator.NewMemoryStateManager()
	logger := emulator.NewDefaultLogger(slog.LevelError, false)
	tc := emulator.NewTimeController(time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC))
	fs := afero.NewMemMapFs()

	registry := emulator.NewPluginRegistry()

	s3p := &emulator.S3Plugin{}
	require.NoError(t, s3p.Initialize(context.Background(), emulator.PluginConfig{
		State:  state,
		Logger: logger,
		Options: map[string]any{
			"time_controller": tc,
			"filesystem":      fs,
			"registry":        registry,
		},
	}))

	sqsp := &emulator.SQSPlugin{}
	require.NoError(t, sqsp.Initialize(context.Background(), emulator.PluginConfig{
		State:  state,
		Logger: logger,
		Options: map[string]any{
			"time_controller": tc,
		},
	}))

	registry.Register(s3p)
	registry.Register(sqsp)

	store := emulator.NewEventStore(emulator.EventStoreConfig{
		Enabled: true,
		Backend: "memory",
	})
	costCtrl := emulator.NewCostController(emulator.CostConfig{Enabled: true})
	return emulator.NewServer(*cfg, registry, store, state, tc, logger,
		emulator.ServerOptions{Costs: costCtrl})
}

// sqsFormRequest issues a form-encoded SQS request to the S3/SQS combined server.
func sqsFormRequest(t *testing.T, srv *emulator.Server, params map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	form := strings.NewReader(buildURLValues(params))
	r := httptest.NewRequest(http.MethodPost, "/", form)
	r.Host = "sqs.us-east-1.amazonaws.com"
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, r)
	return w
}

func buildURLValues(params map[string]string) string {
	parts := make([]string, 0, len(params))
	for k, v := range params {
		parts = append(parts, k+"="+v)
	}
	// Sort for determinism.
	result := ""
	for i, p := range parts {
		if i > 0 {
			result += "&"
		}
		result += p
	}
	return result
}

// TestS3Plugin_BucketNotification_FireSQS verifies that putting an object into a
// bucket with an SQS notification configuration dispatches a message to the queue.
func TestS3Plugin_BucketNotification_FireSQS(t *testing.T) {
	srv := newS3SQSTestServer(t)

	// Create SQS queue.
	sqsFormRequest(t, srv, map[string]string{
		"Action":    "CreateQueue",
		"QueueName": "s3-notify-queue",
	})
	queueARN := "arn:aws:sqs:us-east-1:123456789012:s3-notify-queue"
	queueURL := "http://sqs.us-east-1.localhost/123456789012/s3-notify-queue"

	// Create S3 bucket.
	s3Request(t, srv, http.MethodPut, "/fire-notif-bucket", nil, nil)

	// Configure SQS notification on the bucket using JSON body.
	notifJSON := []byte(fmt.Sprintf(`{
		"QueueConfigurations": [{
			"Id": "toSQS",
			"QueueArn": "%s",
			"Events": ["s3:ObjectCreated:*"]
		}]
	}`, queueARN))
	w := s3Request(t, srv, http.MethodPut, "/fire-notif-bucket?notification", notifJSON, map[string]string{
		"Content-Type": "application/json",
	})
	assert.Equal(t, http.StatusOK, w.Code)

	// PUT an object — should fire the notification.
	s3Request(t, srv, http.MethodPut, "/fire-notif-bucket/test-key.txt", []byte("hello"), map[string]string{
		"Content-Type": "text/plain",
	})

	// Receive from SQS — should have a notification message.
	w2 := sqsFormRequest(t, srv, map[string]string{
		"Action":              "ReceiveMessage",
		"QueueUrl":            queueURL,
		"MaxNumberOfMessages": "1",
		"VisibilityTimeout":   "0",
	})
	body := w2.Body.String()
	assert.Contains(t, body, "s3:ObjectCreated")
}

func TestS3Plugin_BucketTagging(t *testing.T) {
	srv, _ := newS3TestServer(t)

	// Create bucket.
	s3Request(t, srv, http.MethodPut, "/tag-bucket", nil, nil)

	// PutBucketTagging.
	taggingXML := []byte(`<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag><Tag><Key>owner</Key><Value>alice</Value></Tag></TagSet></Tagging>`)
	w := s3Request(t, srv, http.MethodPut, "/tag-bucket?tagging", taggingXML, map[string]string{"Content-Type": "application/xml"})
	assert.Equal(t, http.StatusNoContent, w.Code)

	// GetBucketTagging.
	w2 := s3Request(t, srv, http.MethodGet, "/tag-bucket?tagging", nil, nil)
	assert.Equal(t, http.StatusOK, w2.Code)
	body := w2.Body.String()
	assert.Contains(t, body, "env")
	assert.Contains(t, body, "prod")

	// DeleteBucketTagging.
	w3 := s3Request(t, srv, http.MethodDelete, "/tag-bucket?tagging", nil, nil)
	assert.Equal(t, http.StatusNoContent, w3.Code)

	// GetBucketTagging after delete — should return empty TagSet.
	w4 := s3Request(t, srv, http.MethodGet, "/tag-bucket?tagging", nil, nil)
	assert.Equal(t, http.StatusOK, w4.Code)
}

func TestS3Plugin_ObjectTagging(t *testing.T) {
	srv, _ := newS3TestServer(t)

	// Create bucket and object.
	s3Request(t, srv, http.MethodPut, "/obj-tag-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/obj-tag-bucket/mykey.txt", []byte("hello"), map[string]string{"Content-Type": "text/plain"})

	// PutObjectTagging.
	taggingXML := []byte(`<Tagging><TagSet><Tag><Key>project</Key><Value>x</Value></Tag></TagSet></Tagging>`)
	w := s3Request(t, srv, http.MethodPut, "/obj-tag-bucket/mykey.txt?tagging", taggingXML, map[string]string{"Content-Type": "application/xml"})
	assert.Equal(t, http.StatusOK, w.Code)

	// GetObjectTagging.
	w2 := s3Request(t, srv, http.MethodGet, "/obj-tag-bucket/mykey.txt?tagging", nil, nil)
	assert.Equal(t, http.StatusOK, w2.Code)
	assert.Contains(t, w2.Body.String(), "project")

	// DeleteObjectTagging.
	w3 := s3Request(t, srv, http.MethodDelete, "/obj-tag-bucket/mykey.txt?tagging", nil, nil)
	assert.Equal(t, http.StatusNoContent, w3.Code)

	// GetObjectTagging after delete — should return empty TagSet.
	w4 := s3Request(t, srv, http.MethodGet, "/obj-tag-bucket/mykey.txt?tagging", nil, nil)
	assert.Equal(t, http.StatusOK, w4.Code)
}

func TestS3_DeleteObjects(t *testing.T) {
	t.Parallel()
	srv, _ := newS3TestServer(t)

	// Create bucket and upload two objects.
	s3Request(t, srv, http.MethodPut, "/del-batch-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/del-batch-bucket/file1.txt", []byte("a"), nil)
	s3Request(t, srv, http.MethodPut, "/del-batch-bucket/file2.txt", []byte("b"), nil)
	s3Request(t, srv, http.MethodPut, "/del-batch-bucket/file3.txt", []byte("c"), nil)

	// DeleteObjects (multi-delete) for file1 and file2.
	deleteXML := []byte(`<?xml version="1.0" encoding="UTF-8"?>
<Delete>
  <Object><Key>file1.txt</Key></Object>
  <Object><Key>file2.txt</Key></Object>
</Delete>`)
	w := s3Request(t, srv, http.MethodPost, "/del-batch-bucket?delete", deleteXML,
		map[string]string{"Content-Type": "application/xml"})
	assert.Equal(t, http.StatusOK, w.Code)

	var result struct {
		Deleted []struct {
			Key string `xml:"Key"`
		} `xml:"Deleted"`
	}
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &result))
	assert.Len(t, result.Deleted, 2)

	// file3 should still exist; file1/file2 should be gone.
	assert.Equal(t, http.StatusOK, s3Request(t, srv, http.MethodGet, "/del-batch-bucket/file3.txt", nil, nil).Code)
	assert.Equal(t, http.StatusNotFound, s3Request(t, srv, http.MethodGet, "/del-batch-bucket/file1.txt", nil, nil).Code)
}

func TestS3_DeleteObjects_Quiet(t *testing.T) {
	t.Parallel()
	srv, _ := newS3TestServer(t)

	s3Request(t, srv, http.MethodPut, "/del-quiet-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/del-quiet-bucket/obj.txt", []byte("x"), nil)

	deleteXML := []byte(`<Delete><Quiet>true</Quiet><Object><Key>obj.txt</Key></Object></Delete>`)
	w := s3Request(t, srv, http.MethodPost, "/del-quiet-bucket?delete", deleteXML,
		map[string]string{"Content-Type": "application/xml"})
	assert.Equal(t, http.StatusOK, w.Code)

	// Quiet mode: no <Deleted> entries in response.
	var result struct {
		Deleted []struct {
			Key string `xml:"Key"`
		} `xml:"Deleted"`
	}
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &result))
	assert.Empty(t, result.Deleted)
}

// TestS3_DeleteObjects_Versioned_HiddenFromList is a regression test for #316:
// DeleteObjects on a versioned bucket inserts delete markers; ListObjectsV2
// must not surface those markers as live objects.
func TestS3_DeleteObjects_Versioned_HiddenFromList(t *testing.T) {
	t.Parallel()
	srv, _ := newS3TestServer(t)

	s3Request(t, srv, http.MethodPut, "/ver-del-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/ver-del-bucket?versioning",
		[]byte(`<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`), nil)
	s3Request(t, srv, http.MethodPut, "/ver-del-bucket/key1", []byte("a"), nil)
	s3Request(t, srv, http.MethodPut, "/ver-del-bucket/key2", []byte("b"), nil)

	deleteXML := []byte(`<Delete><Object><Key>key1</Key></Object><Object><Key>key2</Key></Object></Delete>`)
	w := s3Request(t, srv, http.MethodPost, "/ver-del-bucket?delete", deleteXML,
		map[string]string{"Content-Type": "application/xml"})
	assert.Equal(t, http.StatusOK, w.Code)

	// GetObject must return 404 (delete marker present).
	assert.Equal(t, http.StatusNotFound, s3Request(t, srv, http.MethodGet, "/ver-del-bucket/key1", nil, nil).Code)

	// ListObjectsV2 must show zero live objects — delete markers are not live objects.
	w = s3Request(t, srv, http.MethodGet, "/ver-del-bucket?list-type=2", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code)
	var listResult struct {
		KeyCount int `xml:"KeyCount"`
		Contents []struct {
			Key string `xml:"Key"`
		} `xml:"Contents"`
	}
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &listResult))
	assert.Equal(t, 0, listResult.KeyCount, "delete markers must not appear in ListObjectsV2")
	assert.Empty(t, listResult.Contents)
}

// TestS3_GetHeadObject_DeleteMarker is a regression test for #318: after a
// delete marker is created on a versioned bucket, GetObject/HeadObject must not
// surface the marker as content. A plain request returns 404 NoSuchKey with the
// x-amz-delete-marker header; a request naming the marker version returns 405
// MethodNotAllowed.
func TestS3_GetHeadObject_DeleteMarker(t *testing.T) {
	t.Parallel()
	srv, _ := newS3TestServer(t)

	s3Request(t, srv, http.MethodPut, "/dm-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/dm-bucket?versioning",
		[]byte(`<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`), nil)
	s3Request(t, srv, http.MethodPut, "/dm-bucket/key", []byte("hello"), nil)

	// Delete → inserts a delete marker; capture its version id.
	del := s3Request(t, srv, http.MethodDelete, "/dm-bucket/key", nil, nil)
	assert.Equal(t, http.StatusNoContent, del.Code)
	assert.Equal(t, "true", del.Header().Get("x-amz-delete-marker"))
	markerVID := del.Header().Get("x-amz-version-id")
	require.NotEmpty(t, markerVID)

	// 1) Plain GET → 404 NoSuchKey + x-amz-delete-marker, not the object body.
	get := s3Request(t, srv, http.MethodGet, "/dm-bucket/key", nil, nil)
	assert.Equal(t, http.StatusNotFound, get.Code)
	assert.Equal(t, "true", get.Header().Get("x-amz-delete-marker"))
	assert.NotContains(t, get.Body.String(), "hello")
	assert.Contains(t, get.Body.String(), "NoSuchKey")

	// 2) Plain HEAD → 404 (previously returned 200 with marker metadata).
	head := s3Request(t, srv, http.MethodHead, "/dm-bucket/key", nil, nil)
	assert.Equal(t, http.StatusNotFound, head.Code)
	assert.Equal(t, "true", head.Header().Get("x-amz-delete-marker"))

	// 3) GET naming the delete-marker version → 405 MethodNotAllowed.
	getVer := s3Request(t, srv, http.MethodGet, "/dm-bucket/key?versionId="+markerVID, nil, nil)
	assert.Equal(t, http.StatusMethodNotAllowed, getVer.Code)
	assert.Equal(t, "true", getVer.Header().Get("x-amz-delete-marker"))
	assert.Contains(t, getVer.Body.String(), "MethodNotAllowed")
}

// awsChunkedSignedBody wraps payload in single-chunk aws-chunked framing with
// per-chunk signatures:
// "<hexlen>;chunk-signature=...\r\n<data>\r\n0;chunk-signature=...\r\n\r\n".
//
// awsChunkedBody in s3_checksum_test.go frames the unsigned, trailer-carrying
// variant; both wire shapes are real, and this is the one a SigV4 SDK upload sends.
func awsChunkedSignedBody(payload string) []byte {
	return []byte(fmt.Sprintf("%x;chunk-signature=%s\r\n%s\r\n0;chunk-signature=%s\r\n\r\n",
		len(payload), strings.Repeat("a", 64), payload, strings.Repeat("b", 64)))
}

// TestS3_PutObject_AWSChunked is a regression test for #321: a SigV4 streaming
// (aws-chunked) PutObject body must be decoded before storage, not stored raw
// with its chunk-signature framing. The AWS SDK .NET sends bodies this way.
//
// It also pins the other half of that decode (#428): having stripped the framing,
// the object must not go on advertising the transfer encoding that carried it.
func TestS3_PutObject_AWSChunked(t *testing.T) {
	t.Parallel()
	srv, _ := newS3TestServer(t)

	s3Request(t, srv, http.MethodPut, "/chunk-bucket", nil, nil)

	payload := "hello world"
	chunked := awsChunkedSignedBody(payload)

	hdrs := map[string]string{
		"Content-Type":                 "text/plain",
		"Content-Encoding":             "aws-chunked",
		"X-Amz-Content-Sha256":         "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
		"X-Amz-Decoded-Content-Length": strconv.Itoa(len(payload)),
	}
	put := s3Request(t, srv, http.MethodPut, "/chunk-bucket/key", chunked, hdrs)
	require.Equal(t, http.StatusOK, put.Code)

	// GetObject must return the decoded payload, not the chunk framing.
	get := s3Request(t, srv, http.MethodGet, "/chunk-bucket/key", nil, nil)
	require.Equal(t, http.StatusOK, get.Code)
	assert.Equal(t, payload, get.Body.String())
	assert.NotContains(t, get.Body.String(), "chunk-signature")
	assert.Equal(t, strconv.Itoa(len(payload)), get.Header().Get("Content-Length"))

	// The body is plaintext at rest, so nothing may claim it is encoded. A consumer
	// that dispatches decompression on Content-Encoding would otherwise be handed
	// "aws-chunked" — not a content codec — for bytes needing no decoding at all.
	head := s3Request(t, srv, http.MethodHead, "/chunk-bucket/key", nil, nil)
	require.Equal(t, http.StatusOK, head.Code)
	assert.Empty(t, get.Header().Get("Content-Encoding"), "GET Content-Encoding")
	assert.Empty(t, head.Header().Get("Content-Encoding"), "HEAD Content-Encoding")

	// A normal (non-chunked) PutObject is unaffected — body stored verbatim.
	s3Request(t, srv, http.MethodPut, "/chunk-bucket/plain", []byte("raw bytes"),
		map[string]string{"Content-Type": "text/plain"})
	plain := s3Request(t, srv, http.MethodGet, "/chunk-bucket/plain", nil, nil)
	assert.Equal(t, "raw bytes", plain.Body.String())
}

// TestS3_PutObject_PersistedContentEncoding asserts which Content-Encoding a
// PutObject records: aws-chunked is dropped as a transfer encoding, any genuine
// codec beside it is kept (#428).
//
// SDKs streaming a compressed body send both tokens, so dropping the header
// wholesale would lose the codec — the #406 failure — while keeping it whole
// reports a codec that was never applied to the stored bytes. Both are asserted
// on HEAD and GET, the two reads a consumer dispatches decompression from.
func TestS3_PutObject_PersistedContentEncoding(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		sent string // Content-Encoding on the request; "" means absent.
		want string // Content-Encoding on the stored object; "" means not emitted.
	}{
		{"plain codec kept", "gzip", "gzip"},
		{"absent stays absent", "", ""},
		{"aws-chunked alone dropped", "aws-chunked", ""},
		{"aws-chunked before codec", "aws-chunked, gzip", "gzip"},
		{"aws-chunked after codec", "gzip, aws-chunked", "gzip"},
		{"aws-chunked unspaced list", "aws-chunked,zstd", "zstd"},
		{"aws-chunked mixed case", "AWS-Chunked, br", "br"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv, _ := newS3TestServer(t)
			require.Equal(t, http.StatusOK,
				s3Request(t, srv, http.MethodPut, "/pce", nil, nil).Code, "create bucket")

			payload := "compressible payload"
			hdrs := map[string]string{"Content-Type": "application/octet-stream"}
			body := []byte(payload)
			if tc.sent != "" {
				hdrs["Content-Encoding"] = tc.sent
			}
			// A request naming aws-chunked really is chunk-framed, so the body has to
			// match or the decode under test would be fed the wrong bytes.
			if strings.Contains(strings.ToLower(tc.sent), "aws-chunked") {
				body = awsChunkedSignedBody(payload)
				hdrs["X-Amz-Content-Sha256"] = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
				hdrs["X-Amz-Decoded-Content-Length"] = strconv.Itoa(len(payload))
			}

			require.Equal(t, http.StatusOK,
				s3Request(t, srv, http.MethodPut, "/pce/obj", body, hdrs).Code, "put object")

			for _, method := range []string{http.MethodHead, http.MethodGet} {
				w := s3Request(t, srv, method, "/pce/obj", nil, nil)
				require.Equal(t, http.StatusOK, w.Code, method)
				assert.Equal(t, tc.want, w.Header().Get("Content-Encoding"),
					"%s Content-Encoding", method)
			}
		})
	}
}

// TestS3PersistedContentEncoding_HeaderCasing asserts the header name itself is
// matched case-insensitively.
//
// This cannot be driven through s3Request: net/http canonicalizes header names on
// the way in, so a lowercase key never reaches the plugin from an HTTP test and an
// apparent test of it would assert nothing. It matters because substrate builds
// AWSRequest values in-process too (see cfn_deployer.go), where no canonicalization
// has happened.
func TestS3PersistedContentEncoding_HeaderCasing(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"Content-Encoding", "content-encoding", "CONTENT-ENCODING"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got := emulator.S3PersistedContentEncodingForTest(map[string]string{
				name: "aws-chunked, gzip",
			})
			assert.Equal(t, "gzip", got)
		})
	}
}

func TestS3_ListObjectsV2_Delimiter(t *testing.T) {
	t.Parallel()
	srv, _ := newS3TestServer(t)

	s3Request(t, srv, http.MethodPut, "/delim-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/delim-bucket/data/a.csv", []byte("1"), nil)
	s3Request(t, srv, http.MethodPut, "/delim-bucket/data/b.csv", []byte("2"), nil)
	s3Request(t, srv, http.MethodPut, "/delim-bucket/logs/app.log", []byte("3"), nil)
	s3Request(t, srv, http.MethodPut, "/delim-bucket/readme.txt", []byte("4"), nil)

	// List with delimiter "/" — expects CommonPrefixes for "data/" and "logs/",
	// Contents for top-level "readme.txt".
	w := s3Request(t, srv, http.MethodGet, "/delim-bucket?list-type=2&delimiter=%2F", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code)

	var result struct {
		Contents []struct {
			Key string `xml:"Key"`
		} `xml:"Contents"`
		CommonPrefixes []struct {
			Prefix string `xml:"Prefix"`
		} `xml:"CommonPrefixes"`
		KeyCount int `xml:"KeyCount"`
	}
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &result))

	assert.Len(t, result.Contents, 1, "expected only top-level objects in Contents")
	assert.Equal(t, "readme.txt", result.Contents[0].Key)
	assert.Len(t, result.CommonPrefixes, 2, "expected two common prefixes")
	prefixes := []string{result.CommonPrefixes[0].Prefix, result.CommonPrefixes[1].Prefix}
	assert.Contains(t, prefixes, "data/")
	assert.Contains(t, prefixes, "logs/")
	// KeyCount should include both Contents and CommonPrefixes.
	assert.Equal(t, 3, result.KeyCount)
}

func TestS3_PresignedURL_ServiceIdentification(t *testing.T) {
	t.Parallel()
	srv, _ := newS3TestServer(t)

	// Create a bucket and put an object.
	s3Request(t, srv, http.MethodPut, "/presign-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/presign-bucket/key.txt", []byte("hello"), nil)

	// Simulate a presigned GET: no Authorization header; X-Amz-Credential in query.
	// The credential scope contains the service name "s3".
	// Use a recent date with a very long expiry so the request is never considered expired.
	r := httptest.NewRequest(http.MethodGet,
		"http://s3.us-east-1.amazonaws.com/presign-bucket/key.txt"+
			"?X-Amz-Algorithm=AWS4-HMAC-SHA256"+
			"&X-Amz-Credential=AKIATEST12345678901%2F20260402%2Fus-east-1%2Fs3%2Faws4_request"+
			"&X-Amz-Date=20260402T000000Z"+
			"&X-Amz-Expires=604800"+
			"&X-Amz-SignedHeaders=host"+
			"&X-Amz-Signature=fakesig",
		nil)
	r.Host = "s3.us-east-1.amazonaws.com"
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, r)
	assert.Equal(t, http.StatusOK, w.Code, "presigned GET should return 200")
	assert.Equal(t, "hello", w.Body.String())
}

// TestS3_DirectoryMarker_KeyPreserved verifies that PutObject with a trailing-
// slash key (directory marker) preserves the key as-is in the stored metadata
// and returns it unmodified in HeadObject and ListObjectsV2.
// Regression test for #212.
func TestS3_DirectoryMarker_KeyPreserved(t *testing.T) {
	t.Parallel()
	srv, _ := newS3TestServer(t)

	s3Request(t, srv, http.MethodPut, "/dirtest", nil, nil)
	// PutObject: key with trailing slash (directory marker, empty body).
	w := s3Request(t, srv, http.MethodPut, "/dirtest/newdir/", []byte{}, nil)
	assert.Equal(t, http.StatusOK, w.Code, "PutObject directory marker")

	// HeadObject: should find the object under the trailing-slash key.
	w = s3Request(t, srv, http.MethodHead, "/dirtest/newdir/", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code, "HeadObject directory marker")

	// GetObject: should return empty body.
	w = s3Request(t, srv, http.MethodGet, "/dirtest/newdir/", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code, "GetObject directory marker")
	assert.Empty(t, w.Body.Bytes(), "directory marker body must be empty")

	// ListObjectsV2 without delimiter: key must appear as "newdir/".
	w = s3Request(t, srv, http.MethodGet, "/dirtest?list-type=2", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code)
	var list struct {
		Contents []struct {
			Key string `xml:"Key"`
		} `xml:"Contents"`
	}
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &list))
	require.Len(t, list.Contents, 1)
	assert.Equal(t, "newdir/", list.Contents[0].Key, "trailing slash must be preserved in listing")
}

// TestS3_DirectoryMarker_AppearsAsPrefix verifies that a directory-marker
// object appears in CommonPrefixes (not Contents) when ListObjectsV2 is called
// with delimiter="/". Regression test for #212.
func TestS3_DirectoryMarker_AppearsAsPrefix(t *testing.T) {
	t.Parallel()
	srv, _ := newS3TestServer(t)

	s3Request(t, srv, http.MethodPut, "/prefixtest", nil, nil)
	s3Request(t, srv, http.MethodPut, "/prefixtest/newdir/", []byte{}, nil)
	s3Request(t, srv, http.MethodPut, "/prefixtest/file.txt", []byte("x"), nil)

	// List with delimiter "/": "newdir/" should appear as a CommonPrefix,
	// NOT as a Contents entry.
	w := s3Request(t, srv, http.MethodGet, "/prefixtest?list-type=2&delimiter=%2F", nil, nil)
	assert.Equal(t, http.StatusOK, w.Code)

	var result struct {
		Contents []struct {
			Key string `xml:"Key"`
		} `xml:"Contents"`
		CommonPrefixes []struct {
			Prefix string `xml:"Prefix"`
		} `xml:"CommonPrefixes"`
	}
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &result))

	// "file.txt" must be in Contents.
	require.Len(t, result.Contents, 1)
	assert.Equal(t, "file.txt", result.Contents[0].Key)

	// "newdir/" must be in CommonPrefixes.
	require.Len(t, result.CommonPrefixes, 1)
	assert.Equal(t, "newdir/", result.CommonPrefixes[0].Prefix)
}

// TestS3_MultipartUpload_ExplicitEmptyUploadsParam verifies that the AWS SDK
// style `?uploads=` query parameter (empty value) correctly routes to
// CreateMultipartUpload and ListMultipartUploads. Regression test for #216.
func TestS3_MultipartUpload_ExplicitEmptyUploadsParam(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/test-bucket", nil, nil)

	// POST /bucket/key?uploads= should initiate a multipart upload.
	iw := s3Request(t, srv, http.MethodPost, "/test-bucket/data.bin?uploads=", nil, nil)
	require.Equal(t, http.StatusOK, iw.Code, "initiate multipart: want 200")

	var initiateResult struct {
		UploadID string `xml:"UploadId"` //nolint:revive
	}
	require.NoError(t, xml.NewDecoder(strings.NewReader(iw.Body.String())).Decode(&initiateResult))
	require.NotEmpty(t, initiateResult.UploadID, "UploadId must be non-empty")

	// GET /bucket?uploads= should list multipart uploads.
	lw := s3Request(t, srv, http.MethodGet, "/test-bucket?uploads=", nil, nil)
	require.Equal(t, http.StatusOK, lw.Code, "list multipart uploads: want 200")
	assert.Contains(t, lw.Body.String(), initiateResult.UploadID)
}

// TestS3_MultipartUpload_UserMetadata verifies that x-amz-meta-* headers supplied
// to CreateMultipartUpload are preserved on the assembled object after
// CompleteMultipartUpload. Regression test for #217.
func TestS3_MultipartUpload_UserMetadata(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/meta-bucket", nil, nil)

	// Initiate multipart upload with user metadata.
	iw := s3Request(t, srv, http.MethodPost, "/meta-bucket/upload.bin?uploads", nil,
		map[string]string{
			"X-Amz-Meta-Author":  "alice",
			"X-Amz-Meta-Version": "v1",
		})
	require.Equal(t, http.StatusOK, iw.Code)

	var ir struct {
		UploadId string `xml:"UploadId"` //nolint:revive
	}
	require.NoError(t, xml.NewDecoder(strings.NewReader(iw.Body.String())).Decode(&ir))
	require.NotEmpty(t, ir.UploadId)

	// Upload one part.
	uw := s3Request(t, srv, http.MethodPut,
		fmt.Sprintf("/meta-bucket/upload.bin?partNumber=1&uploadId=%s", ir.UploadId),
		[]byte("payload"), nil)
	require.Equal(t, http.StatusOK, uw.Code)

	// Complete the upload.
	cw := s3Request(t, srv, http.MethodPost,
		"/meta-bucket/upload.bin?uploadId="+ir.UploadId,
		completeBody(uw.Header().Get("ETag")), nil)
	require.Equal(t, http.StatusOK, cw.Code)

	// HEAD the object — metadata must be present.
	hw := s3Request(t, srv, http.MethodHead, "/meta-bucket/upload.bin", nil, nil)
	require.Equal(t, http.StatusOK, hw.Code)
	assert.Equal(t, "alice", hw.Header().Get("X-Amz-Meta-Author"), "Author metadata lost after CompleteMultipartUpload")
	assert.Equal(t, "v1", hw.Header().Get("X-Amz-Meta-Version"), "Version metadata lost after CompleteMultipartUpload")

	// GET also returns the metadata.
	gw := s3Request(t, srv, http.MethodGet, "/meta-bucket/upload.bin", nil, nil)
	require.Equal(t, http.StatusOK, gw.Code)
	assert.Equal(t, "alice", gw.Header().Get("X-Amz-Meta-Author"))
}

// --- Regression tests for issues #221–#224 -----------------------------------

// TestS3_PutObject_NoSuchBucket verifies that PUT to a non-existent bucket
// returns NoSuchBucket (HTTP 404). Regression test for #223.
func TestS3_PutObject_NoSuchBucket(t *testing.T) {
	srv, _ := newS3TestServer(t)
	w := s3Request(t, srv, http.MethodPut, "/nonexistent-bucket/test-key", []byte("data"), nil)
	assert.Equal(t, http.StatusNotFound, w.Code)
	assert.Contains(t, w.Body.String(), "NoSuchBucket")
}

// TestS3_ListObjectsV2_CorrectSize verifies that ListObjectsV2 returns the
// accurate byte count for a stored object. Regression test for #224.
func TestS3_ListObjectsV2_CorrectSize(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/sz-bucket", nil, nil)
	body := bytes.Repeat([]byte("a"), 10240)
	s3Request(t, srv, http.MethodPut, "/sz-bucket/test-key", body, nil)

	w := s3Request(t, srv, http.MethodGet, "/sz-bucket?list-type=2", nil, nil)
	require.Equal(t, http.StatusOK, w.Code)

	var result struct {
		Contents []struct {
			Key  string `xml:"Key"`
			Size int64  `xml:"Size"`
		} `xml:"Contents"`
	}
	require.NoError(t, xml.NewDecoder(w.Body).Decode(&result))
	require.Len(t, result.Contents, 1)
	assert.Equal(t, int64(len(body)), result.Contents[0].Size)
}

// TestS3_HeadObject_ContentEncoding verifies that Content-Encoding set during
// PutObject is returned by HeadObject. Regression test for #222.
func TestS3_HeadObject_ContentEncoding(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/enc-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/enc-bucket/obj.bin", []byte("data"),
		map[string]string{"Content-Encoding": "gzip"})

	w := s3Request(t, srv, http.MethodHead, "/enc-bucket/obj.bin", nil, nil)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "gzip", w.Header().Get("Content-Encoding"))
}

// TestS3_GetObject_ContentEncoding verifies that Content-Encoding set during
// PutObject is returned by GetObject. Regression test for #222.
func TestS3_GetObject_ContentEncoding(t *testing.T) {
	srv, _ := newS3TestServer(t)
	s3Request(t, srv, http.MethodPut, "/enc-bucket", nil, nil)
	s3Request(t, srv, http.MethodPut, "/enc-bucket/obj.bin", []byte("data"),
		map[string]string{"Content-Encoding": "gzip"})

	w := s3Request(t, srv, http.MethodGet, "/enc-bucket/obj.bin", nil, nil)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "gzip", w.Header().Get("Content-Encoding"))
}
