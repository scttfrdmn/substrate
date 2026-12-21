package emulator_test

import (
	"context"
	"encoding/xml"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// TestS3Writes_CopyIntoAVersionedBucketIsAVersion copies a version onto its own key and
// requires the copy to be a version of its own, which a delete of the null version does
// not reach: "If you enable versioning on the destination bucket, Amazon S3 generates a
// unique version ID for the copied object" (API_CopyObject).
func TestS3Writes_CopyIntoAVersionedBucketIsAVersion(t *testing.T) {
	t.Parallel()
	srv, fs := newS3BodyPairServer(t, true)
	ref := s3BodyRef{bodyBucket, "k"}

	first := s3Request(t, srv, http.MethodPut, ref.path(), []byte("v1"), nil)
	require.Equal(t, http.StatusOK, first.Code)
	v1 := first.Header().Get("x-amz-version-id")
	require.NotEmpty(t, v1)

	copied := s3Request(t, srv, http.MethodPut, ref.path(), nil, map[string]string{
		"x-amz-copy-source":        ref.path(),
		"x-amz-metadata-directive": "REPLACE",
	})
	require.Equal(t, http.StatusOK, copied.Code, "%s", copied.Body.String())
	v2 := copied.Header().Get("x-amz-version-id")
	require.NotEmpty(t, v2, "the copy reports the version it created")
	assert.NotEqual(t, v1, v2, "the copy's version ID is not the source's")
	assert.Equal(t, v1, copied.Header().Get("x-amz-copy-source-version-id"))

	exists, err := afero.Exists(fs, emulator.S3VersionBodyPathForTest(bodyBucket, "k", v2))
	require.NoError(t, err)
	assert.True(t, exists, "the copy has a version body of its own")
	head := s3Request(t, srv, http.MethodHead, ref.path(), nil, nil)
	assert.Equal(t, v2, head.Header().Get("x-amz-version-id"), "the copy is the current version")
	requireS3Body(t, srv, s3VersionPath(ref.path(), v2), "v1")

	// The key has no null version, so deleting one removes nothing.
	require.Equal(t, http.StatusNoContent,
		s3Request(t, srv, http.MethodDelete, s3VersionPath(ref.path(), "null"), nil, nil).Code)
	head = s3Request(t, srv, http.MethodHead, ref.path(), nil, nil)
	require.Equal(t, http.StatusOK, head.Code, "the copy survives a delete of the null version")
	assert.Equal(t, v2, head.Header().Get("x-amz-version-id"))

	// Removing the source version leaves the copy current, and removing the copy
	// leaves the key empty and the bucket deletable.
	require.Equal(t, http.StatusNoContent,
		s3Request(t, srv, http.MethodDelete, s3VersionPath(ref.path(), v1), nil, nil).Code)
	requireS3Body(t, srv, ref.path(), "v1")
	require.Equal(t, http.StatusNoContent,
		s3Request(t, srv, http.MethodDelete, s3VersionPath(ref.path(), v2), nil, nil).Code)
	assert.Equal(t, http.StatusNotFound, s3Request(t, srv, http.MethodGet, ref.path(), nil, nil).Code)
	assert.Equal(t, http.StatusNoContent, s3Request(t, srv, http.MethodDelete, "/"+bodyBucket, nil, nil).Code)
}

// TestS3Writes_CopyIntoAnUnversionedBucketHasNoVersion copies a version into a bucket
// without versioning: the copy reports the source's version and has none of its own.
func TestS3Writes_CopyIntoAnUnversionedBucketHasNoVersion(t *testing.T) {
	t.Parallel()
	srv, _ := newS3TestServer(t)
	putBucket(t, srv, "copy-src")
	s3EnableVersioningT(t, srv, "copy-src")
	putBucket(t, srv, "copy-dst")

	put := s3Request(t, srv, http.MethodPut, "/copy-src/k", []byte("body"), nil)
	require.Equal(t, http.StatusOK, put.Code)
	copied := s3Request(t, srv, http.MethodPut, "/copy-dst/k", nil,
		map[string]string{"x-amz-copy-source": "/copy-src/k"})
	require.Equal(t, http.StatusOK, copied.Code, "%s", copied.Body.String())
	assert.Empty(t, copied.Header().Get("x-amz-version-id"))
	assert.Equal(t, put.Header().Get("x-amz-version-id"), copied.Header().Get("x-amz-copy-source-version-id"))
	requireS3Body(t, srv, "/copy-dst/k", "body")
}

// TestS3Writes_VersionIDsReplay runs a versioned PutObject, CopyObject and
// CompleteMultipartUpload twice and requires the same version IDs both times.
func TestS3Writes_VersionIDsReplay(t *testing.T) {
	t.Parallel()
	emulator.RunTwice(t, detEpoch, func(t *testing.T, ts *emulator.TestServer) {
		t.Helper()
		c := &detClient{t: t, ts: ts}
		const host = "s3.us-east-1.amazonaws.com"
		c.s3("CreateBucket", http.MethodPut, "/replay-v", nil)
		c.do("PutBucketVersioning", http.MethodPut, host, "/replay-v?versioning", "", nil,
			[]byte(`<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`))
		c.s3("PutObject", http.MethodPut, "/replay-v/k", []byte("one"))
		c.do("CopyObject", http.MethodPut, host, "/replay-v/copy", "",
			map[string]string{"x-amz-copy-source": "/replay-v/k"}, nil)
		var initiated struct {
			UploadID string `xml:"UploadId"`
		}
		require.NoError(t, xml.Unmarshal(c.s3("CreateMultipartUpload", http.MethodPost, "/replay-v/big?uploads", nil), &initiated))
		c.s3("UploadPart", http.MethodPut, "/replay-v/big?partNumber=1&uploadId="+initiated.UploadID, []byte("part"))
		c.s3("CompleteMultipartUpload", http.MethodPost, "/replay-v/big?uploadId="+initiated.UploadID,
			completeBody(`"`+detMD5Hex("part")+`"`))
		c.s3("PutObject", http.MethodPut, "/replay-v/k", []byte("two"))
	})
}

// s3WriteSnapshot returns every object record of bucket and every body under it, so a
// test can require a failed write to have changed neither.
func s3WriteSnapshot(t *testing.T, state emulator.StateManager, bodies afero.Fs, bucket string) map[string]string {
	t.Helper()
	ctx := context.Background()
	out := map[string]string{}
	for _, prefix := range []string{"object:", "object_version:", "object_versions:"} {
		keys, err := state.List(ctx, "s3", prefix+bucket+"/")
		require.NoError(t, err)
		for _, k := range keys {
			v, err := state.Get(ctx, "s3", k)
			require.NoError(t, err)
			out["state "+k] = string(v)
		}
	}
	err := afero.Walk(bodies, "/"+bucket, func(path string, info fs.FileInfo, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if info.IsDir() {
			return nil
		}
		body, err := afero.ReadFile(bodies, path)
		if err != nil {
			return err
		}
		out["body "+path] = string(body)
		return nil
	})
	require.NoError(t, err)
	return out
}

// TestS3Writes_FailedWriteLeavesTheKeyAsItWas fails each step of each object write, in a
// bucket with and without versioning and over a key with and without an object, and
// requires the 500 to leave every record and body exactly as it was: no current record
// describing bytes it was not written with, and no version that nothing lists.
func TestS3Writes_FailedWriteLeavesTheKeyAsItWas(t *testing.T) {
	t.Parallel()
	const bucket, key = "wfault", "dst"

	// Each write prepares what it needs, unarmed, and returns the request to fail.
	writes := []struct {
		name    string
		prepare func(t *testing.T, srv *emulator.Server) func() *httptest.ResponseRecorder
	}{
		{"PutObject", func(t *testing.T, srv *emulator.Server) func() *httptest.ResponseRecorder {
			return func() *httptest.ResponseRecorder {
				return s3Request(t, srv, http.MethodPut, "/"+bucket+"/"+key, []byte("new"), nil)
			}
		}},
		{"CopyObject", func(t *testing.T, srv *emulator.Server) func() *httptest.ResponseRecorder {
			require.Equal(t, http.StatusOK, s3Request(t, srv, http.MethodPut, "/"+bucket+"/src", []byte("new"), nil).Code)
			return func() *httptest.ResponseRecorder {
				return s3Request(t, srv, http.MethodPut, "/"+bucket+"/"+key, nil,
					map[string]string{"x-amz-copy-source": "/" + bucket + "/src"})
			}
		}},
		{"CompleteMultipartUpload", func(t *testing.T, srv *emulator.Server) func() *httptest.ResponseRecorder {
			iw := s3Request(t, srv, http.MethodPost, "/"+bucket+"/"+key+"?uploads", nil, nil)
			require.Equal(t, http.StatusOK, iw.Code)
			var ir struct {
				UploadID string `xml:"UploadId"`
			}
			require.NoError(t, xml.Unmarshal(iw.Body.Bytes(), &ir))
			etag := uploadPart(t, srv, bucket, key, ir.UploadID, 1, []byte("new"))
			return func() *httptest.ResponseRecorder {
				return s3Request(t, srv, http.MethodPost, "/"+bucket+"/"+key+"?uploadId="+ir.UploadID, completeBody(etag), nil)
			}
		}},
	}

	// Each step of [S3Plugin.storeObject], in the order it takes them.
	steps := []struct {
		name          string
		versionedOnly bool
		state         s3PrefixFaultState
		fs            s3FaultFs
	}{
		{name: "writing the version's body", versionedOnly: true,
			fs: s3FaultFs{only: "/" + bucket + "/.versions/", failOpenFile: true}},
		{name: "storing the version record", versionedOnly: true,
			state: s3PrefixFaultState{prefix: "object_version:" + bucket + "/" + key + "/", onPut: true}},
		{name: "reading the version list", versionedOnly: true,
			state: s3PrefixFaultState{prefix: "object_versions:" + bucket + "/" + key, onGet: true}},
		{name: "storing the version list", versionedOnly: true,
			state: s3PrefixFaultState{prefix: "object_versions:" + bucket + "/" + key, onPut: true}},
		{name: "reading the current record",
			state: s3PrefixFaultState{prefix: "object:" + bucket + "/" + key, onGet: true}},
		{name: "storing the current record",
			state: s3PrefixFaultState{prefix: "object:" + bucket + "/" + key, onPut: true}},
		{name: "writing the current body",
			fs: s3FaultFs{only: emulator.S3BodyPathForTest(bucket, key), failOpenFile: true}},
	}

	for _, write := range writes {
		for _, step := range steps {
			for _, versioned := range []bool{false, true} {
				if step.versionedOnly && !versioned {
					continue
				}
				for _, prior := range []bool{false, true} {
					name := write.name + "/" + step.name
					if versioned {
						name += "/versioned"
					}
					if prior {
						name += "/overwrite"
					}
					t.Run(name, func(t *testing.T) {
						t.Parallel()
						faultErr := errors.New("injected fault")
						state := step.state
						state.inner = emulator.NewMemoryStateManager()
						state.err = faultErr
						bodies := step.fs
						bodies.Fs = afero.NewMemMapFs()
						bodies.err = faultErr
						srv := newS3TestServerWithFaultFS(t, &state, &bodies)

						putBucket(t, srv, bucket)
						if versioned {
							s3EnableVersioningT(t, srv, bucket)
						}
						var old *httptest.ResponseRecorder
						if prior {
							old = s3Request(t, srv, http.MethodPut, "/"+bucket+"/"+key, []byte("old"), nil)
							require.Equal(t, http.StatusOK, old.Code)
						}
						send := write.prepare(t, srv)
						before := s3WriteSnapshot(t, state.inner, bodies.Fs, bucket)

						state.armed, bodies.armed = true, true
						w := send()
						state.armed, bodies.armed = false, false
						require.Equal(t, http.StatusInternalServerError, w.Code, "%s", w.Body.String())

						assert.Equal(t, before, s3WriteSnapshot(t, state.inner, bodies.Fs, bucket),
							"a failed write changes no record and no body")
						got := s3Request(t, srv, http.MethodGet, "/"+bucket+"/"+key, nil, nil)
						if !prior {
							assert.Equal(t, http.StatusNotFound, got.Code)
							return
						}
						require.Equal(t, http.StatusOK, got.Code)
						assert.Equal(t, "old", got.Body.String())
						assert.Equal(t, old.Header().Get("ETag"), got.Header().Get("ETag"))
						assert.Equal(t, old.Header().Get("x-amz-version-id"), got.Header().Get("x-amz-version-id"))
					})
				}
			}
		}
	}
}

// TestS3Writes_FailedWriteLeavesTheBucketDeletable fails a versioned PutObject's last
// step and requires the bucket to delete afterwards: a version record left behind would
// answer BucketNotEmpty to every DeleteBucket.
func TestS3Writes_FailedWriteLeavesTheBucketDeletable(t *testing.T) {
	t.Parallel()
	const bucket = "wfault-del"
	faultErr := errors.New("injected fault")
	state := s3PrefixFaultState{inner: emulator.NewMemoryStateManager(), err: faultErr}
	bodies := s3FaultFs{Fs: afero.NewMemMapFs(), err: faultErr,
		only: emulator.S3BodyPathForTest(bucket, "k"), failOpenFile: true}
	srv := newS3TestServerWithFaultFS(t, &state, &bodies)
	putBucket(t, srv, bucket)
	s3EnableVersioningT(t, srv, bucket)

	bodies.armed = true
	require.Equal(t, http.StatusInternalServerError,
		s3Request(t, srv, http.MethodPut, "/"+bucket+"/k", []byte("body"), nil).Code)
	bodies.armed = false
	assert.Equal(t, http.StatusNoContent, s3Request(t, srv, http.MethodDelete, "/"+bucket, nil, nil).Code)
}

// TestS3Writes_FailedUndoIsReported fails a versioned PutObject's last step and then the
// removal of the version record it stored, and requires a 500 rather than a write that
// reports success over a version left half-made.
func TestS3Writes_FailedUndoIsReported(t *testing.T) {
	t.Parallel()
	const bucket = "wfault-undo"
	faultErr := errors.New("injected fault")
	state := s3PrefixFaultState{inner: emulator.NewMemoryStateManager(), err: faultErr,
		prefix: "object_version:" + bucket + "/", onDelete: true}
	bodies := s3FaultFs{Fs: afero.NewMemMapFs(), err: faultErr,
		only: emulator.S3BodyPathForTest(bucket, "k"), failOpenFile: true}
	srv := newS3TestServerWithFaultFS(t, &state, &bodies)
	putBucket(t, srv, bucket)
	s3EnableVersioningT(t, srv, bucket)

	state.armed, bodies.armed = true, true
	w := s3Request(t, srv, http.MethodPut, "/"+bucket+"/k", []byte("body"), nil)
	assert.Equal(t, http.StatusInternalServerError, w.Code, "%s", w.Body.String())
}

// TestS3Writes_FailedUndoOfANewKeyIsReported fails an unversioned PutObject's body write and
// then the removal of the record it stored for a key that had none, and requires a 500.
func TestS3Writes_FailedUndoOfANewKeyIsReported(t *testing.T) {
	t.Parallel()
	const bucket = "wfault-undo-new"
	faultErr := errors.New("injected fault")
	state := s3PrefixFaultState{inner: emulator.NewMemoryStateManager(), err: faultErr,
		prefix: "object:" + bucket + "/k", onDelete: true}
	bodies := s3FaultFs{Fs: afero.NewMemMapFs(), err: faultErr,
		only: emulator.S3BodyPathForTest(bucket, "k"), failOpenFile: true}
	srv := newS3TestServerWithFaultFS(t, &state, &bodies)
	putBucket(t, srv, bucket)

	state.armed, bodies.armed = true, true
	w := s3Request(t, srv, http.MethodPut, "/"+bucket+"/k", []byte("body"), nil)
	assert.Equal(t, http.StatusInternalServerError, w.Code, "%s", w.Body.String())
}

// TestS3Writes_UnreadableVersionListFailsTheWrite requires a versioned PutObject over a version
// list that does not parse to fail, rather than replace the list with the new version alone.
func TestS3Writes_UnreadableVersionListFailsTheWrite(t *testing.T) {
	t.Parallel()
	const bucket = "wfault-list"
	state := &s3CorruptState{StateManager: emulator.NewMemoryStateManager(), prefix: "object_versions:" + bucket + "/"}
	srv := newS3TestServerWithFaultFS(t, state, afero.NewMemMapFs())
	putBucket(t, srv, bucket)
	s3EnableVersioningT(t, srv, bucket)
	require.Equal(t, http.StatusOK, s3Request(t, srv, http.MethodPut, "/"+bucket+"/k", []byte("one"), nil).Code)

	state.armed = true
	w := s3Request(t, srv, http.MethodPut, "/"+bucket+"/k", []byte("two"), nil)
	assert.Equal(t, http.StatusInternalServerError, w.Code, "%s", w.Body.String())
	state.armed = false
	requireS3Body(t, srv, "/"+bucket+"/k", "one")
}
