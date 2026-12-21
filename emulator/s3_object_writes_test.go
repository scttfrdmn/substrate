package emulator_test

import (
	"context"
	"encoding/xml"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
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
	for _, scan := range []struct{ namespace, prefix string }{
		{"s3", "object:"}, {"s3", "object_version:"}, {"s3", "object_versions:"}, {"s3", "object_acl:"},
		{"s3-ctrl", "seeded-object-superseded:"},
	} {
		keys, err := state.List(ctx, scan.namespace, scan.prefix+bucket+"/")
		require.NoError(t, err)
		for _, k := range keys {
			v, err := state.Get(ctx, scan.namespace, k)
			require.NoError(t, err)
			out["state "+scan.namespace+" "+k] = string(v)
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

	// Each step of [S3Plugin.storeObject], in the order it takes them. A seedOnly step is
	// reached only over a key a seed answers.
	steps := []struct {
		name          string
		versionedOnly bool
		seedOnly      bool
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
		{name: "reading the seed tombstones",
			state: s3PrefixFaultState{prefix: "seeded-object-superseded:" + bucket + "/", onGet: true}},
		{name: "storing the seed tombstone", seedOnly: true,
			state: s3PrefixFaultState{prefix: "seeded-object-superseded:" + bucket + "/", onPut: true}},
		{name: "reading the ACL",
			state: s3PrefixFaultState{prefix: "object_acl:" + bucket + "/" + key, onGet: true}},
		{name: "clearing the ACL",
			state: s3PrefixFaultState{prefix: "object_acl:" + bucket + "/" + key, onDelete: true}},
		{name: "writing the current body",
			fs: s3FaultFs{only: emulator.S3BodyPathForTest(bucket, key), failOpenFile: true}},
	}

	for _, write := range writes {
		for _, step := range steps {
			for _, versioned := range []bool{false, true} {
				if step.versionedOnly && !versioned {
					continue
				}
				// What the key holds before the write: nothing, an object with an ACL the
				// write clears, or a seed the write supersedes.
				for _, prior := range []string{"absent", "object", "seed"} {
					if step.seedOnly && prior != "seed" {
						continue
					}
					name := write.name + "/" + step.name + "/" + prior
					if versioned {
						name += "/versioned"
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
						switch prior {
						case "object":
							old = s3Request(t, srv, http.MethodPut, "/"+bucket+"/"+key, []byte("old"),
								map[string]string{"x-amz-acl": "bucket-owner-full-control"})
							require.Equal(t, http.StatusOK, old.Code, "%s", old.Body.String())
						case "seed":
							seedS3Object(t, srv, map[string]any{"bucket": bucket, "key": key, "body": "seeded"})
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
						switch prior {
						case "absent":
							assert.Equal(t, http.StatusNotFound, got.Code)
							return
						case "seed":
							require.Equal(t, http.StatusOK, got.Code)
							assert.Equal(t, "seeded", got.Body.String(), "the seed still answers the key")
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

// s3HookFs fails the first open for writing of the body at path with err, after running
// hook, so a test can act while a write is part-way through.
type s3HookFs struct {
	afero.Fs
	path  string
	err   error
	hook  func()
	fired atomic.Bool
}

func (f *s3HookFs) OpenFile(name string, flag int, perm os.FileMode) (afero.File, error) {
	if name == f.path && f.fired.CompareAndSwap(false, true) {
		f.hook()
		return nil, f.err
	}
	return f.Fs.OpenFile(name, flag, perm)
}

// TestS3Writes_FailedWriteDoesNotUndoAConcurrentWrite fails a versioned PutObject's last
// step while a second PutObject to the same key is in flight, and requires the second to
// be current and listed afterwards. The first write's undo restores the records it read
// before writing, so the second must not commit until that undo is done: the key's lock
// is held across the first write.
func TestS3Writes_FailedWriteDoesNotUndoAConcurrentWrite(t *testing.T) {
	t.Parallel()
	const bucket, key = "wrace", "k"
	bodies := &s3HookFs{Fs: afero.NewMemMapFs(), path: emulator.S3BodyPathForTest(bucket, key),
		err: errors.New("injected fault")}
	state := emulator.NewMemoryStateManager()
	srv, s3p := newS3TestServerWithPlugin(t, state, bodies)
	putBucket(t, srv, bucket)
	s3EnableVersioningT(t, srv, bucket)
	bodies.fired.Store(true)
	first := s3Request(t, srv, http.MethodPut, "/"+bucket+"/"+key, []byte("first"), nil)
	require.Equal(t, http.StatusOK, first.Code, "%s", first.Body.String())
	v0 := first.Header().Get("x-amz-version-id")

	var held bool
	second := make(chan *httptest.ResponseRecorder, 1)
	bodies.hook = func() {
		held = s3p.KeyLockHeldForTest(bucket, key)
		go func() {
			second <- s3Request(t, srv, http.MethodPut, "/"+bucket+"/"+key, []byte("second"), nil)
		}()
	}
	bodies.fired.Store(false)
	failed := s3Request(t, srv, http.MethodPut, "/"+bucket+"/"+key, []byte("failed"), nil)
	require.Equal(t, http.StatusInternalServerError, failed.Code, "%s", failed.Body.String())
	assert.True(t, held, "the failed write holds the key's lock while it writes and undoes")

	w := <-second
	require.Equal(t, http.StatusOK, w.Code, "%s", w.Body.String())
	v2 := w.Header().Get("x-amz-version-id")

	get := s3Request(t, srv, http.MethodGet, "/"+bucket+"/"+key, nil, nil)
	require.Equal(t, http.StatusOK, get.Code)
	assert.Equal(t, "second", get.Body.String())
	assert.Equal(t, v2, get.Header().Get("x-amz-version-id"))

	var listed struct {
		Versions []struct {
			VersionID string `xml:"VersionId"`
		} `xml:"Version"`
	}
	lw := s3Request(t, srv, http.MethodGet, "/"+bucket+"?versions", nil, nil)
	require.Equal(t, http.StatusOK, lw.Code)
	require.NoError(t, xml.Unmarshal(lw.Body.Bytes(), &listed))
	ids := make([]string, 0, len(listed.Versions))
	for _, v := range listed.Versions {
		ids = append(ids, v.VersionID)
	}
	assert.Equal(t, []string{v2, v0}, ids, "the second write is listed, newest first")
	records, err := state.List(context.Background(), "s3", "object_version:"+bucket+"/"+key+"/")
	require.NoError(t, err)
	assert.Len(t, records, 2, "no version record is left unlisted")
}

// TestS3Writes_CopyWithoutAMintHasAVersion calls CopyObject into a versioned bucket with no
// request context and with one carrying no ID mint, as an in-process caller can, and
// requires each copy to get a version ID from the plugin's counter.
func TestS3Writes_CopyWithoutAMintHasAVersion(t *testing.T) {
	t.Parallel()
	const bucket = "wcopy-nomint"
	srv, s3p := newS3TestServerWithPlugin(t, emulator.NewMemoryStateManager(), afero.NewMemMapFs())
	putBucket(t, srv, bucket)
	s3EnableVersioningT(t, srv, bucket)
	require.Equal(t, http.StatusOK, s3Request(t, srv, http.MethodPut, "/"+bucket+"/src", []byte("src"), nil).Code)

	for _, tc := range []struct {
		name, dst string
		reqCtx    *emulator.RequestContext
	}{
		{"no request context", "dst-nil", nil},
		{"no mint", "dst-nomint", &emulator.RequestContext{AccountID: "123456789012", Region: "us-east-1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := s3p.HandleRequest(tc.reqCtx, &emulator.AWSRequest{
				Service: "s3", Operation: "CopyObject", Path: "/" + bucket + "/" + tc.dst,
				Headers: map[string]string{"x-amz-copy-source": "/" + bucket + "/src"},
				Params:  map[string]string{},
			})
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode, "%s", resp.Body)
			assert.Regexp(t, `^v\d+-\d+$`, resp.Headers["x-amz-version-id"])
		})
	}
}

// TestS3Writes_FailedACLWriteKeepsTheOldObject fails storing a PutObject's ACL over an object
// readable by everyone, and requires the old body to stay current with its old ACL, rather than
// the new body answering under the grant the write meant to replace.
func TestS3Writes_FailedACLWriteKeepsTheOldObject(t *testing.T) {
	t.Parallel()
	const bucket, key = "wfault-acl", "k"
	faultErr := errors.New("injected fault")
	state := s3PrefixFaultState{inner: emulator.NewMemoryStateManager(), err: faultErr,
		prefix: "object_acl:" + bucket + "/" + key, onPut: true}
	bodies := afero.NewMemMapFs()
	srv := newS3TestServerWithFaultFS(t, &state, bodies)
	require.Equal(t, http.StatusOK, s3Request(t, srv, http.MethodPut, "/"+bucket, nil,
		map[string]string{"x-amz-object-ownership": "ObjectWriter"}).Code)
	old := s3Request(t, srv, http.MethodPut, "/"+bucket+"/"+key, []byte("old"), map[string]string{"x-amz-acl": "public-read"})
	require.Equal(t, http.StatusOK, old.Code, "%s", old.Body.String())
	before := s3WriteSnapshot(t, state.inner, bodies, bucket)

	state.armed = true
	w := s3Request(t, srv, http.MethodPut, "/"+bucket+"/"+key, []byte("new"), map[string]string{"x-amz-acl": "authenticated-read"})
	state.armed = false
	require.Equal(t, http.StatusInternalServerError, w.Code, "%s", w.Body.String())
	assert.Equal(t, before, s3WriteSnapshot(t, state.inner, bodies, bucket))

	got := s3Request(t, srv, http.MethodGet, "/"+bucket+"/"+key, nil, nil)
	require.Equal(t, http.StatusOK, got.Code)
	assert.Equal(t, "old", got.Body.String())
	acl := s3Request(t, srv, http.MethodGet, "/"+bucket+"/"+key+"?acl", nil, nil)
	require.Equal(t, http.StatusOK, acl.Code)
	assert.Contains(t, acl.Body.String(), "http://acs.amazonaws.com/groups/global/AllUsers")
	assert.NotContains(t, acl.Body.String(), "http://acs.amazonaws.com/groups/global/AuthenticatedUsers")
}

// s3PutProbeState runs onPut before each Put, so a test can observe what holds while a
// handler writes a record.
type s3PutProbeState struct {
	emulator.StateManager
	onPut func(namespace, key string)
}

func (s *s3PutProbeState) Put(ctx context.Context, namespace, key string, value []byte) error {
	if s.onPut != nil {
		s.onPut(namespace, key)
	}
	return s.StateManager.Put(ctx, namespace, key, value)
}

// TestS3Writes_FailedWriteDoesNotUndoAConcurrentACL fails a PutObject's last step while a
// PutObjectAcl on the same key is in flight, and requires the ACL the PutObjectAcl answered
// 200 for to be the one stored afterwards: the failed write's undo restores the ACL it read
// before writing, so the PutObjectAcl must not run until that undo is done.
func TestS3Writes_FailedWriteDoesNotUndoAConcurrentACL(t *testing.T) {
	t.Parallel()
	const bucket, key = "wrace-acl", "k"
	bodies := &s3HookFs{Fs: afero.NewMemMapFs(), path: emulator.S3BodyPathForTest(bucket, key),
		err: errors.New("injected fault")}
	srv, _ := newS3TestServerWithPlugin(t, emulator.NewMemoryStateManager(), bodies)
	require.Equal(t, http.StatusOK, s3Request(t, srv, http.MethodPut, "/"+bucket, nil,
		map[string]string{"x-amz-object-ownership": "ObjectWriter"}).Code)
	bodies.fired.Store(true)
	first := s3Request(t, srv, http.MethodPut, "/"+bucket+"/"+key, []byte("first"),
		map[string]string{"x-amz-acl": "public-read"})
	require.Equal(t, http.StatusOK, first.Code, "%s", first.Body.String())

	acl := make(chan *httptest.ResponseRecorder, 1)
	bodies.hook = func() {
		go func() {
			acl <- s3Request(t, srv, http.MethodPut, "/"+bucket+"/"+key+"?acl", nil,
				map[string]string{"x-amz-acl": "authenticated-read"})
		}()
	}
	bodies.fired.Store(false)
	failed := s3Request(t, srv, http.MethodPut, "/"+bucket+"/"+key, []byte("failed"), nil)
	require.Equal(t, http.StatusInternalServerError, failed.Code, "%s", failed.Body.String())
	w := <-acl
	require.Equal(t, http.StatusOK, w.Code, "%s", w.Body.String())

	got := s3Request(t, srv, http.MethodGet, "/"+bucket+"/"+key, nil, nil)
	require.Equal(t, http.StatusOK, got.Code)
	assert.Equal(t, "first", got.Body.String())
	stored := s3Request(t, srv, http.MethodGet, "/"+bucket+"/"+key+"?acl", nil, nil)
	require.Equal(t, http.StatusOK, stored.Code)
	assert.Contains(t, stored.Body.String(), "http://acs.amazonaws.com/groups/global/AuthenticatedUsers",
		"the acknowledged PutObjectAcl is the ACL stored")
	assert.NotContains(t, stored.Body.String(), "http://acs.amazonaws.com/groups/global/AllUsers")
}

// TestS3Writes_ObjectRecordWritesHoldTheKeyLock requires every handler that writes a key's
// object or ACL record to hold the key's lock while it writes, so none can land between a
// failed write's reads and its undo.
func TestS3Writes_ObjectRecordWritesHoldTheKeyLock(t *testing.T) {
	t.Parallel()
	const bucket, key = "wlock", "k"
	state := &s3PutProbeState{StateManager: emulator.NewMemoryStateManager()}
	srv, s3p := newS3TestServerWithPlugin(t, state, afero.NewMemMapFs())
	require.Equal(t, http.StatusOK, s3Request(t, srv, http.MethodPut, "/"+bucket, nil,
		map[string]string{"x-amz-object-ownership": "ObjectWriter"}).Code)

	var held []bool
	state.onPut = func(namespace, stateKey string) {
		if namespace == "s3" && (stateKey == "object:"+bucket+"/"+key || stateKey == "object_acl:"+bucket+"/"+key) {
			held = append(held, s3p.KeyLockHeldForTest(bucket, key))
		}
	}
	for _, tc := range []struct {
		name, method, path string
		body               []byte
		headers            map[string]string
		want               int
	}{
		{"PutObject", http.MethodPut, "", []byte("body"), map[string]string{"x-amz-acl": "public-read"}, http.StatusOK},
		{"PutObjectAcl", http.MethodPut, "?acl", nil, map[string]string{"x-amz-acl": "authenticated-read"}, http.StatusOK},
		{"PutObjectTagging", http.MethodPut, "?tagging",
			[]byte(`<Tagging><TagSet><Tag><Key>a</Key><Value>b</Value></Tag></TagSet></Tagging>`), nil, http.StatusOK},
		{"DeleteObjectTagging", http.MethodDelete, "?tagging", nil, nil, http.StatusNoContent},
	} {
		held = nil
		w := s3Request(t, srv, tc.method, "/"+bucket+"/"+key+tc.path, tc.body, tc.headers)
		require.Equal(t, tc.want, w.Code, "%s: %s", tc.name, w.Body.String())
		require.NotEmpty(t, held, "%s writes the key's records", tc.name)
		for _, h := range held {
			assert.True(t, h, "%s holds the key's lock while it writes", tc.name)
		}
	}
}
