package emulator_test

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// Tests for #1755: S3 keeps keys apart that a filesystem path would clean together,
// so each key's body must be stored under a name derived from the exact key.

// s3BodyRef names one object: a bucket and an exact key.
type s3BodyRef struct {
	bucket string
	key    string
}

// path is the request path that addresses the object.
func (r s3BodyRef) path() string { return "/" + r.bucket + "/" + r.key }

// The two buckets every pair test creates. bodyBucketOther is the one a key with ".."
// segments in bodyBucket would reach if the key were spliced into a path.
const (
	bodyBucket      = "pair-b"
	bodyBucketOther = "pair-c"
)

// s3BodyKeyPairs are the pairs of distinct S3 keys whose spliced paths clean to the
// same body path, from the table in #1755, plus a directory marker and its sibling.
var s3BodyKeyPairs = []struct {
	name string
	a, b s3BodyRef
}{
	{"leading slash", s3BodyRef{bodyBucket, "/q/a"}, s3BodyRef{bodyBucket, "q/a"}},
	{"empty segment", s3BodyRef{bodyBucket, "x//y/k"}, s3BodyRef{bodyBucket, "x/y/k"}},
	{"dot segment", s3BodyRef{bodyBucket, "x/./y/k"}, s3BodyRef{bodyBucket, "x/y/k"}},
	{"dot-dot segment", s3BodyRef{bodyBucket, "x/../k"}, s3BodyRef{bodyBucket, "k"}},
	{"dot-dot into another bucket", s3BodyRef{bodyBucket, "../" + bodyBucketOther + "/k"}, s3BodyRef{bodyBucketOther, "k"}},
	{"marker and sibling", s3BodyRef{bodyBucket, "dir/"}, s3BodyRef{bodyBucket, "dir"}},
}

// newS3BodyPairServer starts a server holding both pair buckets, with versioning
// enabled on both when versioned is set.
func newS3BodyPairServer(t *testing.T, versioned bool) (*emulator.Server, afero.Fs) {
	t.Helper()
	srv, fs := newS3TestServer(t)
	for _, bucket := range []string{bodyBucket, bodyBucketOther} {
		putBucket(t, srv, bucket)
		if versioned {
			s3EnableVersioningT(t, srv, bucket)
		}
	}
	return srv, fs
}

// requireS3Body requires a GET of path to answer 200 with want.
func requireS3Body(t *testing.T, srv *emulator.Server, path, want string) {
	t.Helper()
	w := s3Request(t, srv, http.MethodGet, path, nil, nil)
	require.Equal(t, http.StatusOK, w.Code, "GET %s: %s", path, w.Body.String())
	require.Equal(t, want, w.Body.String(), "GET %s", path)
}

// s3VersionPath is path naming version versionID.
func s3VersionPath(path, versionID string) string {
	return path + "?versionId=" + url.QueryEscape(versionID)
}

// TestS3Bodies_DistinctKeysKeepDistinctBodies stores two bodies at each pair, reads
// both back, and deletes one while the other survives, in an unversioned and a
// versioned bucket.
func TestS3Bodies_DistinctKeysKeepDistinctBodies(t *testing.T) {
	t.Parallel()
	for _, versioned := range []bool{false, true} {
		for _, pair := range s3BodyKeyPairs {
			t.Run(fmt.Sprintf("%s/versioned=%t", pair.name, versioned), func(t *testing.T) {
				t.Parallel()
				srv, fs := newS3BodyPairServer(t, versioned)

				wa := s3Request(t, srv, http.MethodPut, pair.a.path(), []byte("body of a"), nil)
				require.Equal(t, http.StatusOK, wa.Code, "PUT a: %s", wa.Body.String())
				wb := s3Request(t, srv, http.MethodPut, pair.b.path(), []byte("body of b"), nil)
				require.Equal(t, http.StatusOK, wb.Code, "PUT b: %s", wb.Body.String())

				// The helper names the file the PUT wrote, so the path assertions in
				// the other tests are about a real file.
				exists, err := afero.Exists(fs, emulator.S3BodyPathForTest(pair.a.bucket, pair.a.key))
				require.NoError(t, err)
				require.True(t, exists, "a's body is at the path the helper names")

				requireS3Body(t, srv, pair.a.path(), "body of a")
				requireS3Body(t, srv, pair.b.path(), "body of b")

				va, vb := wa.Header().Get("x-amz-version-id"), wb.Header().Get("x-amz-version-id")
				if versioned {
					require.NotEmpty(t, va)
					require.NotEmpty(t, vb)
					requireS3Body(t, srv, s3VersionPath(pair.a.path(), va), "body of a")
					requireS3Body(t, srv, s3VersionPath(pair.b.path(), vb), "body of b")
				}

				require.Equal(t, http.StatusNoContent,
					s3Request(t, srv, http.MethodDelete, pair.b.path(), nil, nil).Code)
				assert.Equal(t, http.StatusNotFound,
					s3Request(t, srv, http.MethodGet, pair.b.path(), nil, nil).Code)
				requireS3Body(t, srv, pair.a.path(), "body of a")

				if versioned {
					// Permanently removing b's only version removes b's body and the
					// key; a's version and current body are untouched.
					require.Equal(t, http.StatusNoContent,
						s3Request(t, srv, http.MethodDelete, s3VersionPath(pair.b.path(), vb), nil, nil).Code)
					requireS3Body(t, srv, s3VersionPath(pair.a.path(), va), "body of a")
					requireS3Body(t, srv, pair.a.path(), "body of a")
				}
			})
		}
	}
}

// TestS3Bodies_CopyObjectKeepsKeysApart copies onto each key of a pair and from each
// key of a pair: the destination's body is written under its exact key and the
// source's is read from its exact key.
func TestS3Bodies_CopyObjectKeepsKeysApart(t *testing.T) {
	t.Parallel()
	for _, pair := range s3BodyKeyPairs {
		t.Run(pair.name, func(t *testing.T) {
			t.Parallel()
			srv, _ := newS3BodyPairServer(t, false)

			require.Equal(t, http.StatusOK,
				s3Request(t, srv, http.MethodPut, pair.a.path(), []byte("body of a"), nil).Code)
			require.Equal(t, http.StatusOK,
				s3Request(t, srv, http.MethodPut, "/"+bodyBucketOther+"/src", []byte("copied"), nil).Code)

			w := s3Request(t, srv, http.MethodPut, pair.b.path(), nil,
				map[string]string{"x-amz-copy-source": "/" + bodyBucketOther + "/src"})
			require.Equal(t, http.StatusOK, w.Code, "copy onto b: %s", w.Body.String())
			requireS3Body(t, srv, pair.b.path(), "copied")
			requireS3Body(t, srv, pair.a.path(), "body of a")

			w = s3Request(t, srv, http.MethodPut, "/"+bodyBucketOther+"/from-a", nil,
				map[string]string{"x-amz-copy-source": pair.a.path()})
			require.Equal(t, http.StatusOK, w.Code, "copy from a: %s", w.Body.String())
			requireS3Body(t, srv, "/"+bodyBucketOther+"/from-a", "body of a")
		})
	}
}

// TestS3Bodies_CopyObjectReadsTheNamedVersion copies a named version of one key of
// each pair, after the other key has been written: the version's own body is read.
func TestS3Bodies_CopyObjectReadsTheNamedVersion(t *testing.T) {
	t.Parallel()
	for _, pair := range s3BodyKeyPairs {
		t.Run(pair.name, func(t *testing.T) {
			t.Parallel()
			srv, _ := newS3BodyPairServer(t, true)

			wa := s3Request(t, srv, http.MethodPut, pair.a.path(), []byte("body of a"), nil)
			require.Equal(t, http.StatusOK, wa.Code)
			require.Equal(t, http.StatusOK,
				s3Request(t, srv, http.MethodPut, pair.b.path(), []byte("body of b"), nil).Code)

			w := s3Request(t, srv, http.MethodPut, "/"+bodyBucketOther+"/from-a", nil,
				map[string]string{"x-amz-copy-source": pair.a.path() + "?versionId=" + wa.Header().Get("x-amz-version-id")})
			require.Equal(t, http.StatusOK, w.Code, "copy a's version: %s", w.Body.String())
			requireS3Body(t, srv, "/"+bodyBucketOther+"/from-a", "body of a")
		})
	}
}

// completeS3Upload runs a one-part multipart upload of body to ref and returns the
// Complete response.
func completeS3Upload(t *testing.T, srv *emulator.Server, ref s3BodyRef, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	iw := s3Request(t, srv, http.MethodPost, ref.path()+"?uploads", nil, nil)
	require.Equal(t, http.StatusOK, iw.Code, "CreateMultipartUpload: %s", iw.Body.String())
	var ir struct {
		UploadID string `xml:"UploadId"`
	}
	require.NoError(t, xml.Unmarshal(iw.Body.Bytes(), &ir))

	pw := s3Request(t, srv, http.MethodPut,
		fmt.Sprintf("%s?partNumber=1&uploadId=%s", ref.path(), ir.UploadID), body, nil)
	require.Equal(t, http.StatusOK, pw.Code, "UploadPart: %s", pw.Body.String())

	cw := s3Request(t, srv, http.MethodPost, ref.path()+"?uploadId="+ir.UploadID,
		completeBody(pw.Header().Get("ETag")), nil)
	require.Equal(t, http.StatusOK, cw.Code, "CompleteMultipartUpload: %s", cw.Body.String())
	return cw
}

// TestS3Bodies_MultipartKeepsKeysApart assembles an upload onto each key of a pair.
func TestS3Bodies_MultipartKeepsKeysApart(t *testing.T) {
	t.Parallel()
	for _, versioned := range []bool{false, true} {
		for _, pair := range s3BodyKeyPairs {
			t.Run(fmt.Sprintf("%s/versioned=%t", pair.name, versioned), func(t *testing.T) {
				t.Parallel()
				srv, _ := newS3BodyPairServer(t, versioned)

				require.Equal(t, http.StatusOK,
					s3Request(t, srv, http.MethodPut, pair.a.path(), []byte("body of a"), nil).Code)
				completeS3Upload(t, srv, pair.b, []byte("assembled b"))

				requireS3Body(t, srv, pair.a.path(), "body of a")
				requireS3Body(t, srv, pair.b.path(), "assembled b")

				require.Equal(t, http.StatusNoContent,
					s3Request(t, srv, http.MethodDelete, pair.b.path(), nil, nil).Code)
				requireS3Body(t, srv, pair.a.path(), "body of a")
			})
		}
	}
}

// TestS3Bodies_SelectReadsTheExactKey runs SelectObjectContent against one key of
// each pair after the other has been written.
func TestS3Bodies_SelectReadsTheExactKey(t *testing.T) {
	t.Parallel()
	for _, pair := range s3BodyKeyPairs {
		t.Run(pair.name, func(t *testing.T) {
			t.Parallel()
			srv, _ := newS3BodyPairServer(t, false)

			require.Equal(t, http.StatusOK,
				s3Request(t, srv, http.MethodPut, pair.a.path(), []byte("name\nalice\n"), nil).Code)
			require.Equal(t, http.StatusOK,
				s3Request(t, srv, http.MethodPut, pair.b.path(), []byte("name\nbob\n"), nil).Code)

			w := s3Request(t, srv, http.MethodPost, pair.a.path()+"?select&select-type=2",
				s3SelectXMLRequest("SELECT * FROM S3Object", "CSV"),
				map[string]string{"Content-Type": "application/xml"})
			require.Equal(t, http.StatusOK, w.Code, "%s", w.Body.String())
			frames := decodeEventFrames(t, w.Body.Bytes())
			require.NotEmpty(t, frames)
			assert.Equal(t, "Records", frames[0].headers[":event-type"])
			assert.Contains(t, string(frames[0].payload), "alice")
			assert.NotContains(t, string(frames[0].payload), "bob")
		})
	}
}

// TestS3Bodies_VersionIDNeverReachesAnotherObject pins the DeleteObject and
// GetObject behavior for a version ID the key does not have: nothing is removed,
// whatever the ID spells, and nothing of another key is returned.
func TestS3Bodies_VersionIDNeverReachesAnotherObject(t *testing.T) {
	t.Parallel()

	t.Run("a dot-dot version ID removes no other bucket's body", func(t *testing.T) {
		t.Parallel()
		srv, _ := newS3BodyPairServer(t, false)
		s3EnableVersioningT(t, srv, bodyBucket)
		require.Equal(t, http.StatusOK,
			s3Request(t, srv, http.MethodPut, "/"+bodyBucketOther+"/k", []byte("victim"), nil).Code)

		w := s3Request(t, srv, http.MethodDelete,
			s3VersionPath("/"+bodyBucket+"/k", "../../../"+bodyBucketOther+"/k"), nil, nil)
		assert.Equal(t, http.StatusNoContent, w.Code, "a missing version is a 204: %s", w.Body.String())
		requireS3Body(t, srv, "/"+bodyBucketOther+"/k", "victim")
	})

	t.Run("a version ID with a slash names no other key's version", func(t *testing.T) {
		t.Parallel()
		srv, _ := newS3BodyPairServer(t, true)
		require.Equal(t, http.StatusOK,
			s3Request(t, srv, http.MethodPut, "/"+bodyBucket+"/a", []byte("body of a"), nil).Code)
		wx := s3Request(t, srv, http.MethodPut, "/"+bodyBucket+"/a/x", []byte("body of a/x"), nil)
		require.Equal(t, http.StatusOK, wx.Code)
		// Key "a" at version "x/<v>" spells the state key of version <v> of "a/x".
		spliced := "x/" + wx.Header().Get("x-amz-version-id")

		for _, method := range []string{http.MethodGet, http.MethodHead} {
			assert.Equal(t, http.StatusNotFound,
				s3Request(t, srv, method, s3VersionPath("/"+bodyBucket+"/a", spliced), nil, nil).Code,
				"%s of a must not answer with a version of a/x", method)
		}
		cw := s3Request(t, srv, http.MethodPut, "/"+bodyBucketOther+"/copy", nil,
			map[string]string{"x-amz-copy-source": "/" + bodyBucket + "/a?versionId=" + url.QueryEscape(spliced)})
		assert.Equal(t, http.StatusNotFound, cw.Code, "a copy of a must not read a version of a/x")

		require.Equal(t, http.StatusNoContent,
			s3Request(t, srv, http.MethodDelete, s3VersionPath("/"+bodyBucket+"/a", spliced), nil, nil).Code)
		requireS3Body(t, srv, s3VersionPath("/"+bodyBucket+"/a/x", wx.Header().Get("x-amz-version-id")), "body of a/x")
		requireS3Body(t, srv, "/"+bodyBucket+"/a/x", "body of a/x")
		requireS3Body(t, srv, "/"+bodyBucket+"/a", "body of a")
	})

	t.Run("a missing version ID leaves an unversioned object", func(t *testing.T) {
		t.Parallel()
		srv, _ := newS3BodyPairServer(t, false)
		require.Equal(t, http.StatusOK,
			s3Request(t, srv, http.MethodPut, "/"+bodyBucket+"/k", []byte("kept"), nil).Code)

		w := s3Request(t, srv, http.MethodDelete, s3VersionPath("/"+bodyBucket+"/k", "v1-1"), nil, nil)
		assert.Equal(t, http.StatusNoContent, w.Code)
		assert.Equal(t, "v1-1", w.Header().Get("x-amz-version-id"))
		requireS3Body(t, srv, "/"+bodyBucket+"/k", "kept")
	})

	t.Run("a missing version ID leaves every version", func(t *testing.T) {
		t.Parallel()
		srv, _ := newS3BodyPairServer(t, true)
		w1 := s3Request(t, srv, http.MethodPut, "/"+bodyBucket+"/k", []byte("first"), nil)
		require.Equal(t, http.StatusOK, w1.Code)
		require.Equal(t, http.StatusOK,
			s3Request(t, srv, http.MethodPut, "/"+bodyBucket+"/k", []byte("second"), nil).Code)

		require.Equal(t, http.StatusNoContent,
			s3Request(t, srv, http.MethodDelete, s3VersionPath("/"+bodyBucket+"/k", "nope"), nil, nil).Code)
		requireS3Body(t, srv, "/"+bodyBucket+"/k", "second")
		requireS3Body(t, srv, s3VersionPath("/"+bodyBucket+"/k", w1.Header().Get("x-amz-version-id")), "first")
	})
}

// TestS3Bodies_DeleteNullVersion pins versionId=null, which a client deleting every
// version ListObjectVersions reports sends for an object written while the bucket was
// unversioned: it removes that object, and names nothing on a key whose current
// object has a version ID.
func TestS3Bodies_DeleteNullVersion(t *testing.T) {
	t.Parallel()

	t.Run("an unversioned object is the null version", func(t *testing.T) {
		t.Parallel()
		srv, fs := newS3BodyPairServer(t, false)
		require.Equal(t, http.StatusOK,
			s3Request(t, srv, http.MethodPut, "/"+bodyBucket+"/k", []byte("gone"), nil).Code)

		require.Equal(t, http.StatusNoContent,
			s3Request(t, srv, http.MethodDelete, s3VersionPath("/"+bodyBucket+"/k", "null"), nil, nil).Code)
		assert.Equal(t, http.StatusNotFound,
			s3Request(t, srv, http.MethodGet, "/"+bodyBucket+"/k", nil, nil).Code)
		exists, err := afero.Exists(fs, emulator.S3BodyPathForTest(bodyBucket, "k"))
		require.NoError(t, err)
		assert.False(t, exists, "the null version's body goes with it")
	})

	t.Run("a versioned object is not the null version", func(t *testing.T) {
		t.Parallel()
		srv, _ := newS3BodyPairServer(t, true)
		require.Equal(t, http.StatusOK,
			s3Request(t, srv, http.MethodPut, "/"+bodyBucket+"/k", []byte("kept"), nil).Code)

		require.Equal(t, http.StatusNoContent,
			s3Request(t, srv, http.MethodDelete, s3VersionPath("/"+bodyBucket+"/k", "null"), nil, nil).Code)
		requireS3Body(t, srv, "/"+bodyBucket+"/k", "kept")
	})

	t.Run("an object written while suspended is the null version over older ones", func(t *testing.T) {
		t.Parallel()
		srv, _ := newS3BodyPairServer(t, true)
		require.Equal(t, http.StatusOK,
			s3Request(t, srv, http.MethodPut, "/"+bodyBucket+"/k", []byte("versioned"), nil).Code)
		require.Equal(t, http.StatusOK, s3Request(t, srv, http.MethodPut, "/"+bodyBucket+"?versioning",
			[]byte(`<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>`), nil).Code)
		require.Equal(t, http.StatusOK,
			s3Request(t, srv, http.MethodPut, "/"+bodyBucket+"/k", []byte("null version"), nil).Code)
		requireS3Body(t, srv, "/"+bodyBucket+"/k", "null version")

		require.Equal(t, http.StatusNoContent,
			s3Request(t, srv, http.MethodDelete, s3VersionPath("/"+bodyBucket+"/k", "null"), nil, nil).Code)
		requireS3Body(t, srv, "/"+bodyBucket+"/k", "versioned")
	})

	t.Run("a key with no object has no null version", func(t *testing.T) {
		t.Parallel()
		srv, _ := newS3BodyPairServer(t, false)
		assert.Equal(t, http.StatusNoContent,
			s3Request(t, srv, http.MethodDelete, s3VersionPath("/"+bodyBucket+"/absent", "null"), nil, nil).Code)
	})
}

// TestS3Bodies_DeleteMarkerVersionReportsIt asserts a permanent delete of a delete
// marker's version says so: "If the object deleted is a delete marker, Amazon S3 sets
// the response header x-amz-delete-marker to true" (API_DeleteObject).
func TestS3Bodies_DeleteMarkerVersionReportsIt(t *testing.T) {
	t.Parallel()
	srv, _ := newS3BodyPairServer(t, true)
	wv := s3Request(t, srv, http.MethodPut, "/"+bodyBucket+"/k", []byte("restored"), nil)
	require.Equal(t, http.StatusOK, wv.Code)
	wm := s3Request(t, srv, http.MethodDelete, "/"+bodyBucket+"/k", nil, nil)
	require.Equal(t, http.StatusNoContent, wm.Code)
	marker := wm.Header().Get("x-amz-version-id")
	require.NotEmpty(t, marker)

	w := s3Request(t, srv, http.MethodDelete, s3VersionPath("/"+bodyBucket+"/k", marker), nil, nil)
	require.Equal(t, http.StatusNoContent, w.Code)
	assert.Equal(t, "true", w.Header().Get("x-amz-delete-marker"))
	assert.Equal(t, marker, w.Header().Get("x-amz-version-id"))
	requireS3Body(t, srv, "/"+bodyBucket+"/k", "restored")

	w = s3Request(t, srv, http.MethodDelete, s3VersionPath("/"+bodyBucket+"/k", wv.Header().Get("x-amz-version-id")), nil, nil)
	require.Equal(t, http.StatusNoContent, w.Code)
	assert.Empty(t, w.Header().Get("x-amz-delete-marker"), "an object version is not a delete marker")
}

// TestS3Bodies_MultipartInAVersionedBucketIsAVersion asserts CompleteMultipartUpload
// in a versioning-enabled bucket creates a version, as PutObject does: it returns the
// version ID, the version reads back by it, and removing an older version leaves the
// assembled object current.
func TestS3Bodies_MultipartInAVersionedBucketIsAVersion(t *testing.T) {
	t.Parallel()
	srv, fs := newS3BodyPairServer(t, true)
	ref := s3BodyRef{bodyBucket, "big"}

	older := s3Request(t, srv, http.MethodPut, ref.path(), []byte("older"), nil)
	require.Equal(t, http.StatusOK, older.Code)
	resp := completeS3Upload(t, srv, ref, []byte("assembled"))
	versionID := resp.Header().Get("x-amz-version-id")
	require.NotEmpty(t, versionID, "Complete returns the new version's ID")
	require.NotEqual(t, older.Header().Get("x-amz-version-id"), versionID)

	requireS3Body(t, srv, ref.path(), "assembled")
	requireS3Body(t, srv, s3VersionPath(ref.path(), versionID), "assembled")
	exists, err := afero.Exists(fs, emulator.S3VersionBodyPathForTest(bodyBucket, "big", versionID))
	require.NoError(t, err)
	assert.True(t, exists, "the assembled version has a body of its own")

	head := s3Request(t, srv, http.MethodHead, ref.path(), nil, nil)
	assert.Equal(t, versionID, head.Header().Get("x-amz-version-id"))

	require.Equal(t, http.StatusNoContent,
		s3Request(t, srv, http.MethodDelete, s3VersionPath(ref.path(), older.Header().Get("x-amz-version-id")), nil, nil).Code)
	requireS3Body(t, srv, ref.path(), "assembled")

	// Removing the assembled version leaves the key empty, since it was the last.
	require.Equal(t, http.StatusNoContent,
		s3Request(t, srv, http.MethodDelete, s3VersionPath(ref.path(), versionID), nil, nil).Code)
	assert.Equal(t, http.StatusNotFound, s3Request(t, srv, http.MethodGet, ref.path(), nil, nil).Code)
}

// TestS3Bodies_MultipartInAnUnversionedBucketHasNoVersion asserts the other side:
// without versioning, Complete reports no version ID.
func TestS3Bodies_MultipartInAnUnversionedBucketHasNoVersion(t *testing.T) {
	t.Parallel()
	srv, _ := newS3BodyPairServer(t, false)
	resp := completeS3Upload(t, srv, s3BodyRef{bodyBucket, "big"}, []byte("assembled"))
	assert.Empty(t, resp.Header().Get("x-amz-version-id"))
	requireS3Body(t, srv, "/"+bodyBucket+"/big", "assembled")
}

// TestS3Bodies_VersionFaultsPropagate walks each store and filesystem operation the
// version paths perform and requires a 500 rather than a success that left the
// version half written or half removed.
func TestS3Bodies_VersionFaultsPropagate(t *testing.T) {
	t.Parallel()
	const bucket = "vfault"
	versionsDir := "/" + bucket + "/.versions/"

	// putVersion writes one version of "k" and returns its ID.
	putVersion := func(t *testing.T, srv *emulator.Server) string {
		t.Helper()
		w := s3Request(t, srv, http.MethodPut, "/"+bucket+"/k", []byte("body"), nil)
		require.Equal(t, http.StatusOK, w.Code, "%s", w.Body.String())
		return w.Header().Get("x-amz-version-id")
	}
	// initiateUpload starts a one-part upload of "big" and returns the Complete
	// request path and body.
	initiateUpload := func(t *testing.T, srv *emulator.Server) (string, []byte) {
		t.Helper()
		iw := s3Request(t, srv, http.MethodPost, "/"+bucket+"/big?uploads", nil, nil)
		require.Equal(t, http.StatusOK, iw.Code)
		var ir struct {
			UploadID string `xml:"UploadId"`
		}
		require.NoError(t, xml.Unmarshal(iw.Body.Bytes(), &ir))
		etag := uploadPart(t, srv, bucket, "big", ir.UploadID, 1, []byte("part"))
		return "/" + bucket + "/big?uploadId=" + ir.UploadID, completeBody(etag)
	}

	tests := []struct {
		name      string
		versioned bool
		state     s3PrefixFaultState
		fs        s3FaultFs
		// do sets up what the request needs, then arms the faults through arm
		// and issues the request under test.
		do func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder
	}{
		{
			name: "PutObject: writing the body fails",
			fs:   s3FaultFs{failOpenFile: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				arm()
				return s3Request(t, srv, http.MethodPut, "/"+bucket+"/k", []byte("body"), nil)
			},
		},
		{
			name: "CopyObject: writing the destination's body fails",
			fs:   s3FaultFs{failOpenFile: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				putVersion(t, srv)
				arm()
				return s3Request(t, srv, http.MethodPut, "/"+bucket+"/copy", nil,
					map[string]string{"x-amz-copy-source": "/" + bucket + "/k"})
			},
		},
		{
			name: "CompleteMultipartUpload: writing the body fails",
			fs:   s3FaultFs{failOpenFile: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				path, body := initiateUpload(t, srv)
				arm()
				return s3Request(t, srv, http.MethodPost, path, body, nil)
			},
		},
		{
			name: "GetObject: reading the body fails",
			fs:   s3FaultFs{failOpen: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				putVersion(t, srv)
				arm()
				return s3Request(t, srv, http.MethodGet, "/"+bucket+"/k", nil, nil)
			},
		},
		{
			name: "GetObject version: reading both bodies fails", versioned: true,
			fs: s3FaultFs{failOpen: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				vid := putVersion(t, srv)
				arm()
				return s3Request(t, srv, http.MethodGet, s3VersionPath("/"+bucket+"/k", vid), nil, nil)
			},
		},
		{
			name: "PutObject: writing the version's body fails", versioned: true,
			fs: s3FaultFs{only: versionsDir, failOpenFile: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				arm()
				return s3Request(t, srv, http.MethodPut, "/"+bucket+"/k", []byte("body"), nil)
			},
		},
		{
			name: "PutObject: storing the version record fails", versioned: true,
			state: s3PrefixFaultState{prefix: "object_version:", onPut: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				arm()
				return s3Request(t, srv, http.MethodPut, "/"+bucket+"/k", []byte("body"), nil)
			},
		},
		{
			name: "PutObject: storing the version list fails", versioned: true,
			state: s3PrefixFaultState{prefix: "object_versions:", onPut: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				arm()
				return s3Request(t, srv, http.MethodPut, "/"+bucket+"/k", []byte("body"), nil)
			},
		},
		{
			name: "CompleteMultipartUpload: writing the version's body fails", versioned: true,
			fs: s3FaultFs{only: versionsDir, failMkdirAll: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				path, body := initiateUpload(t, srv)
				arm()
				return s3Request(t, srv, http.MethodPost, path, body, nil)
			},
		},
		{
			name: "DeleteObject version: reading the version record fails", versioned: true,
			state: s3PrefixFaultState{prefix: "object_version:", onGet: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				vid := putVersion(t, srv)
				arm()
				return s3Request(t, srv, http.MethodDelete, s3VersionPath("/"+bucket+"/k", vid), nil, nil)
			},
		},
		{
			name: "DeleteObject version: deleting the version record fails", versioned: true,
			state: s3PrefixFaultState{prefix: "object_version:", onDelete: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				vid := putVersion(t, srv)
				arm()
				return s3Request(t, srv, http.MethodDelete, s3VersionPath("/"+bucket+"/k", vid), nil, nil)
			},
		},
		{
			name: "DeleteObject version: removing the version's body fails", versioned: true,
			fs: s3FaultFs{only: versionsDir, failRemove: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				vid := putVersion(t, srv)
				arm()
				return s3Request(t, srv, http.MethodDelete, s3VersionPath("/"+bucket+"/k", vid), nil, nil)
			},
		},
		{
			name: "DeleteObject version: storing the version list fails", versioned: true,
			state: s3PrefixFaultState{prefix: "object_versions:", onPut: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				vid := putVersion(t, srv)
				arm()
				return s3Request(t, srv, http.MethodDelete, s3VersionPath("/"+bucket+"/k", vid), nil, nil)
			},
		},
		{
			name:  "DeleteObject null version: reading the current object fails",
			state: s3PrefixFaultState{prefix: "object:", onGet: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				putVersion(t, srv)
				arm()
				return s3Request(t, srv, http.MethodDelete, s3VersionPath("/"+bucket+"/k", "null"), nil, nil)
			},
		},
		{
			name: "DeleteObject null version: removing its body fails",
			fs:   s3FaultFs{failRemove: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				putVersion(t, srv)
				arm()
				return s3Request(t, srv, http.MethodDelete, s3VersionPath("/"+bucket+"/k", "null"), nil, nil)
			},
		},
		{
			name:  "DeleteObject: deleting the object record fails",
			state: s3PrefixFaultState{prefix: "object:", onDelete: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				putVersion(t, srv)
				arm()
				return s3Request(t, srv, http.MethodDelete, "/"+bucket+"/k", nil, nil)
			},
		},
		{
			name: "DeleteObject: removing the body fails",
			fs:   s3FaultFs{failRemove: true},
			do: func(t *testing.T, srv *emulator.Server, arm func()) *httptest.ResponseRecorder {
				putVersion(t, srv)
				arm()
				return s3Request(t, srv, http.MethodDelete, "/"+bucket+"/k", nil, nil)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			faultErr := fmt.Errorf("injected fault")
			state := tt.state
			state.inner = emulator.NewMemoryStateManager()
			state.err = faultErr
			fs := tt.fs
			fs.Fs = afero.NewMemMapFs()
			fs.err = faultErr
			srv := newS3TestServerWithFaultFS(t, &state, &fs)

			putBucket(t, srv, bucket)
			if tt.versioned {
				s3EnableVersioningT(t, srv, bucket)
			}
			w := tt.do(t, srv, func() {
				state.armed = true
				fs.armed = true
			})
			assert.Equal(t, http.StatusInternalServerError, w.Code,
				"a fault must be reported, not swallowed: %s", w.Body.String())
		})
	}
}

// TestS3Bodies_CorruptVersionRecordPropagates asserts a version record that does not
// decode is a 500 on every path that reads one by version ID.
func TestS3Bodies_CorruptVersionRecordPropagates(t *testing.T) {
	t.Parallel()
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			state := &s3CorruptState{StateManager: emulator.NewMemoryStateManager(), prefix: "object_version:"}
			srv := newS3TestServerWithState(t, state)
			putBucket(t, srv, bodyBucket)
			s3EnableVersioningT(t, srv, bodyBucket)
			w := s3Request(t, srv, http.MethodPut, "/"+bodyBucket+"/k", []byte("body"), nil)
			require.Equal(t, http.StatusOK, w.Code)

			state.armed = true
			got := s3Request(t, srv, method, s3VersionPath("/"+bodyBucket+"/k", w.Header().Get("x-amz-version-id")), nil, nil)
			assert.Equal(t, http.StatusInternalServerError, got.Code)
		})
	}
}

// TestS3Bodies_VersionReadFallsBackToTheCurrentBody pins GetObject's fallback: a
// version whose own body cannot be read is served the key's current body.
func TestS3Bodies_VersionReadFallsBackToTheCurrentBody(t *testing.T) {
	t.Parallel()
	fs := &s3FaultFs{Fs: afero.NewMemMapFs(), err: fmt.Errorf("injected fault"),
		only: "/" + bodyBucket + "/.versions/", failOpen: true}
	srv := newS3TestServerWithFaultFS(t, emulator.NewMemoryStateManager(), fs)
	putBucket(t, srv, bodyBucket)
	s3EnableVersioningT(t, srv, bodyBucket)
	w := s3Request(t, srv, http.MethodPut, "/"+bodyBucket+"/k", []byte("current"), nil)
	require.Equal(t, http.StatusOK, w.Code)

	fs.armed = true
	requireS3Body(t, srv, s3VersionPath("/"+bodyBucket+"/k", w.Header().Get("x-amz-version-id")), "current")
}
