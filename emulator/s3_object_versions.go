package emulator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
)

// s3NullVersionID is the version ID S3 gives an object written while its bucket was
// not versioning-enabled: "Their version IDs (null), contents, and permissions remain
// the same" (S3 User Guide, "How S3 Versioning works"). Substrate records such an
// object as a current object with no version ID, and ListObjectVersions reports it
// under this ID.
const s3NullVersionID = "null"

// loadObjectRecord returns the stored record of the current object at key in bucket,
// or of its version versionID when one is named. It returns nil when there is none.
//
// A version's state key, "object_version:<bucket>/<key>/<versionID>", does not say
// where the key ends, so key "a" with version ID "x/v1-2" spells the state key of
// version "v1-2" of key "a/x". A record names its own key and version, and one that
// is not the pair asked for is no version of this key: answering with it would let a
// request authorized for one key read or delete another key's version.
func (p *S3Plugin) loadObjectRecord(ctx context.Context, bucket, key, versionID string) (*S3Object, error) {
	stateKey := "object:" + bucket + "/" + key
	if versionID != "" {
		stateKey = "object_version:" + bucket + "/" + key + "/" + versionID
	}
	data, err := p.state.Get(ctx, s3Namespace, stateKey)
	if err != nil {
		return nil, fmt.Errorf("get %s: %w", stateKey, err)
	}
	if data == nil {
		return nil, nil
	}
	var obj S3Object
	if err := json.Unmarshal(data, &obj); err != nil {
		return nil, fmt.Errorf("unmarshal %s: %w", stateKey, err)
	}
	if versionID != "" && (obj.Key != key || obj.VersionID != versionID) {
		return nil, nil
	}
	return &obj, nil
}

// storeObject makes obj, whose body is body, the current object at key in bucket, with acl
// as its ACL (nil clears a stored one; see [S3Plugin.s3StoreObjectACL]). A non-empty
// versionID also makes it the newest version of key, as a write to a versioning-enabled
// bucket does: obj.VersionID is set, and the body and the record are stored under
// versionID too, with versionID at the head of the key's version list. A seed answering
// the key is superseded, as [S3Plugin.supersedeSeededObject] describes.
//
// The current body is written last, after every record, and a failure at any step undoes
// the steps before it. A write that fails therefore leaves the key as it was: the current
// record never describes bytes it was not written with, the old object's ACL is never left
// on the new one, and no version is left behind that nothing lists, which DeleteBucket
// would count against the bucket forever. A failed undo is joined to the error rather than
// dropped. What the filesystem cannot report is how much of a failed body write reached
// the file, so a write that fails after it has truncated the old body is the one step the
// undo cannot reverse; afero's MemMapFs, the default filesystem, fails a write only at
// open, before it truncates.
//
// The caller holds p.keyLocks for bucket/key. The undo restores values read before the
// write, so a second writer committing to the key in between would be lost to it.
func (p *S3Plugin) storeObject(ctx context.Context, bucket, key, versionID string, obj *S3Object, body []byte,
	acl *S3AccessControlList) error {
	var undo []func() error
	fail := func(err error) error {
		for i := len(undo) - 1; i >= 0; i-- {
			if uErr := undo[i](); uErr != nil {
				err = errors.Join(err, fmt.Errorf("undo: %w", uErr))
			}
		}
		return err
	}
	// snapshot reads the value of stateKey in namespace before the write changes it, queues
	// its restoration, and returns it.
	snapshot := func(namespace, stateKey string) ([]byte, error) {
		prev, err := p.state.Get(ctx, namespace, stateKey)
		if err != nil {
			return nil, fmt.Errorf("get %s: %w", stateKey, err)
		}
		undo = append(undo, func() error { return p.restoreState(ctx, namespace, stateKey, prev) })
		return prev, nil
	}

	if versionID != "" {
		obj.VersionID = versionID
		versionPath := s3VersionBodyPath(bucket, key, versionID)
		if err := p.writeBody(versionPath, body); err != nil {
			return fail(fmt.Errorf("write versioned body: %w", err))
		}
		undo = append(undo, func() error { return p.removeBody(versionPath) })

		data, err := json.Marshal(obj)
		if err != nil {
			return fail(fmt.Errorf("marshal versioned object: %w", err))
		}
		versionKey := "object_version:" + bucket + "/" + key + "/" + versionID
		if err := p.state.Put(ctx, s3Namespace, versionKey, data); err != nil {
			return fail(fmt.Errorf("save versioned object: %w", err))
		}
		undo = append(undo, func() error { return p.state.Delete(ctx, s3Namespace, versionKey) })

		listKey := "object_versions:" + bucket + "/" + key
		prevList, err := snapshot(s3Namespace, listKey)
		if err != nil {
			return fail(err)
		}
		var vids []string
		if prevList != nil {
			if err := json.Unmarshal(prevList, &vids); err != nil {
				return fail(fmt.Errorf("unmarshal %s: %w", listKey, err))
			}
		}
		if err := p.saveVersionIDs(ctx, bucket, key, append([]string{versionID}, vids...)); err != nil {
			return fail(err)
		}
	}

	currentKey := "object:" + bucket + "/" + key
	if _, err := snapshot(s3Namespace, currentKey); err != nil {
		return fail(err)
	}
	data, err := json.Marshal(obj)
	if err != nil {
		return fail(fmt.Errorf("marshal object metadata: %w", err))
	}
	if err := p.state.Put(ctx, s3Namespace, currentKey, data); err != nil {
		return fail(fmt.Errorf("save object metadata: %w", err))
	}

	// The tombstone is written under the bucket's scope or the "*" scope, whichever seed
	// answers the key, so both are snapshotted.
	for _, scope := range []string{bucket, "*"} {
		if _, err := snapshot(s3CtrlNamespace, s3SeededObjectSupersededKey(bucket, scope, key)); err != nil {
			return fail(err)
		}
	}
	if err := p.supersedeSeededObject(ctx, bucket, key); err != nil {
		return fail(err)
	}

	if _, err := snapshot(s3Namespace, "object_acl:"+bucket+"/"+key); err != nil {
		return fail(err)
	}
	if err := p.s3StoreObjectACL(ctx, bucket, key, acl); err != nil {
		return fail(err)
	}

	if err := p.writeBody(s3BodyPath(bucket, key), body); err != nil {
		return fail(fmt.Errorf("write object body: %w", err))
	}
	return nil
}

// restoreState puts prev back as the value of key in namespace, or deletes key when prev
// is nil, which is how a key that did not exist reads back.
func (p *S3Plugin) restoreState(ctx context.Context, namespace, key string, prev []byte) error {
	if prev == nil {
		if err := p.state.Delete(ctx, namespace, key); err != nil {
			return fmt.Errorf("delete %s: %w", key, err)
		}
		return nil
	}
	if err := p.state.Put(ctx, namespace, key, prev); err != nil {
		return fmt.Errorf("restore %s: %w", key, err)
	}
	return nil
}

// newVersionID returns the version ID of a write to a versioning-enabled bucket that
// draws it from the request's "s3-version" side stream (see [IDMint.Stream]). A draw from
// that stream leaves the plugin's version counter, which PutObject draws from, where a
// recording made by a build that did not draw this one holds it, so every later
// PutObject replays to the version ID it was recorded with.
//
// A request with no mint, which only an in-process caller builds (the server and the
// replay engine both seed one from the request ID), draws from the plugin's counter
// instead: a nil mint draws from crypto/rand, and the same calls would then mint
// different IDs on every run.
func (p *S3Plugin) newVersionID(reqCtx *RequestContext) string {
	if reqCtx == nil || reqCtx.IDs == nil {
		return fmt.Sprintf("v%d-%d", p.tc.Now().UnixNano(), atomic.AddInt64(&p.versionSeq, 1))
	}
	return fmt.Sprintf("v%d-%s", p.tc.Now().UnixNano(), reqCtx.IDs.Stream("s3-version").Hex(8))
}

// deleteObjectVersion handles DELETE /<bucket>/<key>?versionId=<versionID>, which
// permanently removes one version of key and leaves the next one current.
//
// A version ID that names no version of key removes nothing and still answers 204.
// API_DeleteObject does not say what a missing version gets; the 204 is observed
// behavior (S3 answers it for a key/version pair that does not exist), and it is the
// answer the plain delete of an absent key already gives. Only the named version's
// record and body are ever touched, so a version ID cannot reach another key's state
// or, through [s3VersionBodyPath], another bucket's body.
//
// "null" names the null version (see [s3NullVersionID]): the current object, when
// it was written with no version ID.
func (p *S3Plugin) deleteObjectVersion(ctx context.Context, bucket, key, versionID string) (*AWSResponse, error) {
	resp := &AWSResponse{
		StatusCode: http.StatusNoContent,
		Headers:    map[string]string{"x-amz-version-id": versionID},
	}

	if versionID == s3NullVersionID {
		isNull, err := p.currentIsNullVersion(ctx, bucket, key)
		if err != nil {
			return nil, err
		}
		if !isNull {
			return resp, nil
		}
		// The null version is the current object, so removing it leaves the newest
		// remaining version current, or the key absent when none remains.
		if err := p.promoteCurrentVersion(ctx, bucket, key, p.loadVersionIDs(ctx, bucket, key)); err != nil {
			return nil, err
		}
		return resp, nil
	}

	version, err := p.loadObjectRecord(ctx, bucket, key, versionID)
	if err != nil {
		return nil, err
	}
	if version == nil {
		return resp, nil
	}
	// "If the object deleted is a delete marker, Amazon S3 sets the response header
	// x-amz-delete-marker to true" (API_DeleteObject).
	if version.IsDeleteMarker {
		resp.Headers["x-amz-delete-marker"] = "true"
	}

	if err := p.state.Delete(ctx, s3Namespace, "object_version:"+bucket+"/"+key+"/"+versionID); err != nil {
		return nil, fmt.Errorf("delete version %s of %s: %w", versionID, key, err)
	}
	if err := p.removeBody(s3VersionBodyPath(bucket, key, versionID)); err != nil {
		return nil, fmt.Errorf("remove body of version %s of %s: %w", versionID, key, err)
	}
	vids := p.loadVersionIDs(ctx, bucket, key)
	remaining := make([]string, 0, len(vids))
	for _, vid := range vids {
		if vid != versionID {
			remaining = append(remaining, vid)
		}
	}
	if err := p.saveVersionIDs(ctx, bucket, key, remaining); err != nil {
		return nil, err
	}
	if err := p.promoteCurrentVersion(ctx, bucket, key, remaining); err != nil {
		return nil, err
	}
	return resp, nil
}

// currentIsNullVersion reports whether the current object at key is the null
// version: an object, not a delete marker, recorded with no version ID.
func (p *S3Plugin) currentIsNullVersion(ctx context.Context, bucket, key string) (bool, error) {
	current, err := p.loadObjectRecord(ctx, bucket, key, "")
	if err != nil || current == nil {
		return false, err
	}
	return current.VersionID == "" && !current.IsDeleteMarker, nil
}
