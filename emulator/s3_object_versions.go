package emulator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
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

// recordNewVersion makes obj, whose body is body, the newest version of key in a
// versioning-enabled bucket: it sets obj.VersionID, stores the body and the record
// under versionID, and puts versionID at the head of the key's version list. The
// caller still writes obj as the key's current object.
func (p *S3Plugin) recordNewVersion(ctx context.Context, bucket, key, versionID string, obj *S3Object, body []byte) error {
	obj.VersionID = versionID
	if err := p.writeBody(s3VersionBodyPath(bucket, key, versionID), body); err != nil {
		return fmt.Errorf("write versioned body: %w", err)
	}
	data, err := json.Marshal(obj)
	if err != nil {
		return fmt.Errorf("marshal versioned object: %w", err)
	}
	if err := p.state.Put(ctx, s3Namespace, "object_version:"+bucket+"/"+key+"/"+versionID, data); err != nil {
		return fmt.Errorf("save versioned object: %w", err)
	}
	vids := append([]string{versionID}, p.loadVersionIDs(ctx, bucket, key)...)
	if err := p.saveVersionIDs(ctx, bucket, key, vids); err != nil {
		return err
	}
	return nil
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
