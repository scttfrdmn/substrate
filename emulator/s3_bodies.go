package emulator

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"

	"github.com/spf13/afero"
)

// The paths below are the only names an object body has in the plugin's payload
// filesystem, and every read, write and removal of a body goes through them (#1755).
//
// A key is never used as a path. S3 keeps "/q/a" and "q/a", "x//y" and "x/y", and
// "x/../k" and "k" apart, but an afero filesystem cleans the path it is handed, so a
// key spliced into one shares a body with every key that cleans alike — and a key
// with enough ".." segments names a body in another bucket. Each key and version ID
// is instead hashed into a single path element: fixed-length lowercase hex, which no
// filesystem cleans, case-folds or truncates, and which never names a directory
// another key's body lives under.
//
// The bucket stays a readable directory, because a bucket name is already a legal
// path element: [validateBucketName] admits only lowercase letters, digits, '.' and
// '-', starting and ending with a letter or digit, so a name is never "." or "..",
// never contains a separator and never starts with a dot. A body is touched only
// for a bucket whose record exists, which CreateBucket wrote after that check.
//
// Multipart parts are not routed through here. They live at
// /.multipart/<uploadID>/<partNumber>, and both elements are server-minted, so no
// caller-supplied string reaches that path. The leading dot keeps it apart from every
// bucket directory.

// s3BodyPath returns the path of the body of the current object at key in bucket.
func s3BodyPath(bucket, key string) string {
	return "/" + bucket + "/" + s3PathElement(key)
}

// s3VersionBodyPath returns the path of the body of version versionID of key in
// bucket. Versions sit under the bucket's ".versions" directory, which no current
// body's path can name: a hashed element is 64 hex digits and never starts with a dot.
func s3VersionBodyPath(bucket, key, versionID string) string {
	return "/" + bucket + "/.versions/" + s3PathElement(key) + "/" + s3PathElement(versionID)
}

// s3PathElement returns s as one path element: the hex SHA-256 of its exact bytes.
func s3PathElement(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// writeBody stores body at path, creating the directory that holds it.
func (p *S3Plugin) writeBody(path string, body []byte) error {
	if err := p.fs.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", filepath.Dir(path), err)
	}
	if err := afero.WriteFile(p.fs, path, body, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}

// removeBody removes the body at path. An absent body is not an error: S3's deletes
// are idempotent, and a delete marker's version has none.
func (p *S3Plugin) removeBody(path string) error {
	if err := p.fs.Remove(path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove %s: %w", path, err)
	}
	return nil
}
