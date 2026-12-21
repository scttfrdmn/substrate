package emulator_test

import (
	"encoding/xml"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// s3AccountPAB sets caller's account-level Block Public Access through S3 Control.
func s3AccountPAB(t *testing.T, env *s3controlEnv, caller string, acls, policy bool) {
	t.Helper()
	w := env.do(t, s3controlReq{method: http.MethodPut, path: s3controlPABPath, caller: caller,
		body: s3controlPABBody(acls, false, policy, false)})
	require.Equal(t, http.StatusOK, w.Code, "PutPublicAccessBlock: %s", w.Body.String())
}

// s3PublicReadPolicy grants every principal GetObject on bucket.
func s3PublicReadPolicy(bucket string) string {
	return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject",` +
		`"Resource":"arn:aws:s3:::` + bucket + `/*"}]}`
}

// TestS3_AccountPublicAccessBlock_Enforced asserts the account-level configuration S3 Control
// writes governs the owner's buckets, combined with each bucket's own so the most restrictive
// setting wins (#1717).
func TestS3_AccountPublicAccessBlock_Enforced(t *testing.T) {
	publicACL := map[string]string{"x-amz-acl": "public-read"}

	t.Run("BlockPublicAcls refuses a public ACL on a bucket with no configuration of its own", func(t *testing.T) {
		env := newS3ControlEnv(t)
		env.bucket(t, s3controlAccount, "acct-acl")
		s3AccountPAB(t, env, s3controlAccount, true, false)

		w := env.s3Call(t, s3controlAccount, http.MethodPut, "/acct-acl?acl", "", publicACL)
		require.Equal(t, http.StatusForbidden, w.Code, "body: %s", w.Body.String())
		assert.Equal(t, "AccessDenied", s3ErrorCode(t, w.Body.Bytes()))

		w = env.s3Call(t, s3controlAccount, http.MethodPut, "/acct-acl/obj", "data", nil)
		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
		w = env.s3Call(t, s3controlAccount, http.MethodPut, "/acct-acl/obj?acl", "", publicACL)
		require.Equal(t, http.StatusForbidden, w.Code, "PutObjectAcl: %s", w.Body.String())

		// The bucket-level configuration is unchanged: the bucket still has none of its own.
		w = env.s3Call(t, s3controlAccount, http.MethodGet, "/acct-acl?publicAccessBlock", "", nil)
		require.Equal(t, http.StatusNotFound, w.Code, "body: %s", w.Body.String())
		assert.Equal(t, "NoSuchPublicAccessBlockConfiguration", s3ErrorCode(t, w.Body.Bytes()))

		// A private ACL is not public, so it is not refused.
		w = env.s3Call(t, s3controlAccount, http.MethodPut, "/acct-acl?acl", "", map[string]string{"x-amz-acl": "private"})
		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	})

	t.Run("deleting it restores the bucket's own behavior", func(t *testing.T) {
		env := newS3ControlEnv(t)
		env.bucket(t, s3controlAccount, "acct-restore")
		s3AccountPAB(t, env, s3controlAccount, true, true)
		w := env.s3Call(t, s3controlAccount, http.MethodPut, "/acct-restore?acl", "", publicACL)
		require.Equal(t, http.StatusForbidden, w.Code)

		w = env.do(t, s3controlReq{method: http.MethodDelete, path: s3controlPABPath})
		require.Equal(t, http.StatusOK, w.Code)
		w = env.s3Call(t, s3controlAccount, http.MethodPut, "/acct-restore?acl", "", publicACL)
		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
		w = env.s3Call(t, s3controlAccount, http.MethodPut, "/acct-restore?policy", s3PublicReadPolicy("acct-restore"), nil)
		require.Equal(t, http.StatusNoContent, w.Code, "body: %s", w.Body.String())
	})

	t.Run("another account's configuration does not apply", func(t *testing.T) {
		env := newS3ControlEnv(t)
		env.bucket(t, s3controlAccount, "acct-mine")
		env.bucket(t, s3controlOther, "acct-theirs")
		s3AccountPAB(t, env, s3controlOther, true, true)

		w := env.s3Call(t, s3controlAccount, http.MethodPut, "/acct-mine?acl", "", publicACL)
		require.Equal(t, http.StatusOK, w.Code, "the bucket's owner sets no configuration: %s", w.Body.String())
		w = env.s3Call(t, s3controlOther, http.MethodPut, "/acct-theirs?acl", "", publicACL)
		require.Equal(t, http.StatusForbidden, w.Code, "the owner's configuration governs its bucket: %s", w.Body.String())
	})

	t.Run("BlockPublicPolicy refuses a public bucket policy", func(t *testing.T) {
		env := newS3ControlEnv(t)
		env.bucket(t, s3controlAccount, "acct-policy")
		s3AccountPAB(t, env, s3controlAccount, false, true)

		w := env.s3Call(t, s3controlAccount, http.MethodPut, "/acct-policy?policy", s3PublicReadPolicy("acct-policy"), nil)
		require.Equal(t, http.StatusForbidden, w.Code, "body: %s", w.Body.String())
		assert.Equal(t, "AccessDenied", s3ErrorCode(t, w.Body.Bytes()))
		w = env.s3Call(t, s3controlAccount, http.MethodPut, "/acct-policy?acl", "", publicACL)
		require.Equal(t, http.StatusOK, w.Code, "BlockPublicAcls is off: %s", w.Body.String())
	})

	t.Run("the most restrictive of the bucket's and the account's wins", func(t *testing.T) {
		env := newS3ControlEnv(t)
		env.bucket(t, s3controlAccount, "acct-merge")
		const allFalse = `<PublicAccessBlockConfiguration><BlockPublicAcls>false</BlockPublicAcls>` +
			`<BlockPublicPolicy>false</BlockPublicPolicy></PublicAccessBlockConfiguration>`
		w := env.s3Call(t, s3controlAccount, http.MethodPut, "/acct-merge?publicAccessBlock", allFalse, nil)
		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
		s3AccountPAB(t, env, s3controlAccount, true, false)

		w = env.s3Call(t, s3controlAccount, http.MethodPut, "/acct-merge?acl", "", publicACL)
		require.Equal(t, http.StatusForbidden, w.Code, "body: %s", w.Body.String())
		cfg := pabConfig{}
		w = env.s3Call(t, s3controlAccount, http.MethodGet, "/acct-merge?publicAccessBlock", "", nil)
		require.Equal(t, http.StatusOK, w.Code)
		require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &cfg))
		assert.False(t, cfg.BlockPublicAcls, "GetPublicAccessBlock reports the bucket's own setting")
	})

	t.Run("CreateBucket with a public ACL", func(t *testing.T) {
		env := newS3ControlEnv(t)
		s3AccountPAB(t, env, s3controlAccount, true, false)
		w := env.s3Call(t, s3controlAccount, http.MethodPut, "/acct-create", "",
			map[string]string{"x-amz-acl": "public-read", "x-amz-object-ownership": "ObjectWriter"})
		require.Equal(t, http.StatusForbidden, w.Code, "body: %s", w.Body.String())
		assert.Equal(t, "AccessDenied", s3ErrorCode(t, w.Body.Bytes()))
		w = env.s3Call(t, s3controlAccount, http.MethodHead, "/acct-create", "", nil)
		assert.Equal(t, http.StatusNotFound, w.Code, "a refused CreateBucket creates nothing")

		w = env.s3Call(t, s3controlAccount, http.MethodPut, "/acct-create", "",
			map[string]string{"x-amz-acl": "private", "x-amz-object-ownership": "ObjectWriter"})
		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
		w = env.s3Call(t, s3controlAccount, http.MethodPut, "/acct-create-grant", "",
			map[string]string{"x-amz-grant-read": `uri="http://acs.amazonaws.com/groups/global/AllUsers"`,
				"x-amz-object-ownership": "ObjectWriter"})
		require.Equal(t, http.StatusForbidden, w.Code, "a public grant header is a public ACL: %s", w.Body.String())

		// Another account's setting does not govern this account's CreateBucket.
		w = env.s3Call(t, s3controlOther, http.MethodPut, "/acct-create-other", "",
			map[string]string{"x-amz-acl": "public-read", "x-amz-object-ownership": "ObjectWriter"})
		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	})
}
