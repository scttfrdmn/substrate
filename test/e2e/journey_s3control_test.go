package e2e_test

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/s3control"
	s3controltypes "github.com/aws/aws-sdk-go-v2/service/s3control/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	emulator "github.com/scttfrdmn/substrate/emulator"
)

// journeyS3ControlConfig points a client at the test server the way a consumer points one at
// substrate: a base endpoint of http://localhost:<port>. The S3 Control client prepends the
// account ID to that host ("123456789012.localhost:<port>") and nothing turns that off, so the
// transport dials the server whatever the host says, and the host travels on as the Host header.
func journeyS3ControlConfig(t *testing.T, ts *emulator.TestServer) aws.Config {
	t.Helper()
	cfg, err := config.LoadDefaultConfig(context.Background(),
		config.WithRegion("us-east-1"),
		config.WithBaseEndpoint("http://localhost:"+strconv.Itoa(ts.Port)),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			"AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "")),
		config.WithHTTPClient(&http.Client{Transport: &serviceTransport{addr: strings.TrimPrefix(ts.URL, "http://")}}),
	)
	require.NoError(t, err)
	return cfg
}

// requireAPIErrorCode requires err to be an API error with code.
func requireAPIErrorCode(t *testing.T, err error, code string) {
	t.Helper()
	var apiErr smithy.APIError
	require.True(t, errors.As(err, &apiErr), "got %T (%v), want an API error", err, err)
	assert.Equal(t, code, apiErr.ErrorCode(), apiErr.ErrorMessage())
}

// TestJourney_S3Control drives the S3 Control plugin through aws-sdk-go-v2 (#1717): the
// account-level Block Public Access configuration, and an access point's lifecycle, policy and
// tags. It is the SDK tier's proof of the routing: the client sends "{AccountId}.localhost",
// signed for s3, which only the /v20180820/ path and the x-amz-account-id header separate from
// a virtual-hosted S3 request.
func TestJourney_S3Control(t *testing.T) {
	ctx := context.Background()
	ts := emulator.StartTestServer(t)
	cfg := journeyS3ControlConfig(t, ts)
	ctl := s3control.NewFromConfig(cfg, func(o *s3control.Options) { o.RetryMaxAttempts = 1 })
	s3c := s3.NewFromConfig(cfg, func(o *s3.Options) { o.UsePathStyle = true; o.RetryMaxAttempts = 1 })
	account := aws.String(testAccountID)

	_, err := s3c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("journey-ctl"),
		ObjectOwnership: s3types.ObjectOwnershipObjectWriter})
	require.NoError(t, err, "CreateBucket")

	t.Run("account Block Public Access", func(t *testing.T) {
		_, err := ctl.GetPublicAccessBlock(ctx, &s3control.GetPublicAccessBlockInput{AccountId: account})
		var missing *s3controltypes.NoSuchPublicAccessBlockConfiguration
		require.ErrorAs(t, err, &missing, "an account with no configuration")

		_, err = ctl.PutPublicAccessBlock(ctx, &s3control.PutPublicAccessBlockInput{
			AccountId: account,
			PublicAccessBlockConfiguration: &s3controltypes.PublicAccessBlockConfiguration{
				BlockPublicAcls: aws.Bool(true), BlockPublicPolicy: aws.Bool(true),
			},
		})
		require.NoError(t, err, "PutPublicAccessBlock")
		got, err := ctl.GetPublicAccessBlock(ctx, &s3control.GetPublicAccessBlockInput{AccountId: account})
		require.NoError(t, err, "GetPublicAccessBlock")
		assert.True(t, aws.ToBool(got.PublicAccessBlockConfiguration.BlockPublicAcls))
		assert.False(t, aws.ToBool(got.PublicAccessBlockConfiguration.IgnorePublicAcls))

		// The account's setting governs its bucket, which has none of its own.
		_, err = s3c.PutBucketAcl(ctx, &s3.PutBucketAclInput{Bucket: aws.String("journey-ctl"), ACL: s3types.BucketCannedACLPublicRead})
		requireAPIErrorCode(t, err, "AccessDenied")

		_, err = ctl.DeletePublicAccessBlock(ctx, &s3control.DeletePublicAccessBlockInput{AccountId: account})
		require.NoError(t, err, "DeletePublicAccessBlock")
		_, err = s3c.PutBucketAcl(ctx, &s3.PutBucketAclInput{Bucket: aws.String("journey-ctl"), ACL: s3types.BucketCannedACLPublicRead})
		require.NoError(t, err, "PutBucketAcl once the account allows it")
	})

	t.Run("access point", func(t *testing.T) {
		created, err := ctl.CreateAccessPoint(ctx, &s3control.CreateAccessPointInput{
			AccountId: account, Name: aws.String("journey-ap"), Bucket: aws.String("journey-ctl"),
			Tags: []s3controltypes.Tag{{Key: aws.String("team"), Value: aws.String("a")}},
		})
		require.NoError(t, err, "CreateAccessPoint")
		arn := aws.ToString(created.AccessPointArn)
		assert.Equal(t, "arn:aws:s3:us-east-1:123456789012:accesspoint/journey-ap", arn)
		assert.True(t, strings.HasSuffix(aws.ToString(created.Alias), "-s3alias"), aws.ToString(created.Alias))

		got, err := ctl.GetAccessPoint(ctx, &s3control.GetAccessPointInput{AccountId: account, Name: aws.String("journey-ap")})
		require.NoError(t, err, "GetAccessPoint")
		assert.Equal(t, "journey-ctl", aws.ToString(got.Bucket))
		assert.Equal(t, s3controltypes.NetworkOriginInternet, got.NetworkOrigin)
		assert.True(t, aws.ToBool(got.PublicAccessBlockConfiguration.BlockPublicPolicy))
		assert.Equal(t, created.Alias, got.Alias)
		assert.NotNil(t, got.CreationDate)
		assert.Equal(t, "s3-accesspoint.us-east-1.amazonaws.com", got.Endpoints["ipv4"])

		listed, err := ctl.ListAccessPoints(ctx, &s3control.ListAccessPointsInput{AccountId: account, Bucket: aws.String("journey-ctl")})
		require.NoError(t, err, "ListAccessPoints")
		require.Len(t, listed.AccessPointList, 1)
		assert.Equal(t, arn, aws.ToString(listed.AccessPointList[0].AccessPointArn))

		_, err = ctl.PutAccessPointPolicy(ctx, &s3control.PutAccessPointPolicyInput{
			AccountId: account, Name: aws.String("journey-ap"),
			Policy: aws.String(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*",` +
				`"Action":"s3:GetObject","Resource":"` + arn + `/object/*"}]}`),
		})
		requireAPIErrorCode(t, err, "AccessDenied")
		policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` +
			`"Principal":{"AWS":"arn:aws:iam::123456789012:role/reader"},"Action":"s3:GetObject","Resource":"` + arn + `/object/*"}]}`
		_, err = ctl.PutAccessPointPolicy(ctx, &s3control.PutAccessPointPolicyInput{
			AccountId: account, Name: aws.String("journey-ap"), Policy: aws.String(policy)})
		require.NoError(t, err, "PutAccessPointPolicy")
		gotPolicy, err := ctl.GetAccessPointPolicy(ctx, &s3control.GetAccessPointPolicyInput{AccountId: account, Name: aws.String("journey-ap")})
		require.NoError(t, err, "GetAccessPointPolicy")
		assert.JSONEq(t, policy, aws.ToString(gotPolicy.Policy))
		status, err := ctl.GetAccessPointPolicyStatus(ctx, &s3control.GetAccessPointPolicyStatusInput{AccountId: account, Name: aws.String("journey-ap")})
		require.NoError(t, err, "GetAccessPointPolicyStatus")
		assert.False(t, status.PolicyStatus.IsPublic)

		_, err = ctl.TagResource(ctx, &s3control.TagResourceInput{AccountId: account, ResourceArn: aws.String(arn),
			Tags: []s3controltypes.Tag{{Key: aws.String("env"), Value: aws.String("dev")}}})
		require.NoError(t, err, "TagResource")
		_, err = ctl.UntagResource(ctx, &s3control.UntagResourceInput{AccountId: account, ResourceArn: aws.String(arn),
			TagKeys: []string{"team"}})
		require.NoError(t, err, "UntagResource")
		tags, err := ctl.ListTagsForResource(ctx, &s3control.ListTagsForResourceInput{AccountId: account, ResourceArn: aws.String(arn)})
		require.NoError(t, err, "ListTagsForResource")
		require.Len(t, tags.Tags, 1)
		assert.Equal(t, "env", aws.ToString(tags.Tags[0].Key))

		_, err = ctl.DeleteAccessPointPolicy(ctx, &s3control.DeleteAccessPointPolicyInput{AccountId: account, Name: aws.String("journey-ap")})
		require.NoError(t, err, "DeleteAccessPointPolicy")
		_, err = ctl.DeleteAccessPoint(ctx, &s3control.DeleteAccessPointInput{AccountId: account, Name: aws.String("journey-ap")})
		require.NoError(t, err, "DeleteAccessPoint")
		_, err = ctl.GetAccessPoint(ctx, &s3control.GetAccessPointInput{AccountId: account, Name: aws.String("journey-ap")})
		requireAPIErrorCode(t, err, "NoSuchAccessPoint")
	})
}
