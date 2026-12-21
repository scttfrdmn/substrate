package emulator_test

import (
	"context"
	"encoding/xml"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	emulator "github.com/scttfrdmn/substrate/emulator"
)

// cfnS3Control sends one S3 Control request through the deployer's registry, for the stack's
// account, and returns the status and the body, or a refusal's status and code.
func cfnS3Control(t *testing.T, d *emulator.StackDeployer, method, path string) (int, string) {
	t.Helper()
	resp, err := d.DispatchForTest(context.Background(), &emulator.AWSRequest{
		Service: "s3control", Operation: method, HTTPMethod: method, Path: path,
		Headers: map[string]string{"x-amz-account-id": "123456789012"}, Params: map[string]string{},
	}, "probe")
	var awsErr *emulator.AWSError
	if errors.As(err, &awsErr) {
		return awsErr.HTTPStatus, awsErr.Code
	}
	require.NoError(t, err)
	require.NotNil(t, resp)
	return resp.StatusCode, string(resp.Body)
}

// cfnAccessPointTemplate is a bucket and an access point on it, with the access point's Policy,
// Tags and PublicAccessBlockConfiguration supplied as JSON fragments, and the four GetAtt
// attributes as outputs.
func cfnAccessPointTemplate(name, extra string) string {
	nameProp := ""
	if name != "" {
		nameProp = `"Name":"` + name + `",`
	}
	return `{"Resources":{
		"Data":{"Type":"AWS::S3::Bucket","Properties":{"BucketName":"cfn-ap-data"}},
		"AP":{"Type":"AWS::S3::AccessPoint","Properties":{` + nameProp + `"Bucket":{"Ref":"Data"}` + extra + `}}},
		"Outputs":{
			"Ref":{"Value":{"Ref":"AP"}},
			"Arn":{"Value":{"Fn::GetAtt":["AP","Arn"]}},
			"Alias":{"Value":{"Fn::GetAtt":["AP","Alias"]}},
			"Name":{"Value":{"Fn::GetAtt":["AP","Name"]}},
			"NetworkOrigin":{"Value":{"Fn::GetAtt":["AP","NetworkOrigin"]}}}}`
}

const cfnAPPolicy = `,"Policy":{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` +
	`"Principal":{"AWS":"arn:aws:iam::123456789012:role/reader"},"Action":"s3:GetObject",` +
	`"Resource":"arn:aws:s3:us-east-1:123456789012:accesspoint/cfn-ap/object/*"}]}`

func TestCFNS3AccessPoint_DeployUpdateDelete(t *testing.T) {
	t.Parallel()
	d, _, _, _ := newSweepDeployer(t)
	ctx := context.Background()

	before := cfnAccessPointTemplate("cfn-ap", cfnAPPolicy+`,"Tags":[{"Key":"team","Value":"a"},{"Key":"env","Value":"dev"}]`)
	created, err := d.Deploy(ctx, before, "ap-stack", nil)
	require.NoError(t, err)
	requireNoResourceErrors(t, created)

	assert.Equal(t, "cfn-ap", created.Outputs["Ref"], "Ref returns the access point name")
	assert.Equal(t, "cfn-ap", created.Outputs["Name"])
	assert.Equal(t, "arn:aws:s3:us-east-1:123456789012:accesspoint/cfn-ap", created.Outputs["Arn"])
	assert.True(t, strings.HasPrefix(created.Outputs["Alias"], "cfn-ap-") &&
		strings.HasSuffix(created.Outputs["Alias"], "-s3alias"), created.Outputs["Alias"])
	assert.Equal(t, "Internet", created.Outputs["NetworkOrigin"])

	status, body := cfnS3Control(t, d, http.MethodGet, "/v20180820/accesspoint/cfn-ap")
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, "<Bucket>cfn-ap-data</Bucket>")
	status, body = cfnS3Control(t, d, http.MethodGet, "/v20180820/accesspoint/cfn-ap/policy")
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, "role/reader")
	status, body = cfnS3Control(t, d, http.MethodGet, "/v20180820/tags/arn:aws:s3:us-east-1:123456789012:accesspoint/cfn-ap")
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, "<Key>team</Key><Value>a</Value>")

	// Policy dropped and Tags changed: both No interruption, so the access point is kept.
	after := cfnAccessPointTemplate("cfn-ap", `,"Tags":[{"Key":"team","Value":"b"}]`)
	updated, err := d.UpdateStack(ctx, after, "ap-stack", nil, emulator.CFNDeployOptions{})
	require.NoError(t, err)
	require.Equal(t, "UPDATE_COMPLETE", updated.Status, updated.StatusReason)
	assert.Equal(t, created.Outputs["Alias"], updated.Outputs["Alias"], "an in-place update keeps the access point")

	status, body = cfnS3Control(t, d, http.MethodGet, "/v20180820/accesspoint/cfn-ap/policy")
	assert.Equal(t, http.StatusNotFound, status, body)
	status, body = cfnS3Control(t, d, http.MethodGet, "/v20180820/tags/arn:aws:s3:us-east-1:123456789012:accesspoint/cfn-ap")
	require.Equal(t, http.StatusOK, status, body)
	var tags struct {
		Keys   []string `xml:"Tags>Tag>Key"`
		Values []string `xml:"Tags>Tag>Value"`
	}
	require.NoError(t, xml.Unmarshal([]byte(body), &tags))
	assert.Equal(t, []string{"team"}, tags.Keys)
	assert.Equal(t, []string{"b"}, tags.Values)

	// The policy comes back.
	updated, err = d.UpdateStack(ctx, before, "ap-stack", nil, emulator.CFNDeployOptions{})
	require.NoError(t, err)
	require.Equal(t, "UPDATE_COMPLETE", updated.Status, updated.StatusReason)
	status, body = cfnS3Control(t, d, http.MethodGet, "/v20180820/accesspoint/cfn-ap/policy")
	assert.Equal(t, http.StatusOK, status, body)

	require.NoError(t, d.DeleteStack(ctx, "ap-stack"))
	status, body = cfnS3Control(t, d, http.MethodGet, "/v20180820/accesspoint/cfn-ap")
	assert.Equal(t, http.StatusNotFound, status, body)
}

// TestCFNS3AccessPoint_GeneratedNameAndVPC asserts a template naming no access point gets a
// generated lowercase name inside the 50-character limit, and a VpcConfiguration makes it VPC.
func TestCFNS3AccessPoint_GeneratedNameAndVPC(t *testing.T) {
	t.Parallel()
	d, _, _, _ := newSweepDeployer(t)
	tmpl := cfnAccessPointTemplate("", `,"VpcConfiguration":{"VpcId":"vpc-0123"},`+
		`"PublicAccessBlockConfiguration":{"BlockPublicAcls":true,"IgnorePublicAcls":true,"BlockPublicPolicy":true,"RestrictPublicBuckets":true}`)
	created, err := d.Deploy(context.Background(), tmpl, "A-Very-Long-Stack-Name-For-Generated-Access-Point-Names", nil)
	require.NoError(t, err)
	requireNoResourceErrors(t, created)

	name := created.Outputs["Ref"]
	assert.LessOrEqual(t, len(name), 50, name)
	assert.Equal(t, strings.ToLower(name), name)
	assert.Equal(t, "VPC", created.Outputs["NetworkOrigin"])
	status, body := cfnS3Control(t, d, http.MethodGet, "/v20180820/accesspoint/"+name)
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, "<VpcId>vpc-0123</VpcId>")
}

// TestCFNS3AccessPoint_Refusals asserts S3 Control's refusals fail the resource: the deploy itself
// succeeds and records the failure on the resource.
func TestCFNS3AccessPoint_Refusals(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, tmpl, code string
	}{
		{"missing bucket", `{"Resources":{"AP":{"Type":"AWS::S3::AccessPoint",` +
			`"Properties":{"Name":"orphan","Bucket":"cfn-no-such-bucket"}}}}`, "NoSuchBucket"},
		// The default Block Public Access refuses a public policy, so the policy write fails.
		{"public policy", cfnAccessPointTemplate("cfn-public", `,"Policy":{"Version":"2012-10-17","Statement":[{"Effect":"Allow",`+
			`"Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:us-east-1:123456789012:accesspoint/cfn-public/object/*"}]}`),
			"AccessDenied"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d, _, _, _ := newSweepDeployer(t)
			result, err := d.Deploy(context.Background(), tc.tmpl, "ap-refused", nil)
			require.NoError(t, err)
			var apErr string
			for _, r := range result.Resources {
				if r.LogicalID == "AP" {
					apErr = r.Error
				}
			}
			assert.Contains(t, apErr, tc.code)
		})
	}
}

// TestCFNS3AccessPoint_RefusedUpdate asserts an in-place update the access point refuses rolls the
// stack back, naming the resource and the refusal, and leaves what it would have replaced: a public Policy, which the
// access point's default Block Public Access refuses, keeps the private policy in place.
func TestCFNS3AccessPoint_RefusedUpdate(t *testing.T) {
	t.Parallel()
	d, _, _, _ := newSweepDeployer(t)
	ctx := context.Background()
	created, err := d.Deploy(ctx, cfnAccessPointTemplate("cfn-ap", cfnAPPolicy), "ap-update-refused", nil)
	require.NoError(t, err)
	requireNoResourceErrors(t, created)

	public := cfnAccessPointTemplate("cfn-ap", `,"Policy":{"Version":"2012-10-17","Statement":[{"Effect":"Allow",`+
		`"Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:us-east-1:123456789012:accesspoint/cfn-ap/object/*"}]}`)
	updated, err := d.UpdateStack(ctx, public, "ap-update-refused", nil, emulator.CFNDeployOptions{})
	require.NoError(t, err)
	assert.Equal(t, "UPDATE_ROLLBACK_COMPLETE", updated.Status)
	assert.Contains(t, updated.StatusReason, "AP (AWS::S3::AccessPoint): AccessDenied")

	status, body := cfnS3Control(t, d, http.MethodGet, "/v20180820/accesspoint/cfn-ap/policy")
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, "role/reader", "the refused policy is not stored")
}

// TestCFNS3AccessPoint_RollbackRestoresTheAccessPoint asserts a failed update's rollback restores an
// access point through its updater and completes, whatever the update did to it, while a
// replacement under a custom Name still fails the update rather than being taken for the existing
// access point.
func TestCFNS3AccessPoint_RollbackRestoresTheAccessPoint(t *testing.T) {
	t.Parallel()
	const failing = `,"Bad":{"Type":"AWS::S3::AccessPoint","Properties":{"Name":"orphan","Bucket":"cfn-no-such-bucket"}}`
	stack := func(bucket, apExtra, sibling string) string {
		return `{"Resources":{
			"Data":{"Type":"AWS::S3::Bucket","Properties":{"BucketName":"` + bucket + `"}},
			"AP":{"Type":"AWS::S3::AccessPoint","Properties":{"Name":"cfn-ap","Bucket":{"Ref":"Data"}` +
			apExtra + `}}` + sibling + `}}`
	}
	cases := []struct {
		name, update, reason string
	}{
		{"unchanged", stack("cfn-ap-data", cfnAPPolicy, failing), "Bad (AWS::S3::AccessPoint): NoSuchBucket"},
		{"policy removed", stack("cfn-ap-data", "", failing), "Bad (AWS::S3::AccessPoint): NoSuchBucket"},
		{"tag added", stack("cfn-ap-data", cfnAPPolicy+`,"Tags":[{"Key":"team","Value":"data"}]`, failing),
			"Bad (AWS::S3::AccessPoint): NoSuchBucket"},
		{"bucket replaced", stack("cfn-ap-data-2", cfnAPPolicy, ""),
			"AP (AWS::S3::AccessPoint): AccessPointAlreadyOwnedByYou"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d, _, _, _ := newSweepDeployer(t)
			ctx := context.Background()
			created, err := d.Deploy(ctx, stack("cfn-ap-data", cfnAPPolicy, ""), "ap-rollback", nil)
			require.NoError(t, err)
			requireNoResourceErrors(t, created)

			updated, err := d.UpdateStack(ctx, tc.update, "ap-rollback", nil, emulator.CFNDeployOptions{})
			require.NoError(t, err)
			assert.Equal(t, "UPDATE_ROLLBACK_COMPLETE", updated.Status, updated.StatusReason)
			assert.Contains(t, updated.StatusReason, tc.reason)
			assert.NotContains(t, updated.StatusReason, "rollback also failed")
			requireNoResourceErrors(t, updated)

			status, body := cfnS3Control(t, d, http.MethodGet, "/v20180820/accesspoint/cfn-ap/policy")
			require.Equal(t, http.StatusOK, status, body)
			assert.Contains(t, body, "role/reader", "the rollback restores the previous policy")
			status, body = cfnS3Control(t, d, http.MethodGet,
				"/v20180820/tags/arn:aws:s3:us-east-1:123456789012:accesspoint/cfn-ap")
			require.Equal(t, http.StatusOK, status, body)
			assert.NotContains(t, body, "<Key>team</Key>", "the rollback removes the failed update's tag")
		})
	}
}

// TestCFNS3AccessPoint_AlreadyOwnedIsANameCollision asserts S3 Control's duplicate-name refusal is
// one a rollback's re-create may clear, and its other refusals are not.
func TestCFNS3AccessPoint_AlreadyOwnedIsANameCollision(t *testing.T) {
	t.Parallel()
	cases := map[string]bool{
		"AccessPointAlreadyOwnedByYou: Your previous request to create the named accesspoint succeeded " +
			"and you already own it.": true,
		"AccessPointAlreadyOwnedByYou":                                                true,
		"NoSuchAccessPoint: The specified accesspoint does not exist.":                false,
		"InvalidAccessPoint: The specified accesspoint name or account is not valid.": false,
	}
	for recorded, want := range cases {
		assert.Equal(t, want, emulator.CFNCreateIsExistsForTest(recorded), recorded)
	}
}
