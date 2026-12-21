package emulator

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Access points (#1717): CreateAccessPoint, GetAccessPoint, DeleteAccessPoint, ListAccessPoints,
// and the access point policy operations, at /v20180820/accesspoint[/{name}[/policy|/policyStatus]].
//
// The record is the access point's configuration. Requests made *through* an access point — its
// alias or ARN standing in for a bucket on the S3 data plane — are not modeled (#1765).
//
// Error codes and messages, by source:
//
//   - AccessPointAlreadyOwnedByYou (409), NoSuchAccessPoint (404) and InvalidAccessPoint (400) are
//     S3's published error codes for an existing name, an unknown one and an invalid one. The
//     first two messages are the ones real S3 answers ("Your previous request to create the named
//     accesspoint succeeded and you already own it." and "The specified accesspoint does not
//     exist"), as reported from AWS by Terraform users and recorded in the PR's Provenance; the
//     InvalidAccessPoint message is substrate's own.
//   - InvalidRequest (400) "Amazon S3 AccessPoint can only be created for bucket in the same region"
//     is observed behavior, recorded the same way.
//   - NoSuchBucket (404) "The specified bucket does not exist." is S3's own code and message for a
//     missing bucket; which code CreateAccessPoint answers for one is not published, and this is
//     substrate's reading.
//   - NoSuchAccessPointPolicy (404) is the code the AWS provider for Terraform matches for an
//     access point with no policy; its message is substrate's own.

// s3controlAccessPointKey is an access point's state key in the s3control namespace.
func s3controlAccessPointKey(account, region, name string) string {
	return "access_point:" + account + "/" + region + "/" + name
}

// s3controlAccessPointARN is an access point's ARN: "arn:aws:s3:region:account-id:accesspoint/
// resource" (S3 User Guide, Access point ARNs).
func s3controlAccessPointARN(region, account, name string) string {
	return "arn:aws:s3:" + region + ":" + account + ":accesspoint/" + name
}

// s3controlAliasAlphabet is the alphabet an alias's generated middle is drawn from: lowercase
// letters and digits, so the alias "meets all the requirements of a valid Amazon S3 bucket name".
const s3controlAliasAlphabet = "abcdefghijklmnopqrstuvwxyz0123456789"

// s3controlAliasNameChars is how much of the access point's name an alias begins with, and
// s3controlAliasRandomChars the length of its generated middle. The alias is
// "ACCESS POINT NAME-METADATA-s3alias" (S3 User Guide, Access point aliases), at most 63
// characters (the Alias shape's maximum): 20 + 1 + 34 + 8. The 20-character cut of a long name is
// the shape observed from AWS; the documented example, "my-access-point-aqfqprnstn7aefdfbarligizwgyfouse1a-s3alias",
// has a 34-character middle.
const (
	s3controlAliasNameChars   = 20
	s3controlAliasRandomChars = 34
)

// s3controlMintAlias returns a new alias for an access point named name.
func s3controlMintAlias(ids *IDMint, name string) string {
	prefix := name
	if len(prefix) > s3controlAliasNameChars {
		prefix = prefix[:s3controlAliasNameChars]
	}
	return prefix + "-" + ids.Chars(s3controlAliasRandomChars, s3controlAliasAlphabet) + "-s3alias"
}

// s3controlValidAccessPointName reports whether name meets the naming rules: "Must begin with a
// number or lowercase letter", "Must be between 3 and 50 characters long", "Can't begin or end with
// a hyphen", "Can't contain underscores (_), uppercase letters, spaces, or periods (.)", and "Can't
// end with the suffix -s3alias or -ext-s3alias" (S3 User Guide, Naming rules for access points).
// The CloudFormation resource's pattern, ^[a-z0-9]([a-z0-9\-]*[a-z0-9])?$, is the same rule.
func s3controlValidAccessPointName(name string) bool {
	if len(name) < 3 || len(name) > 50 {
		return false
	}
	if name[0] == '-' || name[len(name)-1] == '-' {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return !strings.HasSuffix(name, "-s3alias") && !strings.HasSuffix(name, "-ext-s3alias")
}

// s3controlNoSuchAccessPoint is the 404 for an access point the account does not have.
func s3controlNoSuchAccessPoint() *AWSError {
	return &AWSError{Code: "NoSuchAccessPoint", Message: "The specified accesspoint does not exist",
		HTTPStatus: http.StatusNotFound}
}

// s3controlNoSuchAccessPointPolicy is the 404 for an access point with no policy.
func s3controlNoSuchAccessPointPolicy() *AWSError {
	return &AWSError{Code: "NoSuchAccessPointPolicy", Message: "The specified access point policy does not exist",
		HTTPStatus: http.StatusNotFound}
}

// loadAccessPoint returns the access point account owns in region under name, or nil.
func (p *S3ControlPlugin) loadAccessPoint(ctx context.Context, account, region, name string) (*S3AccessPoint, error) {
	raw, err := p.state.Get(ctx, s3controlNamespace, s3controlAccessPointKey(account, region, name))
	if err != nil {
		return nil, fmt.Errorf("get access point: %w", err)
	}
	if raw == nil {
		return nil, nil
	}
	var ap S3AccessPoint
	if err := json.Unmarshal(raw, &ap); err != nil {
		return nil, fmt.Errorf("unmarshal access point: %w", err)
	}
	return &ap, nil
}

// saveAccessPoint writes ap at its key.
func (p *S3ControlPlugin) saveAccessPoint(ctx context.Context, ap *S3AccessPoint) error {
	raw, err := json.Marshal(ap)
	if err != nil {
		return fmt.Errorf("marshal access point: %w", err)
	}
	if err := p.state.Put(ctx, s3controlNamespace, s3controlAccessPointKey(ap.AccountID, ap.Region, ap.Name), raw); err != nil {
		return fmt.Errorf("put access point: %w", err)
	}
	return nil
}

// lockAccessPoint takes the lock every read-check-write of one access point holds.
func (p *S3ControlPlugin) lockAccessPoint(account, region, name string) func() {
	return p.locks.lock(account+"/"+region, name)
}

// mustAccessPoint returns the access point or the NoSuchAccessPoint refusal.
func (p *S3ControlPlugin) mustAccessPoint(ctx context.Context, account, region, name string) (*S3AccessPoint, error) {
	ap, err := p.loadAccessPoint(ctx, account, region, name)
	if err != nil {
		return nil, err
	}
	if ap == nil {
		return nil, s3controlNoSuchAccessPoint()
	}
	return ap, nil
}

// s3controlCreateAccessPointRequest is CreateAccessPoint's body. Scope applies only to an access
// point attached to a directory bucket, which substrate does not model, and is not read.
type s3controlCreateAccessPointRequest struct {
	XMLName          xml.Name `xml:"CreateAccessPointRequest"`
	Bucket           string   `xml:"Bucket"`
	BucketAccountID  string   `xml:"BucketAccountId"`
	VpcConfiguration *struct {
		VpcID string `xml:"VpcId"`
	} `xml:"VpcConfiguration"`
	PublicAccessBlockConfiguration *s3controlPublicAccessBlock `xml:"PublicAccessBlockConfiguration"`
	Tags                           []s3Tag                     `xml:"Tags>Tag"`
}

// createAccessPoint handles CreateAccessPoint: 200 with the access point's ARN and alias.
//
// The bucket must exist, in the request's Region, and be owned by BucketAccountId, or by the
// calling account when that is omitted ("For same account access point when your bucket and access
// point belong to the same account owner, the BucketAccountId is not required").
//
// An access point created without PublicAccessBlockConfiguration has all four settings on: "By
// default, new buckets, access points, and objects don't allow public access", and GetAccessPoint
// on such an access point reports four true values (S3 User Guide, View details for your access
// point). One created with the element records each member it omits as false, as
// PutPublicAccessBlock does.
func (p *S3ControlPlugin) createAccessPoint(reqCtx *RequestContext, req *AWSRequest, account, name string) (*AWSResponse, error) {
	if !s3controlValidAccessPointName(name) {
		return nil, &AWSError{Code: "InvalidAccessPoint",
			Message: "The access point name must be 3 to 50 lowercase letters, digits or hyphens, " +
				"beginning and ending with a letter or digit", HTTPStatus: http.StatusBadRequest}
	}
	var in s3controlCreateAccessPointRequest
	if err := xml.Unmarshal(req.Body, &in); err != nil || in.Bucket == "" {
		return nil, s3controlMalformedXML()
	}
	if in.BucketAccountID != "" && !isAWSAccountID(in.BucketAccountID) {
		return nil, &AWSError{Code: "InvalidRequest",
			Message: "BucketAccountId must be a 12-digit AWS account ID", HTTPStatus: http.StatusBadRequest}
	}
	if in.VpcConfiguration != nil && in.VpcConfiguration.VpcID == "" {
		return nil, s3controlMalformedXML()
	}
	tags, tagErr := s3CheckTagSet(in.Tags, s3MaxBucketTags, "Access point")
	if tagErr != nil {
		return nil, tagErr
	}

	ctx := context.Background()
	region := reqCtx.Region
	defer p.lockAccessPoint(account, region, name)()

	existing, err := p.loadAccessPoint(ctx, account, region, name)
	if err != nil {
		return nil, fmt.Errorf("s3control CreateAccessPoint: %w", err)
	}
	if existing != nil {
		return nil, &AWSError{Code: "AccessPointAlreadyOwnedByYou",
			Message:    "Your previous request to create the named accesspoint succeeded and you already own it.",
			HTTPStatus: http.StatusConflict}
	}

	bucketAccount, awsErr, err := p.accessPointBucketOwner(ctx, in.Bucket, region, account, in.BucketAccountID)
	if err != nil {
		return nil, fmt.Errorf("s3control CreateAccessPoint: %w", err)
	}
	if awsErr != nil {
		return nil, awsErr
	}

	pab := S3PublicAccessBlockConfiguration{
		BlockPublicAcls: true, IgnorePublicAcls: true, BlockPublicPolicy: true, RestrictPublicBuckets: true,
	}
	if in.PublicAccessBlockConfiguration != nil {
		pab = S3PublicAccessBlockConfiguration{
			BlockPublicAcls:       in.PublicAccessBlockConfiguration.BlockPublicAcls,
			IgnorePublicAcls:      in.PublicAccessBlockConfiguration.IgnorePublicAcls,
			BlockPublicPolicy:     in.PublicAccessBlockConfiguration.BlockPublicPolicy,
			RestrictPublicBuckets: in.PublicAccessBlockConfiguration.RestrictPublicBuckets,
		}
	}
	ap := &S3AccessPoint{
		Name:              name,
		Bucket:            in.Bucket,
		BucketAccountID:   bucketAccount,
		AccountID:         account,
		Region:            region,
		Alias:             s3controlMintAlias(reqCtx.IDs, name),
		PublicAccessBlock: pab,
		CreationDate:      p.tc.Now().UTC(),
	}
	if in.VpcConfiguration != nil {
		ap.VpcID = in.VpcConfiguration.VpcID
	}
	if len(tags) > 0 {
		ap.Tags = tags
	}
	if err := p.saveAccessPoint(ctx, ap); err != nil {
		return nil, fmt.Errorf("s3control CreateAccessPoint: %w", err)
	}

	type result struct {
		XMLName        xml.Name `xml:"CreateAccessPointResult"`
		AccessPointArn string   `xml:"AccessPointArn"`
		Alias          string   `xml:"Alias"`
	}
	return s3controlXMLResponse(http.StatusOK, result{
		AccessPointArn: s3controlAccessPointARN(region, account, name),
		Alias:          ap.Alias,
	})
}

// accessPointBucketOwner checks the bucket an access point is being attached to and returns the
// account that owns it: the bucket must exist, be in region, and be owned by bucketAccountID or,
// when that is empty, by account. A bucket whose record names no owner is taken to be owned by the
// expected account. The *AWSError is the refusal; the error is a state failure.
func (p *S3ControlPlugin) accessPointBucketOwner(ctx context.Context, bucket, region, account,
	bucketAccountID string) (string, *AWSError, error) {
	raw, err := p.state.Get(ctx, s3Namespace, "bucket:"+bucket)
	if err != nil {
		return "", nil, fmt.Errorf("get bucket: %w", err)
	}
	if raw == nil {
		return "", &AWSError{Code: "NoSuchBucket", Message: "The specified bucket does not exist.",
			HTTPStatus: http.StatusNotFound}, nil
	}
	var b S3Bucket
	if err := json.Unmarshal(raw, &b); err != nil {
		return "", nil, fmt.Errorf("unmarshal bucket: %w", err)
	}
	if b.Region != "" && b.Region != region {
		return "", &AWSError{Code: "InvalidRequest",
			Message:    "Amazon S3 AccessPoint can only be created for bucket in the same region",
			HTTPStatus: http.StatusBadRequest}, nil
	}
	expected := account
	if bucketAccountID != "" {
		expected = bucketAccountID
	}
	if b.AccountID != "" && b.AccountID != expected {
		return "", s3controlAccessDenied(), nil
	}
	return expected, nil, nil
}

// s3controlAccessPointEndpoints are the endpoints GetAccessPoint reports for an access point in
// region, in the order the S3 User Guide's example shows them ("View details for your access point
// for general purpose buckets").
func s3controlAccessPointEndpoints(region string) []s3controlEndpointEntry {
	return []s3controlEndpointEntry{
		{Key: "ipv4", Value: "s3-accesspoint." + region + ".amazonaws.com"},
		{Key: "fips", Value: "s3-accesspoint-fips." + region + ".amazonaws.com"},
		{Key: "fips_dualstack", Value: "s3-accesspoint-fips.dualstack." + region + ".amazonaws.com"},
		{Key: "dualstack", Value: "s3-accesspoint.dualstack." + region + ".amazonaws.com"},
	}
}

// s3controlVpcWire is an access point's VpcConfiguration element, nil for an Internet one.
func s3controlVpcWire(ap *S3AccessPoint) *s3controlVpcConfiguration {
	if ap.VpcID == "" {
		return nil
	}
	return &s3controlVpcConfiguration{VpcID: ap.VpcID}
}

// getAccessPoint handles GetAccessPoint.
func (p *S3ControlPlugin) getAccessPoint(reqCtx *RequestContext, account, name string) (*AWSResponse, error) {
	ap, err := p.mustAccessPoint(context.Background(), account, reqCtx.Region, name)
	if err != nil {
		return nil, err
	}
	return s3controlXMLResponse(http.StatusOK, s3controlGetAccessPointResult{
		Name:                           ap.Name,
		Bucket:                         ap.Bucket,
		NetworkOrigin:                  ap.networkOrigin(),
		VpcConfiguration:               s3controlVpcWire(ap),
		PublicAccessBlockConfiguration: s3controlPABWire(ap.PublicAccessBlock),
		CreationDate:                   ap.CreationDate.UTC().Format(time.RFC3339),
		Alias:                          ap.Alias,
		AccessPointArn:                 s3controlAccessPointARN(ap.Region, ap.AccountID, ap.Name),
		Endpoints:                      s3controlAccessPointEndpoints(ap.Region),
		BucketAccountID:                ap.BucketAccountID,
	})
}

// deleteAccessPoint handles DeleteAccessPoint: 200 with no body. The access point's policy and tags
// live on its record and go with it.
func (p *S3ControlPlugin) deleteAccessPoint(reqCtx *RequestContext, account, name string) (*AWSResponse, error) {
	ctx := context.Background()
	defer p.lockAccessPoint(account, reqCtx.Region, name)()
	if _, err := p.mustAccessPoint(ctx, account, reqCtx.Region, name); err != nil {
		return nil, err
	}
	if err := p.state.Delete(ctx, s3controlNamespace, s3controlAccessPointKey(account, reqCtx.Region, name)); err != nil {
		return nil, fmt.Errorf("s3control DeleteAccessPoint: %w", err)
	}
	return s3controlEmptyResponse(http.StatusOK), nil
}

// s3controlDefaultMaxResults is ListAccessPoints' page size when the request names none: "You can
// retrieve up to 1,000 access points per call" (API_control_ListAccessPoints), which is also the
// MaxResults shape's maximum.
const s3controlDefaultMaxResults = 1000

// listAccessPoints handles ListAccessPoints: the account's access points in the request's Region,
// optionally only those attached to the bucket query parameter, in name order, paged by a cursor
// on the name ([page]). An unreadable nextToken or maxResults is InvalidArgument at 400, S3's code
// for an invalid argument; the messages are substrate's own.
//
// The listing "Returns only access points attached to S3 buckets by default. To return all access
// points specify DataSourceType as ALL." Every access point substrate models is attached to a
// bucket, so ALL lists the same ones, and any other dataSourceType, or any dataSourceId, names a
// data source (an FSx volume, an AWS Backup recovery point) substrate does not model and lists
// nothing.
func (p *S3ControlPlugin) listAccessPoints(reqCtx *RequestContext, req *AWSRequest, account string) (*AWSResponse, error) {
	size := s3controlDefaultMaxResults
	if raw := req.Params["maxResults"]; raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 || n > s3controlDefaultMaxResults {
			return nil, &AWSError{Code: "InvalidArgument",
				Message: "maxResults must be an integer from 0 to 1000", HTTPStatus: http.StatusBadRequest}
		}
		if n > 0 {
			size = n
		}
	}
	bucket := req.Params["bucket"]
	pr := pageRequest{
		Op:     "ListAccessPoints",
		Filter: map[string][]string{"bucket": {bucket}},
		Token:  req.Params["nextToken"],
		Size:   size,
	}
	if err := pr.validate(); err != nil {
		return nil, &AWSError{Code: "InvalidArgument", Message: "The nextToken provided is not valid",
			HTTPStatus: http.StatusBadRequest}
	}

	ctx := context.Background()
	var aps []S3AccessPoint
	if dst := req.Params["dataSourceType"]; req.Params["dataSourceId"] == "" && (dst == "" || dst == "ALL") {
		prefix := s3controlAccessPointKey(account, reqCtx.Region, "")
		keys, err := p.state.List(ctx, s3controlNamespace, prefix)
		if err != nil {
			return nil, fmt.Errorf("s3control ListAccessPoints list: %w", err)
		}
		for _, key := range keys {
			ap, err := p.loadAccessPoint(ctx, account, reqCtx.Region, strings.TrimPrefix(key, prefix))
			if err != nil {
				return nil, fmt.Errorf("s3control ListAccessPoints: %w", err)
			}
			if ap == nil || (bucket != "" && ap.Bucket != bucket) {
				continue
			}
			aps = append(aps, *ap)
		}
	}
	res, err := page(aps, func(ap S3AccessPoint) cursorKey { return cursorKey{Sort: ap.Name} }, pr)
	if err != nil {
		return nil, &AWSError{Code: "InvalidArgument", Message: "The nextToken provided is not valid",
			HTTPStatus: http.StatusBadRequest}
	}
	out := s3controlListAccessPointsResult{NextToken: res.Next}
	for i := range res.Items {
		ap := &res.Items[i]
		out.AccessPointList = append(out.AccessPointList, s3controlAccessPointSummary{
			Name:             ap.Name,
			NetworkOrigin:    ap.networkOrigin(),
			VpcConfiguration: s3controlVpcWire(ap),
			Bucket:           ap.Bucket,
			AccessPointArn:   s3controlAccessPointARN(ap.Region, ap.AccountID, ap.Name),
			Alias:            ap.Alias,
			BucketAccountID:  ap.BucketAccountID,
		})
	}
	return s3controlXMLResponse(http.StatusOK, out)
}

// putAccessPointPolicy handles PutAccessPointPolicy: 200 with no body.
//
// A policy that is not JSON is MalformedPolicy at 400, S3's code for a policy document it cannot
// read; the message is substrate's own. A public policy is refused with S3's Block Public Access
// AccessDenied ([s3AccessDeniedResponse]) when any setting in force blocks it: the access point's
// own BlockPublicPolicy, the owning account's, or the attached bucket's when the bucket is the
// same account's ("Setting this option to TRUE for a bucket also causes Amazon S3 to reject calls
// to PutAccessPointPolicy for all of the bucket's same-account access points if the specified
// policy allows public access", S3 User Guide, Blocking public access). Nothing is stored then.
func (p *S3ControlPlugin) putAccessPointPolicy(reqCtx *RequestContext, req *AWSRequest, account, name string) (*AWSResponse, error) {
	var in struct {
		XMLName xml.Name `xml:"PutAccessPointPolicyRequest"`
		Policy  string   `xml:"Policy"`
	}
	if err := xml.Unmarshal(req.Body, &in); err != nil || in.Policy == "" {
		return nil, s3controlMalformedXML()
	}
	if !json.Valid([]byte(in.Policy)) {
		return nil, &AWSError{Code: "MalformedPolicy", Message: "Access point policy must be valid JSON.",
			HTTPStatus: http.StatusBadRequest}
	}

	ctx := context.Background()
	defer p.lockAccessPoint(account, reqCtx.Region, name)()
	ap, err := p.mustAccessPoint(ctx, account, reqCtx.Region, name)
	if err != nil {
		return nil, err
	}
	if s3AccessPointPolicyIsPublic(ap, []byte(in.Policy)) {
		blocked, err := p.accessPointBlocksPublicPolicy(ctx, ap)
		if err != nil {
			return nil, fmt.Errorf("s3control PutAccessPointPolicy: %w", err)
		}
		if blocked {
			return nil, s3controlAccessDenied()
		}
	}
	ap.Policy = in.Policy
	if err := p.saveAccessPoint(ctx, ap); err != nil {
		return nil, fmt.Errorf("s3control PutAccessPointPolicy: %w", err)
	}
	return s3controlEmptyResponse(http.StatusOK), nil
}

// accessPointBlocksPublicPolicy reports whether a setting in force for ap blocks a public access
// point policy; see [S3ControlPlugin.putAccessPointPolicy].
func (p *S3ControlPlugin) accessPointBlocksPublicPolicy(ctx context.Context, ap *S3AccessPoint) (bool, error) {
	cfgs := []*S3PublicAccessBlockConfiguration{&ap.PublicAccessBlock}
	accountCfg, err := s3LoadAccountPublicAccessBlock(ctx, p.state, ap.AccountID)
	if err != nil {
		return false, err
	}
	cfgs = append(cfgs, accountCfg)
	if ap.BucketAccountID == ap.AccountID {
		bucketCfg, err := s3LoadBucketPublicAccessBlock(ctx, p.state, ap.Bucket)
		if err != nil {
			return false, err
		}
		cfgs = append(cfgs, bucketCfg)
	}
	eff := s3MostRestrictivePublicAccessBlock(cfgs...)
	return eff != nil && eff.BlockPublicPolicy, nil
}

// getAccessPointPolicy handles GetAccessPointPolicy.
func (p *S3ControlPlugin) getAccessPointPolicy(reqCtx *RequestContext, account, name string) (*AWSResponse, error) {
	ap, err := p.mustAccessPoint(context.Background(), account, reqCtx.Region, name)
	if err != nil {
		return nil, err
	}
	if ap.Policy == "" {
		return nil, s3controlNoSuchAccessPointPolicy()
	}
	type result struct {
		XMLName xml.Name `xml:"GetAccessPointPolicyResult"`
		Policy  string   `xml:"Policy"`
	}
	return s3controlXMLResponse(http.StatusOK, result{Policy: ap.Policy})
}

// deleteAccessPointPolicy handles DeleteAccessPointPolicy: 200 with no body, whether or not the
// access point had a policy.
func (p *S3ControlPlugin) deleteAccessPointPolicy(reqCtx *RequestContext, account, name string) (*AWSResponse, error) {
	ctx := context.Background()
	defer p.lockAccessPoint(account, reqCtx.Region, name)()
	ap, err := p.mustAccessPoint(ctx, account, reqCtx.Region, name)
	if err != nil {
		return nil, err
	}
	if ap.Policy != "" {
		ap.Policy = ""
		if err := p.saveAccessPoint(ctx, ap); err != nil {
			return nil, fmt.Errorf("s3control DeleteAccessPointPolicy: %w", err)
		}
	}
	return s3controlEmptyResponse(http.StatusOK), nil
}

// getAccessPointPolicyStatus handles GetAccessPointPolicyStatus: whether the access point's policy
// is public, by [s3AccessPointPolicyIsPublic]. An access point with no policy has no status to
// report and answers NoSuchAccessPointPolicy, as GetAccessPointPolicy does.
func (p *S3ControlPlugin) getAccessPointPolicyStatus(reqCtx *RequestContext, account, name string) (*AWSResponse, error) {
	ap, err := p.mustAccessPoint(context.Background(), account, reqCtx.Region, name)
	if err != nil {
		return nil, err
	}
	if ap.Policy == "" {
		return nil, s3controlNoSuchAccessPointPolicy()
	}
	type result struct {
		XMLName  xml.Name `xml:"GetAccessPointPolicyStatusResult"`
		IsPublic bool     `xml:"PolicyStatus>IsPublic"`
	}
	return s3controlXMLResponse(http.StatusOK, result{IsPublic: s3AccessPointPolicyIsPublic(ap, []byte(ap.Policy))})
}

// s3AccessPointPolicyIsPublic reports whether policy, attached to ap, is public. The rules are a
// bucket policy's ([s3PolicyIsPublic]) "except in the following situations: An access point that
// has a VPC network origin is always considered non-public, regardless of the contents of its
// access point policy. An access point policy that grants access to a set of access points using
// s3:DataAccessPointArn is considered public" (S3 User Guide, Blocking public access → Access
// points). So s3:DataAccessPointArn is held to the plain fixed-value rule here, without the
// wildcard a bucket policy may carry in it.
func s3AccessPointPolicyIsPublic(ap *S3AccessPoint, policy []byte) bool {
	if ap.networkOrigin() == "VPC" {
		return false
	}
	var doc PolicyDocument
	if err := json.Unmarshal(policy, &doc); err != nil {
		return false
	}
	for i := range doc.Statement {
		if policyStatementIsPublicPinnedBy(&doc.Statement[i], s3PolicyQualifyingConditionKeys,
			s3AccessPointConditionPinsAccess) {
			return true
		}
	}
	return false
}

// s3AccessPointConditionPinsAccess is [s3ConditionPinsAccess] for an access point policy: the same
// rule, except that an s3:DataAccessPointArn value must be fixed in full.
func s3AccessPointConditionPinsAccess(key string, values []string) bool {
	if strings.EqualFold(key, "s3:DataAccessPointArn") {
		if len(values) == 0 {
			return false
		}
		for _, v := range values {
			if !s3ValueIsFixed(v) {
				return false
			}
		}
		return true
	}
	return s3ConditionPinsAccess(key, values)
}
