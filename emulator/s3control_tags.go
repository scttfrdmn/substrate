package emulator

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
)

// S3 Control's tagging operations (#1717): TagResource (POST, 204), UntagResource (DELETE, 204)
// and ListTagsForResource (GET, 200) at /v20180820/tags/{resourceArn+}.
//
// Two of the resources the operations tag are modeled: an access point
// (arn:aws:s3:{region}:{account}:accesspoint/{name}), whose tags live on its record, and a general
// purpose bucket (arn:aws:s3:::{bucket}, the form the S3 User Guide's "Adding a tag to a bucket"
// passes), whose tags are the bucket record's own, so PutBucketTagging and GetBucketTagging see
// what TagResource writes. A bucket's tags are written through the S3 plugin's [resourceTagger],
// under the lock its own tag operations hold. Directory buckets, Storage Lens groups and S3 Access
// Grants resources are not modeled; an ARN naming one is InvalidRequest at 400, with substrate's
// own message.
//
// The limits are S3's tag rules ([s3CheckTagSet]): "You can add up to 50 AWS resource tags for each
// S3 resource" (API_control_TagResource), each key 1 to 128 characters and each value up to 256,
// and no key with the reserved aws: prefix; a set breaking one is InvalidTag at 400.

// s3controlTagTarget is the resource a tagging ARN names.
type s3controlTagTarget struct {
	// bucket is set for a general purpose bucket.
	bucket string
	// region and name are set for an access point.
	region, name string
}

// s3controlResolveTagARN resolves arn to the resource it names, refusing one this plugin does not
// tag and an access point ARN naming an account other than account.
func s3controlResolveTagARN(account, arn string) (s3controlTagTarget, *AWSError) {
	unsupported := &AWSError{Code: "InvalidRequest",
		Message:    "The resource ARN must name an access point or a general purpose bucket",
		HTTPStatus: http.StatusBadRequest}
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[0] != "arn" || parts[1] == "" || parts[2] != "s3" {
		return s3controlTagTarget{}, unsupported
	}
	region, owner, resource := parts[3], parts[4], parts[5]
	if region == "" && owner == "" {
		if resource == "" || strings.Contains(resource, "/") {
			return s3controlTagTarget{}, unsupported
		}
		return s3controlTagTarget{bucket: resource}, nil
	}
	name, ok := strings.CutPrefix(resource, "accesspoint/")
	if !ok || name == "" || strings.Contains(name, "/") || region == "" || owner == "" {
		return s3controlTagTarget{}, unsupported
	}
	if owner != account {
		return s3controlTagTarget{}, s3controlAccessDenied()
	}
	return s3controlTagTarget{region: region, name: name}, nil
}

// s3controlTagResourceRequest is TagResource's body.
type s3controlTagResourceRequest struct {
	XMLName xml.Name `xml:"TagResourceRequest"`
	Tags    []s3Tag  `xml:"Tags>Tag"`
}

// tagResource handles TagResource: the tags are merged into the resource's, a key it already has
// taking the new value.
func (p *S3ControlPlugin) tagResource(reqCtx *RequestContext, req *AWSRequest, account, arn string) (*AWSResponse, error) {
	target, awsErr := s3controlResolveTagARN(account, arn)
	if awsErr != nil {
		return nil, awsErr
	}
	var in s3controlTagResourceRequest
	if err := xml.Unmarshal(req.Body, &in); err != nil {
		return nil, s3controlMalformedXML()
	}
	add, tagErr := s3CheckTagSet(in.Tags, s3MaxBucketTags, "Resource")
	if tagErr != nil {
		return nil, tagErr
	}
	if err := p.applyTags(reqCtx, account, arn, target, add, nil); err != nil {
		return nil, err
	}
	return s3controlEmptyResponse(http.StatusNoContent), nil
}

// untagResource handles UntagResource: the keys named by the repeated tagKeys query parameter are
// removed, and a key the resource does not carry is ignored. A key with the reserved aws: prefix
// may not be removed ([s3TagKeyRefusal]).
func (p *S3ControlPlugin) untagResource(reqCtx *RequestContext, req *AWSRequest, account, arn string) (*AWSResponse, error) {
	target, awsErr := s3controlResolveTagARN(account, arn)
	if awsErr != nil {
		return nil, awsErr
	}
	keys := req.MultiValueParams["tagKeys"]
	if len(keys) == 0 {
		if k, ok := req.Params["tagKeys"]; ok && k != "" {
			keys = []string{k}
		}
	}
	if refusal := s3TagKeyRefusal(nil, keys); refusal != nil {
		return nil, refusal
	}
	if err := p.applyTags(reqCtx, account, arn, target, nil, keys); err != nil {
		return nil, err
	}
	return s3controlEmptyResponse(http.StatusNoContent), nil
}

// applyTags merges add and remove into target's tags, holding the resource to 50 tags a caller set;
// reserved aws: keys, which only CloudFormation's stamp writes, do not count.
func (p *S3ControlPlugin) applyTags(reqCtx *RequestContext, account, arn string, target s3controlTagTarget,
	add map[string]string, remove []string) error {
	if target.bucket != "" {
		return p.applyBucketTags(reqCtx, account, arn, target.bucket, add, remove)
	}
	ctx := context.Background()
	defer p.lockAccessPoint(account, target.region, target.name)()
	ap, err := p.mustAccessPoint(ctx, account, target.region, target.name)
	if err != nil {
		return err
	}
	merged := mergeStringMap(ap.Tags, add, remove)
	user := 0
	for k := range merged {
		if !taggingReservedKey(k) {
			user++
		}
	}
	if user > s3MaxBucketTags {
		return s3InvalidTag(fmt.Sprintf("Resource tags cannot be greater than %d", s3MaxBucketTags))
	}
	if len(merged) == 0 {
		merged = nil
	}
	ap.Tags = merged
	if err := p.saveAccessPoint(ctx, ap); err != nil {
		return fmt.Errorf("s3control tag access point: %w", err)
	}
	return nil
}

// applyBucketTags writes a general purpose bucket's tags through the S3 plugin. The bucket must be
// the account's: one whose record names another owner is AccessDenied, as any cross-account S3
// Control call is.
func (p *S3ControlPlugin) applyBucketTags(reqCtx *RequestContext, account, arn, bucket string,
	add map[string]string, remove []string) error {
	if awsErr, err := p.checkBucketOwner(context.Background(), account, bucket); err != nil {
		return err
	} else if awsErr != nil {
		return awsErr
	}
	tagger, ok := p.registry.resourceTagger(s3Namespace)
	if !ok {
		return fmt.Errorf("s3control tag bucket: no S3 plugin is registered")
	}
	err := tagger.tagResourceByARN(reqCtx, arn, add, remove, enforceTagQuota)
	var quota *taggingQuotaError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &quota):
		return quota.awsErr
	case errors.Is(err, errTagResourceNotFound):
		return s3controlNoSuchBucket()
	default:
		return fmt.Errorf("s3control tag bucket: %w", err)
	}
}

// checkBucketOwner returns NoSuchBucket for a bucket with no record and AccessDenied for one owned
// by an account other than account. A record naming no owner is taken to be the caller's.
func (p *S3ControlPlugin) checkBucketOwner(ctx context.Context, account, bucket string) (*AWSError, error) {
	raw, err := p.state.Get(ctx, s3Namespace, "bucket:"+bucket)
	if err != nil {
		return nil, fmt.Errorf("get bucket: %w", err)
	}
	if raw == nil {
		return s3controlNoSuchBucket(), nil
	}
	var b S3Bucket
	if err := json.Unmarshal(raw, &b); err != nil {
		return nil, fmt.Errorf("unmarshal bucket: %w", err)
	}
	if b.AccountID != "" && b.AccountID != account {
		return s3controlAccessDenied(), nil
	}
	return nil, nil
}

// s3controlNoSuchBucket is S3's NoSuchBucket, 404, with S3's own message.
func s3controlNoSuchBucket() *AWSError {
	return &AWSError{Code: "NoSuchBucket", Message: "The specified bucket does not exist.", HTTPStatus: http.StatusNotFound}
}

// listTagsForResource handles ListTagsForResource: the resource's tags in key order. A bucket's
// reserved aws: tags, which CloudFormation stamps, are reported with the rest, as GetBucketTagging
// reports them.
func (p *S3ControlPlugin) listTagsForResource(_ *RequestContext, account, arn string) (*AWSResponse, error) {
	target, awsErr := s3controlResolveTagARN(account, arn)
	if awsErr != nil {
		return nil, awsErr
	}
	ctx := context.Background()
	var tags map[string]string
	if target.bucket != "" {
		if awsErr, err := p.checkBucketOwner(ctx, account, target.bucket); err != nil {
			return nil, fmt.Errorf("s3control ListTagsForResource: %w", err)
		} else if awsErr != nil {
			return nil, awsErr
		}
		raw, err := p.state.Get(ctx, s3Namespace, "bucket:"+target.bucket)
		if err != nil {
			return nil, fmt.Errorf("s3control ListTagsForResource: %w", err)
		}
		var b S3Bucket
		if err := json.Unmarshal(raw, &b); err != nil {
			return nil, fmt.Errorf("s3control ListTagsForResource: %w", err)
		}
		tags = b.Tags
	} else {
		ap, err := p.mustAccessPoint(ctx, account, target.region, target.name)
		if err != nil {
			return nil, err
		}
		tags = ap.Tags
	}
	type result struct {
		XMLName xml.Name       `xml:"ListTagsForResourceResult"`
		Tags    []s3controlTag `xml:"Tags>Tag"`
	}
	out := result{Tags: []s3controlTag{}}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		out.Tags = append(out.Tags, s3controlTag{Key: k, Value: tags[k]})
	}
	return s3controlXMLResponse(http.StatusOK, out)
}
