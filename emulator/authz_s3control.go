package emulator

import (
	"context"
	"encoding/json"
	"encoding/xml"
)

// S3 Control's authorization (#1717). Its operations authorize under the s3 service prefix, as
// the Service Authorization Reference's Amazon S3 page lists them: there is no s3control: IAM
// service, so a policy granting s3control:* grants nothing. Most take their own name
// (s3:CreateAccessPoint, s3:PutAccessPointPolicy, s3:TagResource, ...); the account-level Block
// Public Access operations do not, and are renamed in [s3controlOperationActions].

// s3controlOperationActions are the S3 Control operations whose s3: action is not their own name,
// for the plugin's [iamServices] entry. They are the account-level Block Public Access operations,
// per the S3 User Guide's "Blocking public access to your Amazon S3 storage" permissions table:
// "GET account settings: s3:GetAccountPublicAccessBlock", and "PUT account settings" and "DELETE
// account settings" both "s3:PutAccountPublicAccessBlock". The bucket-level pair is
// s3:GetBucketPublicAccessBlock and s3:PutBucketPublicAccessBlock, and there is no
// s3:DeleteAccountPublicAccessBlock action.
var s3controlOperationActions = map[string][]string{
	"GetPublicAccessBlock":    {"GetAccountPublicAccessBlock"},
	"PutPublicAccessBlock":    {"PutAccountPublicAccessBlock"},
	"DeletePublicAccessBlock": {"PutAccountPublicAccessBlock"},
}

// s3controlAuthzTarget parses an S3 Control request into its operation and the access point
// name or tagging ARN it names.
func s3controlAuthzTarget(req *AWSRequest) (op, target string) {
	return parseS3ControlOperation(requestMethod(req), req.Path)
}

// s3controlAuthzResourceARN returns the resource an S3 Control request names: the access point's
// ARN for an access point operation, the ARN in the path for a tagging operation, and "*" for the
// account-level Block Public Access operations and ListAccessPoints, for which the Service
// Authorization Reference lists no resource type.
func s3controlAuthzResourceARN(req *AWSRequest, region, acct string) string {
	op, target := s3controlAuthzTarget(req)
	switch op {
	case "CreateAccessPoint", "GetAccessPoint", "DeleteAccessPoint", "PutAccessPointPolicy",
		"GetAccessPointPolicy", "DeleteAccessPointPolicy", "GetAccessPointPolicyStatus":
		return s3controlAccessPointARN(region, acct, target)
	case "TagResource", "UntagResource", "ListTagsForResource":
		if target != "" {
			return target
		}
	}
	return "*"
}

// s3controlAuthzResourceTags returns the tags of the resource an S3 Control request names, for
// aws:ResourceTag conditions: an access point's, or a general purpose bucket's for a tagging
// operation naming one. A resource that does not exist, or a request naming none, has no tags.
func s3controlAuthzResourceTags(state StateManager, req *AWSRequest, region, acct string) map[string]string {
	ctx := context.Background()
	op, target := s3controlAuthzTarget(req)
	switch op {
	case "CreateAccessPoint", "ListAccessPoints", "GetPublicAccessBlock", "PutPublicAccessBlock",
		"DeletePublicAccessBlock", "":
		return nil
	case "TagResource", "UntagResource", "ListTagsForResource":
		t, awsErr := s3controlResolveTagARN(acct, target)
		if awsErr != nil {
			return nil
		}
		if t.bucket != "" {
			raw, err := state.Get(ctx, s3Namespace, "bucket:"+t.bucket)
			if err != nil || raw == nil {
				return nil
			}
			var b S3Bucket
			if err := json.Unmarshal(raw, &b); err != nil {
				return nil
			}
			return b.Tags
		}
		region, target = t.region, t.name
	}
	raw, err := state.Get(ctx, s3controlNamespace, s3controlAccessPointKey(acct, region, target))
	if err != nil || raw == nil {
		return nil
	}
	var ap S3AccessPoint
	if err := json.Unmarshal(raw, &ap); err != nil {
		return nil
	}
	return ap.Tags
}

// s3controlAuthzRequestTags returns the tags an S3 Control request names, for aws:RequestTag and
// aws:TagKeys conditions: TagResource's and CreateAccessPoint's Tags, and UntagResource's tagKeys
// with an empty value, as the ELB reader records RemoveTags' keys ([elbAuthzRequestTags]). A body
// that does not parse carries none here, and the handler refuses it as MalformedXML before
// anything is written.
func s3controlAuthzRequestTags(req *AWSRequest) map[string]string {
	op, _ := s3controlAuthzTarget(req)
	out := map[string]string{}
	switch op {
	case "TagResource", "CreateAccessPoint":
		var body struct {
			Tags []s3Tag `xml:"Tags>Tag"`
		}
		if err := xml.Unmarshal(req.Body, &body); err != nil {
			return nil
		}
		for _, t := range body.Tags {
			out[t.Key] = t.Value
		}
	case "UntagResource":
		keys := req.MultiValueParams["tagKeys"]
		if len(keys) == 0 {
			if k := req.Params["tagKeys"]; k != "" {
				keys = []string{k}
			}
		}
		for _, k := range keys {
			out[k] = ""
		}
	}
	return out
}
