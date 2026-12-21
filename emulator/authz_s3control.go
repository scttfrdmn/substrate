package emulator

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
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

// s3controlAccessPointConditionOps are the operations whose rows in the Service Authorization
// Reference's Amazon S3 page list the access point condition keys s3:AccessPointNetworkOrigin,
// s3:DataAccessPointAccount and s3:DataAccessPointArn. PutAccessPointPolicy's, ListAccessPoints'
// and the tagging operations' rows list none of the three, so none is reported for them.
var s3controlAccessPointConditionOps = map[string]bool{
	"CreateAccessPoint": true, "GetAccessPoint": true, "DeleteAccessPoint": true,
	"GetAccessPointPolicy": true, "GetAccessPointPolicyStatus": true, "DeleteAccessPointPolicy": true,
}

// s3controlAuthzResource returns the one resource an S3 Control request names, with what
// authorization reads off it: its tags, for aws:ResourceTag conditions, and for an access point
// operation the access point condition keys ([s3controlAccessPointConditions]).
//
// The tags are an access point's, or a general purpose bucket's for a tagging operation naming one.
// A resource that does not exist, or a request naming none, has no tags. A record that cannot be
// read sets ReadErr, so a Deny conditioned on a tag or on the network origin is not decided against
// a record substrate could not read.
func s3controlAuthzResource(state StateManager, req *AWSRequest, region, acct string) authzResource {
	res := authzResource{ARN: s3controlAuthzResourceARN(req, region, acct)}
	ctx := context.Background()
	op, target := s3controlAuthzTarget(req)
	switch op {
	case "CreateAccessPoint":
		res.Context = s3controlAccessPointConditions(region, acct, target, s3controlCreateNetworkOrigin(req))
		return res
	case "TagResource", "UntagResource", "ListTagsForResource":
		t, awsErr := s3controlResolveTagARN(acct, target)
		if awsErr != nil {
			return res
		}
		if t.bucket != "" {
			raw, err := state.Get(ctx, s3Namespace, "bucket:"+t.bucket)
			if err != nil {
				res.ReadErr = fmt.Errorf("get bucket: %w", err)
				return res
			}
			if raw == nil {
				return res
			}
			var b S3Bucket
			if err := json.Unmarshal(raw, &b); err != nil {
				res.ReadErr = fmt.Errorf("unmarshal bucket: %w", err)
				return res
			}
			res.Tags = b.Tags
			return res
		}
		region, target = t.region, t.name
	case "GetAccessPoint", "DeleteAccessPoint", "PutAccessPointPolicy", "GetAccessPointPolicy",
		"DeleteAccessPointPolicy", "GetAccessPointPolicyStatus":
	default:
		return res
	}
	raw, err := state.Get(ctx, s3controlNamespace, s3controlAccessPointKey(acct, region, target))
	if err != nil {
		res.ReadErr = fmt.Errorf("get access point: %w", err)
		return res
	}
	origin := ""
	if raw != nil {
		var ap S3AccessPoint
		if err := json.Unmarshal(raw, &ap); err != nil {
			res.ReadErr = fmt.Errorf("unmarshal access point: %w", err)
			return res
		}
		res.Tags = ap.Tags
		origin = ap.networkOrigin()
	}
	if s3controlAccessPointConditionOps[op] {
		res.Context = s3controlAccessPointConditions(region, acct, target, origin)
	}
	return res
}

// s3controlAccessPointConditions returns the access point condition keys for the access point
// account owns in region under name. The S3 User Guide (Configuring IAM policies for using access
// points, Condition keys) describes each: s3:DataAccessPointArn matches "an access point ARN",
// s3:DataAccessPointAccount "the account ID of the owner of an access point", and
// s3:AccessPointNetworkOrigin "the network origin, either Internet or VPC". origin is "" when the
// access point does not exist, and the key is then absent, as a key the request cannot supply is.
func s3controlAccessPointConditions(region, account, name, origin string) map[string]string {
	out := map[string]string{
		"s3:DataAccessPointArn":     s3controlAccessPointARN(region, account, name),
		"s3:DataAccessPointAccount": account,
	}
	if origin != "" {
		out["s3:AccessPointNetworkOrigin"] = origin
	}
	return out
}

// s3controlCreateNetworkOrigin returns the network origin a CreateAccessPoint body asks for: VPC
// with a VpcConfiguration naming a VPC, Internet without one, as [S3AccessPoint.networkOrigin]
// records it. A body the handler refuses as MalformedXML, including a VpcConfiguration with no
// VpcId, has none, so a Deny written with StringNotEquals still applies to it.
func s3controlCreateNetworkOrigin(req *AWSRequest) string {
	var in s3controlCreateAccessPointRequest
	if err := xml.Unmarshal(req.Body, &in); err != nil {
		return ""
	}
	if in.VpcConfiguration == nil {
		return "Internet"
	}
	if in.VpcConfiguration.VpcID == "" {
		return ""
	}
	return "VPC"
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
