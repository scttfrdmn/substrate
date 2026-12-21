package emulator

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
	"slices"
	"sort"
)

// AWS::S3::AccessPoint (#1717), deployed through the S3 Control plugin.
//
// From the resource's page: Bucket, BucketAccountId, Name and VpcConfiguration are "Update
// requires: Replacement", and Policy, PublicAccessBlockConfiguration and Tags "No interruption".
// "If you don't specify a name, AWS CloudFormation generates a unique ID and uses that ID for the
// access point name." Ref returns the access point name; Fn::GetAtt publishes Alias, Arn, Name
// and NetworkOrigin.
//
// The create is CreateAccessPoint, carrying the Bucket, BucketAccountId, VpcConfiguration,
// PublicAccessBlockConfiguration and Tags, followed by PutAccessPointPolicy when the template
// declares a Policy. An in-place update applies a changed Policy (PutAccessPointPolicy, or
// DeleteAccessPointPolicy when the template drops it) and changed Tags (TagResource and
// UntagResource). The delete is DeleteAccessPoint.
//
// PublicAccessBlockConfiguration is the one divergence from the page. S3 Control has no operation
// that changes an access point's Block Public Access settings after it is created, so substrate
// replaces the access point when the property changes rather than reporting an update it could not
// have made (see [cfnRecreationProperties]).

// cfnS3ControlRequest builds an S3 Control request for the stack's account. Operation carries the
// verb, which the dispatch resolves to the operation's name ([resolveOperationName]).
func (d *StackDeployer) cfnS3ControlRequest(method, path string, body []byte) *AWSRequest {
	return &AWSRequest{
		Service:    s3controlNamespace,
		Operation:  method,
		HTTPMethod: method,
		Path:       path,
		Headers:    map[string]string{"x-amz-account-id": d.identity.accountID},
		Params:     map[string]string{},
		Body:       body,
	}
}

// cfnS3AccessPointPath is the path of the access point name, with suffix appended.
func cfnS3AccessPointPath(name, suffix string) string {
	return s3controlPathPrefix + "accesspoint/" + name + suffix
}

// deployS3AccessPoint creates an AWS::S3::AccessPoint through CreateAccessPoint, then applies its
// Policy.
func (d *StackDeployer) deployS3AccessPoint(
	ctx context.Context,
	logicalID string,
	props map[string]interface{},
	streamID string,
	cctx *cfnContext,
) (DeployedResource, float64, error) {
	name := resolveStringProp(props, "Name", cfnGeneratedName(cctx, "AWS::S3::AccessPoint", logicalID), cctx)
	dr := DeployedResource{LogicalID: logicalID, Type: "AWS::S3::AccessPoint", PhysicalID: name}

	in := s3controlCreateAccessPointRequest{
		Bucket:          resolveStringProp(props, "Bucket", "", cctx),
		BucketAccountID: resolveStringProp(props, "BucketAccountId", "", cctx),
	}
	vpcID := ""
	if vpc, ok := cfnResolveStructured(props["VpcConfiguration"], cctx).(map[string]interface{}); ok {
		vpcID = cfnScalarString(vpc["VpcId"])
		in.VpcConfiguration = &struct {
			VpcID string `xml:"VpcId"`
		}{VpcID: vpcID}
	}
	if pab, ok := cfnResolveStructured(props["PublicAccessBlockConfiguration"], cctx).(map[string]interface{}); ok {
		wire := &s3controlPublicAccessBlock{}
		wire.BlockPublicAcls, _ = cfnBoolValue(pab["BlockPublicAcls"])
		wire.IgnorePublicAcls, _ = cfnBoolValue(pab["IgnorePublicAcls"])
		wire.BlockPublicPolicy, _ = cfnBoolValue(pab["BlockPublicPolicy"])
		wire.RestrictPublicBuckets, _ = cfnBoolValue(pab["RestrictPublicBuckets"])
		in.PublicAccessBlockConfiguration = wire
	}
	in.Tags = cfnS3ControlTags(cfnTagMap(props["Tags"], cctx))
	body, err := xml.Marshal(in)
	if err != nil {
		return dr, 0, fmt.Errorf("cfn access point marshal: %w", err)
	}

	resp, cost, routeErr := d.dispatch(ctx, d.cfnS3ControlRequest(http.MethodPut, cfnS3AccessPointPath(name, ""), body), streamID)
	if routeErr != nil {
		dr.Error = routeErr.Error()
		return dr, cost, nil //nolint:nilerr // recorded on the resource; a returned error aborts the stack
	}
	var out struct {
		AccessPointArn string `xml:"AccessPointArn"`
		Alias          string `xml:"Alias"`
	}
	if err := xml.Unmarshal(resp.Body, &out); err != nil {
		return dr, cost, fmt.Errorf("cfn access point decode: %w", err)
	}
	dr.ARN = out.AccessPointArn
	origin := "Internet"
	if vpcID != "" {
		origin = "VPC"
	}
	dr.Metadata = map[string]interface{}{"Alias": out.Alias, "Name": name, "NetworkOrigin": origin}

	if _, ok := props["Policy"]; ok {
		if err := d.putS3AccessPointPolicy(ctx, name, props, streamID, cctx, &cost); err != nil {
			dr.Error = err.Error()
		}
	}
	return dr, cost, nil
}

// cfnS3ControlTags renders tags as S3 Control's Tag list, in key order.
func cfnS3ControlTags(tags map[string]string) []s3Tag {
	if len(tags) == 0 {
		return nil
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]s3Tag, 0, len(keys))
	for _, k := range keys {
		out = append(out, s3Tag{Key: k, Value: tags[k]})
	}
	return out
}

// putS3AccessPointPolicy sends PutAccessPointPolicy with the resolved Policy.
func (d *StackDeployer) putS3AccessPointPolicy(
	ctx context.Context, name string, props map[string]interface{}, streamID string, cctx *cfnContext, cost *float64,
) error {
	body, err := xml.Marshal(struct {
		XMLName xml.Name `xml:"PutAccessPointPolicyRequest"`
		Policy  string   `xml:"Policy"`
	}{Policy: cfnJSONDocument(props["Policy"], cctx)})
	if err != nil {
		return fmt.Errorf("cfn access point policy marshal: %w", err)
	}
	return d.cfnUpdateDispatch(ctx, d.cfnS3ControlRequest(http.MethodPut, cfnS3AccessPointPath(name, "/policy"), body),
		streamID, cost)
}

// updateS3AccessPoint applies a changed Policy and changed Tags in place. Every other property is
// Replacement ([cfnRecreationProperties]), so a change to one never reaches here.
func (d *StackDeployer) updateS3AccessPoint(
	ctx context.Context, logicalID string, prior DeployedResource,
	props map[string]interface{}, changed []string, streamID string, cctx *cfnContext,
) (DeployedResource, float64, error) {
	dr := prior
	dr.LogicalID = logicalID
	dr.Error = ""
	var cost float64
	name := prior.PhysicalID
	if slices.Contains(changed, "Policy") {
		var err error
		if _, ok := props["Policy"]; ok {
			err = d.putS3AccessPointPolicy(ctx, name, props, streamID, cctx, &cost)
		} else {
			err = d.cfnUpdateDispatch(ctx, d.cfnS3ControlRequest(http.MethodDelete, cfnS3AccessPointPath(name, "/policy"), nil),
				streamID, &cost)
		}
		if err != nil {
			dr.Error = err.Error()
			return dr, cost, nil //nolint:nilerr // A refused update is reported on the resource.
		}
	}
	if slices.Contains(changed, "Tags") {
		if err := d.syncS3AccessPointTags(ctx, prior, cfnTagMap(props["Tags"], cctx), streamID, &cost); err != nil {
			dr.Error = err.Error()
		}
	}
	return dr, cost, nil
}

// syncS3AccessPointTags makes the access point's tags exactly want, through ListTagsForResource,
// UntagResource and TagResource. A reserved aws: key, which only CloudFormation's stamp writes, is
// left as it is.
func (d *StackDeployer) syncS3AccessPointTags(
	ctx context.Context, prior DeployedResource, want map[string]string, streamID string, cost *float64,
) error {
	arn := prior.ARN
	if arn == "" {
		arn = s3controlAccessPointARN(d.identity.region, d.identity.accountID, prior.PhysicalID)
	}
	tagsPath := s3controlPathPrefix + "tags/" + arn
	resp, c, err := d.dispatch(ctx, d.cfnS3ControlRequest(http.MethodGet, tagsPath, nil), streamID)
	*cost += c
	if err != nil {
		return err
	}
	var current struct {
		Tags []s3controlTag `xml:"Tags>Tag"`
	}
	if err := xml.Unmarshal(resp.Body, &current); err != nil {
		return fmt.Errorf("cfn decode access point tags: %w", err)
	}
	var drop []string
	for _, t := range current.Tags {
		if _, keep := want[t.Key]; !keep && !taggingReservedKey(t.Key) {
			drop = append(drop, t.Key)
		}
	}
	if len(drop) > 0 {
		req := d.cfnS3ControlRequest(http.MethodDelete, tagsPath, nil)
		req.MultiValueParams = map[string][]string{"tagKeys": drop}
		if err := d.cfnUpdateDispatch(ctx, req, streamID, cost); err != nil {
			return err
		}
	}
	if len(want) > 0 {
		body, err := xml.Marshal(s3controlTagResourceRequest{Tags: cfnS3ControlTags(want)})
		if err != nil {
			return fmt.Errorf("cfn access point tags marshal: %w", err)
		}
		if err := d.cfnUpdateDispatch(ctx, d.cfnS3ControlRequest(http.MethodPost, tagsPath, body), streamID, cost); err != nil {
			return err
		}
	}
	return nil
}

// cfnS3AccessPointDeleter deletes the access point, and its policy with it.
func cfnS3AccessPointDeleter(d *StackDeployer, dr DeployedResource, _ map[string]interface{}, _ *cfnContext) *AWSRequest {
	if dr.PhysicalID == "" {
		return nil
	}
	return d.cfnS3ControlRequest(http.MethodDelete, cfnS3AccessPointPath(dr.PhysicalID, ""), nil)
}
