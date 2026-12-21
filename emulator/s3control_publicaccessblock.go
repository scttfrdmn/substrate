package emulator

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"net/http"
)

// The account-level Block Public Access configuration (#1717): S3 Control's GetPublicAccessBlock,
// PutPublicAccessBlock and DeletePublicAccessBlock, at /v20180820/configuration/publicAccessBlock.
//
// The record is the one the S3 plugin enforces ([S3Plugin.s3EffectivePublicAccessBlock]): "If you
// apply a setting to an account, it applies to all buckets and access points that are owned by
// that account", and S3 "applies the most restrictive combination of the access point, bucket, and
// account settings" (S3 User Guide, Blocking public access). The settings "apply to all AWS
// Regions globally", so the key carries the account alone.
//
// Organization-level Block Public Access policies, which override the account's, are not
// modeled: substrate's Organizations plugin has no S3 policy type.

// s3controlNoSuchPublicAccessBlock is GetPublicAccessBlock's 404 for an account with no
// configuration. The code and status are the operation's documented error
// (API_control_GetPublicAccessBlock: "Amazon S3 throws this exception if you make a
// GetPublicAccessBlock request against an account that doesn't have a
// PublicAccessBlockConfiguration set"); the message is the bucket-level one
// ([s3NoSuchPublicAccessBlockResponse]), which no page publishes either.
func s3controlNoSuchPublicAccessBlock() *AWSError {
	return &AWSError{Code: "NoSuchPublicAccessBlockConfiguration",
		Message: "The public access block configuration was not found.", HTTPStatus: http.StatusNotFound}
}

// getAccountPublicAccessBlock handles GetPublicAccessBlock. The body is the bare
// <PublicAccessBlockConfiguration> element: the output shape's payload.
func (p *S3ControlPlugin) getAccountPublicAccessBlock(account string) (*AWSResponse, error) {
	cfg, err := s3LoadAccountPublicAccessBlock(context.Background(), p.state, account)
	if err != nil {
		return nil, fmt.Errorf("s3control GetPublicAccessBlock: %w", err)
	}
	if cfg == nil {
		return nil, s3controlNoSuchPublicAccessBlock()
	}
	type body struct {
		XMLName xml.Name `xml:"PublicAccessBlockConfiguration"`
		s3controlPublicAccessBlock
	}
	return s3controlXMLResponse(http.StatusOK, body{s3controlPublicAccessBlock: s3controlPABWire(*cfg)})
}

// putAccountPublicAccessBlock handles PutPublicAccessBlock. The body is a
// <PublicAccessBlockConfiguration> element whose four members are each optional, and an omitted
// one is recorded as false, as the bucket-level operation records it. The response is 200 with no
// body: the operation declares no output and no responseCode.
func (p *S3ControlPlugin) putAccountPublicAccessBlock(account string, req *AWSRequest) (*AWSResponse, error) {
	var in struct {
		XMLName xml.Name `xml:"PublicAccessBlockConfiguration"`
		s3controlPublicAccessBlock
	}
	if err := xml.Unmarshal(req.Body, &in); err != nil {
		return nil, s3controlMalformedXML()
	}
	cfg := S3PublicAccessBlockConfiguration{
		BlockPublicAcls:       in.BlockPublicAcls,
		IgnorePublicAcls:      in.IgnorePublicAcls,
		BlockPublicPolicy:     in.BlockPublicPolicy,
		RestrictPublicBuckets: in.RestrictPublicBuckets,
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		return nil, fmt.Errorf("s3control PutPublicAccessBlock marshal: %w", err)
	}
	if err := p.state.Put(context.Background(), s3Namespace, s3AccountPublicAccessBlockKey(account), raw); err != nil {
		return nil, fmt.Errorf("s3control PutPublicAccessBlock: %w", err)
	}
	return s3controlEmptyResponse(http.StatusOK), nil
}

// deleteAccountPublicAccessBlock handles DeletePublicAccessBlock: 200 with no body, whether or not
// the account had a configuration. The page documents no error, and a teardown relies on the
// delete being idempotent, as it does on the bucket-level operation.
func (p *S3ControlPlugin) deleteAccountPublicAccessBlock(account string) (*AWSResponse, error) {
	if err := p.state.Delete(context.Background(), s3Namespace, s3AccountPublicAccessBlockKey(account)); err != nil {
		return nil, fmt.Errorf("s3control DeletePublicAccessBlock: %w", err)
	}
	return s3controlEmptyResponse(http.StatusOK), nil
}
