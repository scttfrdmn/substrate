package emulator

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// s3controlNamespace is the state namespace S3 Control's own records live in: its access points.
// The account-level Block Public Access configuration lives in the s3 namespace instead, beside
// the bucket-level one, because the S3 plugin reads it on every write it governs
// ([s3AccountPublicAccessBlockKey]).
const s3controlNamespace = "s3control"

// s3controlPathPrefix is the path every operation in the s3control model lives under: all 97
// requestUris begin with it. No S3 operation does, which is half of what tells the two apart when
// both arrive signed for "s3" (see [isS3ControlRequest]).
const s3controlPathPrefix = "/v20180820/"

// S3ControlPlugin emulates the S3 Control API: the account-level Block Public Access
// configuration, access points and their policies, and tagging of access points and general
// purpose buckets (#1717).
//
// Every operation names the account it acts on in the x-amz-account-id header, which the model
// marks required and the SDKs also prepend to the host. The plugin keys its state by that header,
// and refuses a header naming any account but the caller's: "API operations that control access
// point functionality (for example, PutAccessPoint and GetAccessPointPolicy) don't support
// cross-account calls" (S3 User Guide, Access points restrictions and limitations).
//
// Data-plane access through an access point (an alias or an access point ARN standing in for a
// bucket name on GetObject and the rest) is not modeled; it is #1765.
type S3ControlPlugin struct {
	state    StateManager
	logger   Logger
	tc       *TimeController
	registry *PluginRegistry

	// locks serializes the read-check-write of one access point record: a create against a
	// concurrent create of the same name, and a policy or tag write against a delete.
	locks s3KeyMutex
}

// Name returns the service name "s3control".
func (p *S3ControlPlugin) Name() string { return s3controlNamespace }

// Initialize sets up the plugin from cfg. Options["time_controller"] supplies the simulated
// clock and Options["registry"] the registry a bucket's tags are written through.
func (p *S3ControlPlugin) Initialize(_ context.Context, cfg PluginConfig) error {
	p.state = cfg.State
	p.logger = cfg.Logger
	if tc, ok := cfg.Options["time_controller"].(*TimeController); ok {
		p.tc = tc
	} else {
		p.tc = NewTimeController(time.Time{})
	}
	if r, ok := cfg.Options["registry"].(*PluginRegistry); ok {
		p.registry = r
	}
	return nil
}

// Shutdown is a no-op for S3ControlPlugin.
func (p *S3ControlPlugin) Shutdown(_ context.Context) error { return nil }

// HandleRequest dispatches an S3 Control REST-XML request on its method and path.
func (p *S3ControlPlugin) HandleRequest(reqCtx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	op, target := parseS3ControlOperation(requestMethod(req), req.Path)
	if op == "" {
		return nil, unknownRouteError(p.Name(), requestMethod(req), req.Path)
	}
	account, awsErr := s3controlRequestAccount(reqCtx, req)
	if awsErr != nil {
		return nil, awsErr
	}
	switch op {
	case "GetPublicAccessBlock":
		return p.getAccountPublicAccessBlock(account)
	case "PutPublicAccessBlock":
		return p.putAccountPublicAccessBlock(account, req)
	case "DeletePublicAccessBlock":
		return p.deleteAccountPublicAccessBlock(account)
	case "CreateAccessPoint":
		return p.createAccessPoint(reqCtx, req, account, target)
	case "GetAccessPoint":
		return p.getAccessPoint(reqCtx, account, target)
	case "DeleteAccessPoint":
		return p.deleteAccessPoint(reqCtx, account, target)
	case "ListAccessPoints":
		return p.listAccessPoints(reqCtx, req, account)
	case "PutAccessPointPolicy":
		return p.putAccessPointPolicy(reqCtx, req, account, target)
	case "GetAccessPointPolicy":
		return p.getAccessPointPolicy(reqCtx, account, target)
	case "DeleteAccessPointPolicy":
		return p.deleteAccessPointPolicy(reqCtx, account, target)
	case "GetAccessPointPolicyStatus":
		return p.getAccessPointPolicyStatus(reqCtx, account, target)
	case "TagResource":
		return p.tagResource(reqCtx, req, account, target)
	case "UntagResource":
		return p.untagResource(reqCtx, req, account, target)
	case "ListTagsForResource":
		return p.listTagsForResource(reqCtx, account, target)
	default:
		return nil, unknownRouteError(p.Name(), requestMethod(req), req.Path)
	}
}

// parseS3ControlOperation resolves an S3 Control request's operation from its method and path,
// with the access point name or resource ARN the path carries. Each pair is the operation's
// requestUri in the s3control model (2018-08-20). It returns "" for a pair the plugin does not
// route.
func parseS3ControlOperation(method, path string) (op, target string) {
	rest, ok := strings.CutPrefix(path, s3controlPathPrefix)
	if !ok {
		return "", ""
	}
	if rest == "configuration/publicAccessBlock" {
		switch method {
		case http.MethodGet:
			return "GetPublicAccessBlock", ""
		case http.MethodPut:
			return "PutPublicAccessBlock", ""
		case http.MethodDelete:
			return "DeletePublicAccessBlock", ""
		}
		return "", ""
	}
	if arn, ok := strings.CutPrefix(rest, "tags/"); ok && arn != "" {
		// {resourceArn+} is greedy: an ARN's resource part may itself carry slashes.
		switch method {
		case http.MethodPost:
			return "TagResource", arn
		case http.MethodDelete:
			return "UntagResource", arn
		case http.MethodGet:
			return "ListTagsForResource", arn
		}
		return "", ""
	}
	if rest == "accesspoint" {
		if method == http.MethodGet {
			return "ListAccessPoints", ""
		}
		return "", ""
	}
	tail, ok := strings.CutPrefix(rest, "accesspoint/")
	if !ok {
		return "", ""
	}
	name, sub, _ := strings.Cut(tail, "/")
	if name == "" {
		return "", ""
	}
	switch sub {
	case "":
		if strings.HasSuffix(tail, "/") {
			return "", ""
		}
		switch method {
		case http.MethodPut:
			return "CreateAccessPoint", name
		case http.MethodGet:
			return "GetAccessPoint", name
		case http.MethodDelete:
			return "DeleteAccessPoint", name
		}
	case "policy":
		switch method {
		case http.MethodPut:
			return "PutAccessPointPolicy", name
		case http.MethodGet:
			return "GetAccessPointPolicy", name
		case http.MethodDelete:
			return "DeleteAccessPointPolicy", name
		}
	case "policyStatus":
		if method == http.MethodGet {
			return "GetAccessPointPolicyStatus", name
		}
	}
	return "", ""
}

// isS3ControlRequest reports whether a request that reached a custom endpoint signed for "s3" is
// an S3 Control call. Both APIs sign with "s3", and a client pointed at a custom endpoint prepends
// the account ID to the host ("123456789012.localhost"), so neither the host nor the credential
// scope tells them apart. Two things do, together: every s3control requestUri lives under
// /v20180820/, and 96 of its 97 operations send the x-amz-account-id header, which no operation in
// the S3 model sends. The header is what keeps a path-style request to a bucket literally named
// "v20180820" routed to S3.
func isS3ControlRequest(urlPath, accountHeader string) bool {
	return strings.HasPrefix(urlPath, s3controlPathPrefix) && accountHeader != ""
}

// s3controlRequestAccount returns the account the request's x-amz-account-id header names,
// refusing a header that is absent or not an account ID, and one naming an account other than the
// caller's.
//
// The header's pattern is ^\d{12}$ on every operation's page. The two 400 refusals use S3's
// InvalidRequest code with substrate's own messages: no AWS page publishes the answer to a request
// that omits a required header the SDKs always send. A foreign account is AccessDenied at 403 with
// "Access Denied", the triple S3 answers every authorization failure with (see
// [s3AccessDeniedResponse]): the access point operations "don't support cross-account calls", and
// an account's Block Public Access configuration has no resource policy through which another
// account could be granted it.
func s3controlRequestAccount(reqCtx *RequestContext, req *AWSRequest) (string, *AWSError) {
	account := headerValueFold(req.Headers, "x-amz-account-id")
	if account == "" {
		return "", &AWSError{Code: "InvalidRequest",
			Message: "Missing required header for this request: x-amz-account-id", HTTPStatus: http.StatusBadRequest}
	}
	if !isAWSAccountID(account) {
		return "", &AWSError{Code: "InvalidRequest",
			Message: "The x-amz-account-id header must be a 12-digit AWS account ID", HTTPStatus: http.StatusBadRequest}
	}
	if reqCtx != nil && reqCtx.AccountID != "" && account != reqCtx.AccountID {
		return "", s3controlAccessDenied()
	}
	return account, nil
}

// s3controlAccessDenied is S3's refusal of a request the caller may not make: AccessDenied, 403,
// "Access Denied" (see [s3AccessDeniedResponse] for the triple's provenance).
func s3controlAccessDenied() *AWSError {
	return &AWSError{Code: "AccessDenied", Message: "Access Denied", HTTPStatus: http.StatusForbidden}
}

// isAWSAccountID reports whether s is twelve ASCII digits, the AccountId pattern ^\d{12}$.
func isAWSAccountID(s string) bool {
	return len(s) == 12 && isDigitsOnly(s)
}

// s3controlXMLResponse renders v as an S3 Control XML response body with status.
func s3controlXMLResponse(status int, v any) (*AWSResponse, error) {
	body, err := xml.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("s3control xml marshal: %w", err)
	}
	return &AWSResponse{
		StatusCode: status,
		Headers:    map[string]string{"Content-Type": "application/xml"},
		Body:       append([]byte(xml.Header), body...),
	}, nil
}

// s3controlEmptyResponse is a success with no body, at the operation's declared status.
func s3controlEmptyResponse(status int) *AWSResponse {
	return &AWSResponse{StatusCode: status, Headers: map[string]string{}}
}

// s3controlMalformedXML refuses a request body that does not parse, with S3's MalformedXML code and
// the message S3 publishes for it ([s3MalformedXMLMessage]).
func s3controlMalformedXML() *AWSError {
	return &AWSError{Code: "MalformedXML", Message: s3MalformedXMLMessage, HTTPStatus: http.StatusBadRequest}
}
