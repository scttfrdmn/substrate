package emulator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/spf13/afero"
)

// This file exports internal symbols for use in external test packages.
// It is compiled only when running tests.

// AwaitTestServerForTest wraps awaitTestServer, the health probe [StartTestServer] waits on.
//
// Exported so the give-up path can be tested at all: it is unreachable through
// StartTestServer, whose server is in-process and bound before the probe runs, and the
// point of #798 is that this probe reports why it gave up rather than discarding the
// answer.
func AwaitTestServerForTest(baseURL string, deadline time.Duration) error {
	return awaitTestServer(baseURL, deadline)
}

// CFNUsesGeneratedNameForTest wraps cfnUsesGeneratedName over a context holding no parameters,
// for a declaration of literals. Exported because whether a replacement draws from the request's
// mint is visible through the wire only as a shift in every later identifier (#1545).
func CFNUsesGeneratedNameForTest(resType string, props map[string]interface{}) bool {
	return cfnUsesGeneratedName(resType, props, &cfnContext{
		params: map[string]string{}, conditions: map[string]bool{},
		resources: map[string]DeployedResource{},
	})
}

// CFNResolveStructuredForTest wraps cfnResolveStructured over a context whose conditions are given,
// so its Fn::If and AWS::NoValue edges can be pinned without a template shaped around each.
func CFNResolveStructuredForTest(v interface{}, conditions map[string]bool) interface{} {
	cctx := &cfnContext{
		params: map[string]string{}, conditions: conditions,
		resources: map[string]DeployedResource{}, evaluating: map[string]bool{},
	}
	return cfnResolveStructured(v, cctx)
}

// GenerateIAMIDForTest wraps generateIAMID for external tests, minting from a fresh
// [IDMint] over seed. An empty seed exercises the crypto/rand fallback, which is what
// a mint site reached outside a request still does (#856).
func GenerateIAMIDForTest(seed, prefix string) string {
	return generateIAMID(NewIDMint(seed), prefix)
}

// APIGatewayInternalRequestIDForTest wraps apigwInternalRequestID for external tests,
// minting from a fresh [IDMint] over seed.
//
// Exported because the seedless branch is not reachable through the proxy integration: a
// request that arrives over the wire always carries a mint, so only a hand-built
// [RequestContext] — the shape a plugin unit test constructs — reaches the fallback, and
// #856's tier 8 turns on that branch existing rather than deriving from an empty seed.
func APIGatewayInternalRequestIDForTest(seed string) string {
	return apigwInternalRequestID(NewIDMint(seed))
}

// IAMUserARNForTest wraps iamUserARN for external tests.
func IAMUserARNForTest(accountID, path, name string) string { return iamUserARN(accountID, path, name) }

// IAMRoleARNForTest wraps iamRoleARN for external tests.
func IAMRoleARNForTest(accountID, path, name string) string { return iamRoleARN(accountID, path, name) }

// IAMGroupARNForTest wraps iamGroupARN for external tests.
func IAMGroupARNForTest(accountID, path, name string) string {
	return iamGroupARN(accountID, path, name)
}

// IAMPolicyARNForTest wraps iamPolicyARN for external tests.
func IAMPolicyARNForTest(accountID, path, name string) string {
	return iamPolicyARN(accountID, path, name)
}

// NormalizeS3VirtualHostForTest wraps normalizeS3VirtualHost for external tests.
func NormalizeS3VirtualHostForTest(host, urlPath string) (bucket, normPath string, ok bool) {
	return normalizeS3VirtualHost(host, urlPath)
}

// S3PersistedContentEncodingForTest wraps s3PersistedContentEncoding for external
// tests. Header casing cannot be varied through the HTTP test helpers — net/http
// canonicalizes on the way in — so the case-insensitive resolution is only
// observable from here.
func S3PersistedContentEncodingForTest(headers map[string]string) string {
	return s3PersistedContentEncoding(headers)
}

// ExtractRegionFromHostForTest wraps extractRegionFromHost for external tests.
func ExtractRegionFromHostForTest(host string) string { return extractRegionFromHost(host) }

// ResolveOperationNameForTest wraps resolveOperationName for external tests.
func ResolveOperationNameForTest(req *AWSRequest) { resolveOperationName(req) }

// OperationResolverServicesForTest returns the sorted services with an operationResolvers row.
func OperationResolverServicesForTest() []string {
	out := make([]string, 0, len(operationResolvers))
	for svc := range operationResolvers {
		out = append(out, svc)
	}
	sort.Strings(out)
	return out
}

// WireModelProtocolsForTest returns, sorted, the metadata.protocol of every vendored model that
// holds one of service's operations; it is empty for a service with none vendored.
func WireModelProtocolsForTest(service string) []string {
	seen := map[string]bool{}
	for _, op := range wireOperations[service] {
		seen[wireModels[op.Model].Protocol] = true
	}
	out := make([]string, 0, len(seen))
	for p := range seen {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

// ServiceToActionForTest returns the first IAM action req authorizes as, by iamActions: the
// action a refusal of the whole request names.
func ServiceToActionForTest(req *AWSRequest) string {
	return iamActions(req, req.Service, req.Operation)[0]
}

// CFNCreateIsExistsForTest reports whether a recorded resource error is a duplicate-name
// refusal, by cfnCreateIsExists.
func CFNCreateIsExistsForTest(recorded string) bool {
	return cfnCreateIsExists(recorded)
}

// ExtractAccessKeyFromAuthForTest wraps extractAccessKeyFromAuth for external tests.
func ExtractAccessKeyFromAuthForTest(authHeader string) string {
	return extractAccessKeyFromAuth(authHeader)
}

// BuildCallerARNForTest wraps buildCallerARN for external tests.
func BuildCallerARNForTest(accountID, accessKeyID string) string {
	return buildCallerARN(accountID, accessKeyID)
}

// IAMCredentialPrincipalForTest builds the principal [resolvePrincipal] returns for an IAM user's
// access key, so a test can hand a plugin a caller resolved before a rename or a delete ran.
func IAMCredentialPrincipalForTest(arn, userName, userID string) *Principal {
	return &Principal{ARN: arn, Type: "IAMUser", UserName: userName, UserID: userID, iamCredential: true}
}

// IAMMergeRecordTagsForTest wraps iamMergeRecordTags for external tests: the tagging API reaches it
// only for records IAM itself wrote, so a corrupt record and an unknown key are unreachable over HTTP.
func IAMMergeRecordTagsForTest(state StateManager, key string, raw []byte, add map[string]string, remove []string) error {
	return iamMergeRecordTags(context.Background(), state, key, raw, add, remove)
}

// ResolvePrincipalForTest wraps resolvePrincipal for external tests.
//
// The HTTP path can only reach the records IAM and STS themselves write, so the
// arms that matter most are unreachable from it: a nil state manager, a stored
// record that fails to unmarshal, and a session record carrying no PrincipalArn.
// Each must resolve to no principal rather than to a partly-built one — an ARN
// assembled from a corrupt record would name some *other* entity's policies.
func ResolvePrincipalForTest(state StateManager, accountID, accessKeyID string) (*Principal, string) {
	return resolvePrincipal(context.Background(), state, accountID, accessKeyID)
}

// VerifySigV4ForTest wraps VerifySigV4 for external tests.
func VerifySigV4ForTest(r *http.Request, body []byte, reg *CredentialRegistry) error {
	return VerifySigV4(r, body, reg)
}

// IAMAuthorizeForTest exercises the unexported IAMPlugin.authorize method so
// coverage tools can reach the inline-policy and boundary loading helpers.
//
// It takes the resource as an ARN, which is what a caller wanting to pin one string wants.
// The door itself takes an authzResource, so that it can publish the resource's tags as
// aws:ResourceTag/<key> (#804); a test about those drives a real request through the server,
// where the resolver supplies the tags.
func IAMAuthorizeForTest(p *IAMPlugin, ctx *RequestContext, action, resource string) error {
	return p.authorize(context.Background(), ctx, action, authzResource{ARN: resource})
}

// IAMAuthorizeWithForTest exercises IAMPlugin.authorizeWith, the door that publishes a
// request-specific condition key alongside the caller's own (#747).
func IAMAuthorizeWithForTest(p *IAMPlugin, ctx *RequestContext, action, resource string,
	extra map[string]string) error {
	return p.authorizeWith(context.Background(), ctx, action, authzResource{ARN: resource}, extra)
}

// IAMSLRRoleNameForTest wraps iamSLRRoleName for external tests.
func IAMSLRRoleNameForTest(serviceName, customSuffix string) string {
	return iamSLRRoleName(serviceName, customSuffix)
}

// IAMSLRDerivedRoleNameForTest wraps iamSLRDerivedRoleName for external tests, which is
// what asserts that substrate's convention for an untabled principal stays stable.
func IAMSLRDerivedRoleNameForTest(serviceName string) string {
	return iamSLRDerivedRoleName(serviceName)
}

// IAMSLRPathForTest wraps iamSLRPath for external tests.
func IAMSLRPathForTest(serviceName string) string { return iamSLRPath(serviceName) }

// IAMSLRServiceFromRoleNameForTest wraps iamSLRServiceFromRoleName for external tests.
func IAMSLRServiceFromRoleNameForTest(roleName string) string {
	return iamSLRServiceFromRoleName(roleName)
}

// IAMSLRRoleFromDeletionTaskIDForTest wraps iamSLRRoleFromDeletionTaskID for external
// tests.
func IAMSLRRoleFromDeletionTaskIDForTest(taskID string) (string, string, bool) {
	return iamSLRRoleFromDeletionTaskID(taskID)
}

// IAMAuthzRequestContextForTest wraps iamAuthzRequestContext for external tests, which
// is what pins which operations publish iam:AWSServiceName.
func IAMAuthzRequestContextForTest(req *AWSRequest) map[string]string {
	ctx := make(map[string]string, 1)
	iamAuthzRequestContext(ctx, req)
	return ctx
}

// IAMSLRResourceARNForTest wraps iamAuthzSLRResourceARN for external tests.
func IAMSLRResourceARNForTest(state StateManager, ctx *RequestContext, req *AWSRequest) string {
	return iamAuthzSLRResourceARN(state, ctx, req)
}

// RecordEventAtTimeForTest records a pre-built Event into store, allowing
// tests to inject events with arbitrary Timestamp values for time-series
// coverage of forecast helpers.
func RecordEventAtTimeForTest(store *EventStore, ev *Event) error {
	return store.RecordEvent(context.Background(), ev)
}

// LinearRegressionForTest wraps the unexported linearRegression for direct
// unit testing.
func LinearRegressionForTest(xs, ys []float64) (slope, intercept float64) {
	return linearRegression(xs, ys)
}

// MeanFloatForTest wraps the unexported meanFloat for direct unit testing.
func MeanFloatForTest(vals []float64) float64 { return meanFloat(vals) }

// StddevFloatForTest wraps the unexported stddevFloat for direct unit testing.
func StddevFloatForTest(vals []float64, mean float64) float64 { return stddevFloat(vals, mean) }

// BuildV1ProxyEventForTest wraps buildV1ProxyEvent for external tests.
func BuildV1ProxyEventForTest(req *AWSRequest, apiID, stage, resourcePath string) ([]byte, error) {
	_, requestID := apigwProxyRequestIDs(nil)
	return buildV1ProxyEvent(requestID, req, apiID, stage, resourcePath)
}

// BuildV2ProxyEventForTest wraps buildV2ProxyEvent for external tests.
func BuildV2ProxyEventForTest(req *AWSRequest, apiID, stage, resourcePath string) ([]byte, error) {
	_, requestID := apigwProxyRequestIDs(nil)
	return buildV2ProxyEvent(requestID, req, apiID, stage, resourcePath)
}

// BuildProxyEventFromRequestIDForTest builds a v1 or v2 proxy event with a mint over
// requestID, the way the integration builds one for the request that reached it (#1600).
func BuildProxyEventFromRequestIDForTest(requestID string, v2 bool, req *AWSRequest, apiID, stage, resourcePath string) ([]byte, error) {
	_, eventRequestID := apigwProxyRequestIDs(NewIDMint(requestID))
	if v2 {
		return buildV2ProxyEvent(eventRequestID, req, apiID, stage, resourcePath)
	}
	return buildV1ProxyEvent(eventRequestID, req, apiID, stage, resourcePath)
}

// APIGatewayProxyRequestIDsForTest exposes the two identifiers a proxy integration draws
// from a mint over requestID, in the order it draws them.
func APIGatewayProxyRequestIDsForTest(requestID string) (invokeRequestID, eventRequestID string) {
	return apigwProxyRequestIDs(NewIDMint(requestID))
}

// IDMintUUIDAtDrawForTest returns the UUID a fresh mint over seed yields at its nth draw
// (1-based), for tests that pin which draw an identifier comes from.
func IDMintUUIDAtDrawForTest(seed string, n int) string {
	m := NewIDMint(seed)
	for range n - 1 {
		m.bytes(1)
	}
	return m.UUID()
}

// DefaultCostTableForTest returns a copy of the built-in cost table, so a test can assert every key
// in it is reachable by some routed request (#1202). The table is otherwise visible only through a
// price lookup, which cannot enumerate it.
func DefaultCostTableForTest() map[string]float64 {
	return defaultCostTable()
}

// ChargeOnBehalfForTest wraps chargeOnBehalf, which a plugin calls and nothing on the wire can
// reach with the degenerate inputs its guard refuses.
func ChargeOnBehalfForTest(reqCtx *RequestContext, req *AWSRequest, units int) {
	chargeOnBehalf(reqCtx, req, units)
}

// CostOnBehalfForTest wraps (*CostController).costOnBehalf, including on a nil controller.
func CostOnBehalfForTest(c *CostController, reqCtx *RequestContext) float64 {
	return c.costOnBehalf(reqCtx)
}

// OpenSearchDomainFromHostForTest wraps openSearchDomainFromHost, the parser behind OpenSearch's
// domain scoping, so every host form can be asserted directly as well as through isolation.
func OpenSearchDomainFromHostForTest(host string) string {
	return openSearchDomainFromHost(host)
}

// OpenSearchControlPlaneOperationForTest wraps openSearchControlPlaneOperation, the template match
// that names the operation a control-plane refusal declines.
func OpenSearchControlPlaneOperationForTest(method, path string) string {
	return openSearchControlPlaneOperation(method, path)
}

// ExecuteAPICostUnitsForTest wraps executeAPICostUnits, the billable-request count of one stage
// invocation, which a wire test cannot read apart from the summed cost it feeds.
func ExecuteAPICostUnitsForTest(isV2 bool, bodyLen int) int {
	return executeAPICostUnits(isV2, bodyLen)
}

// ParseProxyResponseForTest wraps parseProxyResponse for external tests.
func ParseProxyResponseForTest(body []byte) (*AWSResponse, error) {
	return parseProxyResponse(body)
}

// ExtractLambdaARNFromURIForTest wraps extractLambdaARNFromURI for external tests.
func ExtractLambdaARNFromURIForTest(uri string) string {
	return extractLambdaARNFromURI(uri)
}

// SQSQueueNameFromURLForTest wraps sqsQueueNameFromURL for external tests.
func SQSQueueNameFromURLForTest(queueURL string) string { return sqsQueueNameFromURL(queueURL) }

// SQSSeedForTest writes an SQS consistency seed directly into state, bypassing
// the control-plane handler. It lets a test arrange a seed behind a state manager
// whose Put or Delete is rigged to fail.
func SQSSeedForTest(state StateManager, queueName string, getURLMisses, getAttributesMisses int) error {
	data, err := json.Marshal(sqsConsistencySeed{
		QueueName:           queueName,
		GetURLMisses:        getURLMisses,
		GetAttributesMisses: getAttributesMisses,
	})
	if err != nil {
		return fmt.Errorf("marshal sqs seed: %w", err)
	}
	if err := state.Put(context.Background(), sqsCtrlNamespace, sqsCtrlKey(queueName), data); err != nil {
		return fmt.Errorf("put sqs seed: %w", err)
	}
	return nil
}

// SQSPutRawSeedForTest stores raw bytes at a consistency seed's key, so a test
// can exercise the unmarshal-failure path with a corrupt stored value.
func SQSPutRawSeedForTest(state StateManager, queueName string, raw []byte) error {
	if err := state.Put(context.Background(), sqsCtrlNamespace, sqsCtrlKey(queueName), raw); err != nil {
		return fmt.Errorf("put raw sqs seed: %w", err)
	}
	return nil
}

// CheckPresignedExpiryForTest exposes checkPresignedExpiry for white-box tests.
func CheckPresignedExpiryForTest(q url.Values, now time.Time) bool {
	return checkPresignedExpiry(q, now)
}

// Error-protocol names exposed so external tests can assert the classification
// without depending on the unexported enum's numeric values.
const (
	ErrProtoQueryXMLForTest  = "query-xml"
	ErrProtoJSONRPCForTest   = "json-rpc"
	ErrProtoRESTJSONForTest  = "rest-json"
	ErrProtoS3XMLForTest     = "s3-xml"
	ErrProtoEC2XMLForTest    = "ec2-xml"
	ErrProtoRPCV2CBORForTest = "rpc-v2-cbor"
	ErrProtoUnknownForTest   = "unknown"
)

// errProtoNameForTest is the shared translation from the internal constant to the
// ErrProto*ForTest names, so the two wrappers below cannot drift apart.
func errProtoNameForTest(proto awsErrorProtocol) string {
	switch proto {
	case errProtoQueryXML:
		return ErrProtoQueryXMLForTest
	case errProtoJSONRPC:
		return ErrProtoJSONRPCForTest
	case errProtoRESTJSON:
		return ErrProtoRESTJSONForTest
	case errProtoS3XML:
		return ErrProtoS3XMLForTest
	case errProtoEC2XML:
		return ErrProtoEC2XMLForTest
	case errProtoRPCV2CBOR:
		return ErrProtoRPCV2CBORForTest
	default:
		return ErrProtoUnknownForTest
	}
}

// ErrorProtocolForTest wraps errorProtocolFor, returning one of the
// ErrProto*ForTest names.
func ErrorProtocolForTest(service, contentType string) string {
	return errProtoNameForTest(errorProtocolFor(service, contentType))
}

// AccessDeniedCodeForRequestForTest wraps accessDeniedCodeForRequest, the code the
// authorization gate refuses a parsed request with.
func AccessDeniedCodeForRequestForTest(req *AWSRequest) string {
	return accessDeniedCodeForRequest(req)
}

// ErrorProtocolForRequestForTest wraps errorProtocolForRequest, returning one of the
// ErrProto*ForTest names. This is the classification the emulator actually uses, so a
// test asserting that a multi-protocol service follows its caller — and that a
// single-protocol one does not — has to go through this rather than through
// ErrorProtocolForTest.
func ErrorProtocolForRequestForTest(service string, r *http.Request) string {
	return errProtoNameForTest(errorProtocolForRequest(service, r))
}

// MultiProtocolServicesForTest returns every service that lets the request decide its
// error protocol, so a test can assert the set is the intended one rather than sampling
// it. Keeping the set small is the property under test: #392's fix depends on a
// single-protocol service never being reclassified by its Content-Type.
func MultiProtocolServicesForTest() []string {
	names := make([]string, 0, len(multiProtocolServices))
	for svc := range multiProtocolServices {
		names = append(names, svc)
	}
	sort.Strings(names)
	return names
}

// ErrorShapeForTest wraps errorShapeFor, returning the shape ID a "__type" member would
// carry, the message member's spelling, whether the model calls the fault a server one,
// and the shape's modeled HTTP status.
func ErrorShapeForTest(service, code string, status int) (shapeID, messageMember string, serverFault bool, httpStatus int) {
	shape := errorShapeFor(service, code, status)
	return shape.ShapeID(), shape.MessageMember, shape.ServerFault, shape.HTTPStatus
}

// CloudWatchErrorCodesForTest returns every Query code CloudWatch's error table
// translates, so a test can assert a property over the whole table instead of a sample.
func CloudWatchErrorCodesForTest() []string {
	codes := make([]string, 0, len(cloudWatchErrorShapes))
	for code := range cloudWatchErrorShapes {
		codes = append(codes, code)
	}
	sort.Strings(codes)
	return codes
}

// DetectWireProtocolForTest wraps detectWireProtocol so a test can pin the
// classification directly, which is where the protocol's own signals are asserted.
func DetectWireProtocolForTest(r *http.Request) WireProtocol { return detectWireProtocol(r) }

// DetectQueryModeForTest wraps detectQueryMode.
func DetectQueryModeForTest(r *http.Request) bool { return detectQueryMode(r) }

// RPCV2CBORTargetConflictForTest wraps rpcV2CBORTargetConflict, the malformed-request
// check the specification requires a server to make.
func RPCV2CBORTargetConflictForTest(r *http.Request) bool { return rpcV2CBORTargetConflict(r) }

// AccessDeniedCodeForTest is the denial code for service as errorProtocolFor classifies
// it from contentType alone, so an external test can pin the protocol-to-code mapping
// directly rather than only through the AuthController denial arms that consume it.
func AccessDeniedCodeForTest(service, contentType string) string {
	return accessDeniedCode(errorProtocolFor(service, contentType))
}

// RegisteredErrorProtocolServicesForTest returns every service name in
// serviceErrorProtocols, so a test can assert a property over the whole table
// rather than over a sample that goes stale as plugins are added.
func RegisteredErrorProtocolServicesForTest() []string {
	names := make([]string, 0, len(serviceErrorProtocols))
	for svc := range serviceErrorProtocols {
		names = append(names, svc)
	}
	sort.Strings(names)
	return names
}

// IAMAccessDeniedCodeForTest is the code the IAM plugin's own gate reports, so a
// test can assert it agrees with what accessDeniedCodeForRequest derives for "iam"
// instead of restating the literal.
const IAMAccessDeniedCodeForTest = iamAccessDeniedCode

// PricingAccessDeniedCodeForTest is the code the Price List plugin's own gate
// reports, exposed for the same reason IAMAccessDeniedCodeForTest is: so a test
// asserts the plugin and the generic gate agree rather than restating either
// literal.
const PricingAccessDeniedCodeForTest = pricingErrAccessDenied

// PricingCtrlNamespaceForTest and PricingSeededOfferKeyForTest locate a seeded
// offer document in state, exposed so that a test can plant a record the seed
// endpoint would have refused to store (#1033). That is the only way to reach the
// skip-and-warn path in [PriceListPlugin.seededOffers], which exists precisely
// because a record the endpoint did not write is the one it cannot vouch for.
const PricingCtrlNamespaceForTest = pricingCtrlNamespace

// PricingSeededOfferKeyForTest is the state key a seeded offer document is stored
// under — see [PricingCtrlNamespaceForTest].
func PricingSeededOfferKeyForTest(sku string) string { return pricingSeededOfferKey(sku) }

// MarshalAWSErrorForTest wraps marshalAWSError, selecting the protocol by one of
// the ErrProto*ForTest names. status is the HTTP status the error carries, which
// the S3 arm needs because it builds a whole response rather than a body alone.
//
// It names no service and no query mode, which is the right context for the five arms
// that do not consult either. Use MarshalAWSErrorWireForTest for the two that do.
func MarshalAWSErrorForTest(code, message, proto, jsonContentType string, status int) (body []byte, contentType string, headers map[string]string) {
	return MarshalAWSErrorWireForTest(code, message, proto, jsonContentType, "", false, status)
}

// MarshalAWSErrorWireForTest wraps marshalAWSError with the full serializer context, so
// a test can pin the shape-ID translation and the query-compatibility header — the two
// things that depend on which service raised the error and on what the caller asked for.
func MarshalAWSErrorWireForTest(code, message, proto, jsonContentType, service string, queryMode bool, status int) (body []byte, contentType string, headers map[string]string) {
	return MarshalAWSErrorWithRequestIDForTest(code, message, proto, jsonContentType, service, "", queryMode, status)
}

// IAMErrorResponseForTest exposes iamErrorResponse, the document IAM's handlers answer
// a refusal with, so a test can pin its fault Type for a given status.
func IAMErrorResponseForTest(code, message string, status int) []byte {
	return iamErrorResponse(code, message, status).Body
}

// MarshalAWSErrorWithRequestIDForTest is [MarshalAWSErrorWireForTest] with the id the
// request was served under, which the two XML arms render (#1241). An empty requestID
// is the in-process case, which renders the fixed fallback.
func MarshalAWSErrorWithRequestIDForTest(code, message, proto, jsonContentType, service, requestID string, queryMode bool, status int) (body []byte, contentType string, headers map[string]string) {
	p := errProtoQueryXML
	switch proto {
	case ErrProtoJSONRPCForTest:
		p = errProtoJSONRPC
	case ErrProtoRESTJSONForTest:
		p = errProtoRESTJSON
	case ErrProtoS3XMLForTest:
		p = errProtoS3XML
	case ErrProtoEC2XMLForTest:
		p = errProtoEC2XML
	case ErrProtoRPCV2CBORForTest:
		p = errProtoRPCV2CBOR
	}
	return marshalAWSError(&AWSError{Code: code, Message: message, HTTPStatus: status}, errorWireContext{
		Protocol:        p,
		JSONContentType: jsonContentType,
		Service:         service,
		QueryMode:       queryMode,
		RequestID:       requestID,
	})
}

// S3ErrorResponseForTest wraps s3ErrorResponseWith so a test can compare an
// error the S3 plugin builds against one the pipeline builds, byte for byte.
func S3ErrorResponseForTest(code, message string, status int) []byte {
	return s3ErrorResponseWith(s3Error{Code: code, Message: message, Status: status}).Body
}

// CFNDispatchErrorForTest wraps cfnDispatchError so its precedence and its
// degraded reason shapes can be asserted directly.
//
// Going through the function rather than a deployed stack is deliberate: every
// response-style plugin a stack can reach (S3, IAM) writes both a <Code> and a
// <Message>, so the body-less and message-less arms are unreachable from any
// template. They still have to be right — a 4xx that produced an empty reason
// would be recorded as CREATE_COMPLETE, which is the whole defect — so they are
// pinned here at the unit the plan extracted them into.
func CFNDispatchErrorForTest(status int, body string, routeErr error) error {
	var resp *AWSResponse
	if status != 0 {
		resp = &AWSResponse{StatusCode: status, Body: []byte(body)}
	}
	return cfnDispatchError(resp, routeErr)
}

// CFNMapDeployerErrorForTest wraps cfnMapDeployerError so the classification it
// derives can be asserted against an error built by hand, rather than only
// against whichever deployer path a test happens to be able to provoke.
func CFNMapDeployerErrorForTest(err error) *AWSError { return cfnMapDeployerError(err) }

// CFNClassifiedErrorForTest builds a classified deployer error carrying class and
// an arbitrary message.
//
// The message being arbitrary is the point: it is what proves the wire code no
// longer depends on the wording. A test can hand this a message that says nothing
// a substring match would have recognized and assert the code still resolves,
// which is the regression #502 removed.
func CFNClassifiedErrorForTest(class error, message string) error {
	return cfnErrf(class, "%s", message)
}

// ResolveValueListForTest wraps resolveValueList so its conventions can be
// asserted at the seam rather than only through a deployer.
//
// The distinctions it draws are invisible downstream: resolveStringList drops
// empty members because a query API numbers its list parameters, so "AWS::NoValue
// contributes no element" and "an empty member is preserved" — two rules
// CloudFormation states and that a nested Fn::Split depends on — produce the same
// observable through every current call site. Pinning them here is what makes
// them regressions rather than accidents.
//
// listParams names the parameters declared with a list type, which is the only
// thing that makes a Ref list-valued.
func ResolveValueListForTest(v interface{}, params map[string]string, listParams map[string]bool, conditions map[string]bool) []string {
	cctx := &cfnContext{
		params:     params,
		listParams: listParams,
		conditions: conditions,
		resources:  map[string]DeployedResource{},
		evaluating: map[string]bool{},
	}
	return resolveValueList(v, cctx)
}

// CFNListParameterTypeForTest wraps cfnListParameterType so the set of declared
// types that make a Ref list-valued can be asserted directly.
func CFNListParameterTypeForTest(t string) bool { return cfnListParameterType(t) }

// ResolveNestedForTest wraps resolveNested so its four rules can be asserted at
// the seam rather than only through a deployer.
//
// Most of them are invisible downstream: a plugin that stores an untyped property
// cannot report that a key was rewritten, and a multi-key map resolving to
// whichever key Go's map iteration reached first is a race a single deploy passes
// by luck.
func ResolveNestedForTest(v interface{}, params map[string]string, listParams map[string]bool, conditions map[string]bool) interface{} {
	cctx := &cfnContext{
		params:     params,
		listParams: listParams,
		conditions: conditions,
		resources:  map[string]DeployedResource{},
		evaluating: map[string]bool{},
		region:     "us-east-1",
		accountID:  "123456789012",
	}
	return resolveNested(v, cctx)
}

// ECSRewriteContainerKeysForTest wraps the ECS container-definition key rewrite,
// so the members it must refuse to descend into can be asserted without a deploy.
func ECSRewriteContainerKeysForTest(v interface{}) interface{} {
	return ecsRewriteKeys(v, ecsContainerDefinitionKeys)
}

// ECSContainerDefinitionKeysForTest returns the ECS container-definition key
// mapping, so a typo in a hand-written table is caught by asserting the whole
// table against the rule its entries follow.
func ECSContainerDefinitionKeysForTest() map[string]string { return ecsContainerDefinitionKeys }

// CFNCidrBlocksForTest wraps cfnCidrBlocks so the documented examples — and the
// requests it must refuse rather than answer with a short list — can be asserted
// without a template.
func CFNCidrBlocksForTest(ipBlock string, count, cidrBits int) ([]string, error) {
	return cfnCidrBlocks(ipBlock, count, cidrBits)
}

// CFNPartitionForTest wraps cfnPartition.
func CFNPartitionForTest(region string) string { return cfnPartition(region) }

// CFNURLSuffixForTest wraps cfnURLSuffix.
func CFNURLSuffixForTest(region string) string { return cfnURLSuffix(region) }

// CFNResolveWithMappingsForTest resolves v against a template's Mappings section,
// returning the resolved value and any failure the resolution recorded.
//
// The failures are the point: a resolver returns a string, so "no such mapping
// key" and "the key held an empty string" are the same observable downstream, and
// the whole of #522's silent-literal defect lives in that gap. Reading them here
// pins which lookups fail and which fall back to a DefaultValue.
func CFNResolveWithMappingsForTest(
	v interface{},
	mappings map[string]map[string]map[string]interface{},
	params map[string]string,
	region string,
) (string, []string) {
	cctx := &cfnContext{
		params:     params,
		listParams: map[string]bool{},
		conditions: map[string]bool{},
		resources:  map[string]DeployedResource{},
		evaluating: map[string]bool{},
		mappings:   mappings,
		region:     region,
		accountID:  defaultAccountID,
		stackName:  "teststack",
	}
	return resolveValue(v, cctx), cctx.takeFailures()
}

// CFNResolveListWithMappingsForTest is CFNResolveWithMappingsForTest for a
// list-valued context, which is where Fn::GetAZs, Fn::Cidr and a list-valued
// mapping leaf keep their elements rather than being rejoined.
func CFNResolveListWithMappingsForTest(
	v interface{},
	mappings map[string]map[string]map[string]interface{},
	params map[string]string,
	region string,
) ([]string, []string) {
	cctx := &cfnContext{
		params:     params,
		listParams: map[string]bool{},
		conditions: map[string]bool{},
		resources:  map[string]DeployedResource{},
		evaluating: map[string]bool{},
		mappings:   mappings,
		region:     region,
		accountID:  defaultAccountID,
		stackName:  "teststack",
	}
	return resolveValueList(v, cctx), cctx.takeFailures()
}

// CFNResolveNestedWithMappingsForTest resolves v as a *structured property* rather
// than as a whole value, which is the only context where an intrinsic's resolved
// **shape** is observable.
//
// A scalar context rejoins a list, so "resolved to a list" and "resolved to a
// comma-joined string" are the same observable there. Inside a structured property
// they are not: a member holding a list and a member holding one string are
// different JSON, and different again from a member holding "". That distinction is
// what decides whether a list-valued mapping leaf or AWS::NotificationARNs reaches
// a plugin as an array.
func CFNResolveNestedWithMappingsForTest(
	v interface{},
	mappings map[string]map[string]map[string]interface{},
	params map[string]string,
	region string,
) (interface{}, []string) {
	cctx := &cfnContext{
		params:     params,
		listParams: map[string]bool{},
		conditions: map[string]bool{},
		resources:  map[string]DeployedResource{},
		evaluating: map[string]bool{},
		mappings:   mappings,
		region:     region,
		accountID:  defaultAccountID,
		stackName:  "teststack",
	}
	return resolveNested(v, cctx), cctx.takeFailures()
}

// CFNResolveImportForTest resolves v against a set of exports, returning the
// resolved value, the export names the resolution recorded as imports, and any
// failure.
//
// The imports are the half that has no other observable: whether an
// Fn::ImportValue counted as an import is what decides if the exporting stack can
// be deleted, and it is decided at resolution time — an import inside a false
// Fn::If branch never happened. Reading it here pins that without having to deploy
// two stacks and then attempt a delete.
func CFNResolveImportForTest(
	v interface{},
	exports map[string]string,
	params map[string]string,
) (value string, imports []string, failures []string) {
	cctx := &cfnContext{
		params:     params,
		listParams: map[string]bool{},
		conditions: map[string]bool{},
		resources:  map[string]DeployedResource{},
		evaluating: map[string]bool{},
		imports:    map[string]bool{},
		exports:    exports,
		region:     defaultRegion,
		accountID:  defaultAccountID,
		stackName:  "teststack",
	}
	value = resolveValue(v, cctx)
	return value, cctx.importedNames(), cctx.takeFailures()
}

// CFNStackExportsForTest returns a persisted stack's export name → value map, the
// join of ExportNames against Outputs that the registry reads.
func CFNStackExportsForTest(s CFNStackState) map[string]string { return s.exports() }

// CWLogGroupPolicyARNForTest wraps cwLogGroupPolicyARN for external tests.
//
// Exported because two of its cases are not reachable over HTTP: a created group
// always has substrate's own unsuffixed ARN, so the empty-ARN input (a record a
// snapshot restored before the field existed) and the already-suffixed input
// (idempotence over its own output) can only be exercised directly.
func CWLogGroupPolicyARNForTest(arn string) string { return cwLogGroupPolicyARN(arn) }

// CWPutLogGroupStateForTest writes a log group record into state under the key
// layout the plugin reads, without going through CreateLogGroup.
//
// This is how a test reaches a stored group whose fields the API path would never
// produce — an ARN-less record from an older snapshot, say — so the wire
// projection can be asserted over it.
func CWPutLogGroupStateForTest(ctx context.Context, state StateManager, accountID, region string, lg CWLogGroup) error {
	data, err := json.Marshal(lg)
	if err != nil {
		return fmt.Errorf("CWPutLogGroupStateForTest marshal: %w", err)
	}
	key := cwLogGroupKey(accountID, region, lg.LogGroupName)
	if putErr := state.Put(ctx, cloudwatchLogsNamespace, key, data); putErr != nil {
		return fmt.Errorf("CWPutLogGroupStateForTest state.Put: %w", putErr)
	}
	if err := updateStringIndex(ctx, state, cloudwatchLogsNamespace, cwLogGroupNamesKey(accountID, region), lg.LogGroupName); err != nil {
		return fmt.Errorf("CWPutLogGroupStateForTest: %w", err)
	}
	return nil
}

// CFNSeededAZsForTest returns the Availability Zone names substrate reports for a
// region, derived from the same list EC2's DescribeAvailabilityZones uses.
//
// Exported so a test can assert Fn::GetAZs against EC2's own answer without
// hard-coding a zone list in a second place — which is the disagreement the
// resolver exists to avoid.
func CFNSeededAZsForTest(region string) []string {
	out := make([]string, 0, len(ec2SeededAZSuffixes))
	for _, suffix := range ec2SeededAZSuffixes {
		out = append(out, region+suffix)
	}
	return out
}

// DispatchForTest routes req through the deployer's own registry, so a test can
// observe a resource the way the sweep does.
//
// It exists because the delete sweep's whole claim is about state a caller can
// observe through an API call: asserting a bucket is gone by reading the state
// manager would assert the implementation rather than the observable, and a test
// server of its own would be a second registry that need not agree with the one the
// sweep dispatched into.
func (d *StackDeployer) DispatchForTest(
	ctx context.Context, req *AWSRequest, streamID string,
) (*AWSResponse, error) {
	resp, _, err := d.dispatch(ctx, req, streamID)
	return resp, err
}

// MoveEventsRuleForTest runs the last steps of a CloudFormation rule move with live as the old
// rule's targets, so a test can make a step fail — by naming a target list that does not match the
// old rule, or a bus that holds no rule — and observe that the move is undone. No request can drive
// it there, because the updater lists the old rule's targets itself.
func (d *StackDeployer) MoveEventsRuleForTest(rule, oldBus, newBus string, live []EBTarget, declaredNow []string) error {
	var cost float64
	return d.moveEventsRule(context.Background(), rule, oldBus, newBus, live, declaredNow, declaredNow, "probe", &cost)
}

// DeleteStackResourcesForTest sweeps a persisted stack's resources and returns the
// per-resource outcome, without touching the stack record.
//
// DeleteStack reports the per-resource detail only on failure — a successful sweep
// removes the whole record — so this is the only way to assert what a *successful*
// sweep decided: that a Snapshot policy deleted without a snapshot, that an
// unmodeled type was skipped with a reason naming it, or that an RDS instance
// resolved its default policy as Snapshot.
func (d *StackDeployer) DeleteStackResourcesForTest(
	ctx context.Context, stackName string,
) []CFNResourceDeletion {
	stack, err := d.loadStack(ctx, stackName)
	if err != nil || stack == nil {
		return nil
	}
	return d.deleteStackResources(ctx, stack, stackName, cfnDeleteStackOp)
}

// PersistStackForTest overwrites a stack's persisted record.
//
// It exists to reproduce a record written by an earlier release — a template the current
// request-level validation would refuse (#1420) — which no request can now produce.
func (d *StackDeployer) PersistStackForTest(ctx context.Context, s CFNStackState) error {
	return d.persistStack(ctx, s)
}

// CFNResourceStatusForTest wraps cfnResourceStatus, the status DescribeStackResources and
// DescribeStackEvents both report for one resource.
func CFNResourceStatusForTest(s CFNStackState, r DeployedResource) (string, string) {
	return cfnResourceStatus(s, r)
}

// CFNStackEventForTest is the derived stack event, aliased so an external test can
// read its members. The type stays unexported in the package proper: it is a wire
// shape, and the only supported way to reach one is DescribeStackEvents.
type CFNStackEventForTest = cfnStackEvent

// CFNDeriveStackEventsForTest wraps cfnDeriveStackEvents (#501).
//
// The derivation is a pure function of a stack record, and exercising it directly
// is what pins the parts the wire cannot vary: a rollback whose sweep left some
// resources deleted and others failed, an UPDATE_ROLLBACK_FAILED stack, and a
// record restored from a snapshot that has no Status at all. Reaching those
// through CreateStack would mean engineering a failure for each.
func CFNDeriveStackEventsForTest(s CFNStackState, stackID string) []CFNStackEventForTest {
	return cfnDeriveStackEvents(s, stackID)
}

// CFNPaginateEventsForTest wraps cfnPaginateEvents, so the page boundary can be
// asserted without deploying a template of more than CFNStackEventsPageSizeForTest
// resources.
//
// The refusal is returned as well as the page, because #1086 made an unissued token an
// error here and a wrapper that dropped it would let the reversal look like an empty page.
func CFNPaginateEventsForTest(events []CFNStackEventForTest, token string) ([]CFNStackEventForTest, string, *AWSError) {
	return cfnPaginateEvents(events, token)
}

// CFNStackEventsPageSizeForTest is the DescribeStackEvents page size, so a test
// builds a page boundary from the value the code uses rather than a second copy of
// it.
const CFNStackEventsPageSizeForTest = cfnStackEventsPageSize

// CFNGeneratedNameSuffixLenForTest is the width of the derived suffix on a
// generated physical name, so an external test can split a name into its
// {stack}-{logical} prefix and its suffix without hard-coding the width.
const CFNGeneratedNameSuffixLenForTest = cfnGeneratedNameSuffixLen

// CFNGeneratedNameForTest exposes cfnGeneratedName so the constraint arithmetic
// (truncation, charset, lowercasing) can be asserted directly, rather than only
// through the resource types that happen to reach it from a template.
func CFNGeneratedNameForTest(accountID, region, stackName, resType, logicalID string) string {
	return cfnGeneratedName(&cfnContext{
		accountID: accountID,
		region:    region,
		stackName: stackName,
	}, resType, logicalID)
}

// CFGSvcCFNRecordingGroupForTest and CFGSvcCFNRecordingModeForTest expose the two
// CloudFormation-to-API translations for AWS Config's configuration recorder, so a
// test can assert the *emitted* wire keys.
//
// Asserting through the service instead would not do it: substrate decodes the
// request with encoding/json, which matches field names case-insensitively, so an
// UpperCamel body decodes into the same struct as a lowerCamel one and the two are
// indistinguishable downstream. Real Config is case-sensitive, and the request body
// is what an exported event log replays against AWS, so the keys have to be pinned
// where they are produced.
func CFGSvcCFNRecordingGroupForTest(v interface{}) map[string]interface{} {
	return cfgsvcCFNRecordingGroup(v, nil)
}

// CFGSvcCFNRecordingModeForTest exposes cfgsvcCFNRecordingMode — see
// CFGSvcCFNRecordingGroupForTest for why the emitted keys are asserted directly.
func CFGSvcCFNRecordingModeForTest(v interface{}) map[string]interface{} {
	return cfgsvcCFNRecordingMode(v, nil)
}

// IAMMemberListForTest wraps iamMemberList for external tests.
func IAMMemberListForTest(params map[string]string, prefix string) []string {
	return iamMemberList(params, prefix)
}

// IAMMemberStructsForTest wraps iamMemberStructs for external tests.
func IAMMemberStructsForTest(params map[string]string, prefix string) []map[string]string {
	return iamMemberStructs(params, prefix)
}

// IAMMemberTagsForTest wraps iamMemberTags for external tests.
func IAMMemberTagsForTest(params map[string]string) []IAMTag { return iamMemberTags(params) }

// IAMScalarParamsForTest is a struct holding one of each string-tolerant IAM scalar,
// for external tests of the query-protocol scalar decoding (#642).
type IAMScalarParamsForTest struct {
	// Count is an integer parameter, standing in for MaxItems.
	Count iamInt `json:"Count"`

	// Flag is a boolean parameter, standing in for OnlyAttached.
	Flag iamBool `json:"Flag"`

	// Nested is a list of structures holding a scalar, standing in for a shape whose
	// scalar is not a top-level member. It exists to pin how far iamParamField
	// resolves a name (#787).
	Nested []struct {
		// Count is a scalar one level down from the body's top level.
		Count iamInt `json:"Count"`
	} `json:"Nested"`
}

// IAMScalarValuesForTest returns the decoded scalars as plain Go values.
func (p IAMScalarParamsForTest) IAMScalarValuesForTest() (int, bool) {
	return p.Count.Int(), p.Flag.Bool()
}

// ParseIAMBodyForTest wraps parseIAMBody for external tests, so the whole
// body-decoding path — including the parameter-naming error message — is testable
// from package emulator_test.
func ParseIAMBodyForTest(body []byte, dst any) error { return parseIAMBody(body, dst) }

// ParseBlockDeviceMappingsForTest wraps ec2ParseBlockDeviceMappings so the
// BlockDeviceMapping.N reader is testable in isolation, including the prefix that
// lets one parser serve both RunInstances and a launch template (#666).
func ParseBlockDeviceMappingsForTest(params map[string]string, prefix string) []EC2BlockDeviceMapping {
	return ec2ParseBlockDeviceMappings(params, prefix)
}

// LaunchVolumesForTest wraps ec2LaunchVolumesFor, taking the two instance fields the
// resolution actually reads rather than a whole EC2Instance, so a test states only
// what it is asserting about. The AMI records no root device and no mapping, so either root
// spelling configures the root; [LaunchVolumesFromImageForTest] names the AMI.
func LaunchVolumesForTest(instanceID, availabilityZone string, mappings []EC2BlockDeviceMapping) []EC2Volume {
	return LaunchVolumesFromImageForTest(instanceID, availabilityZone, EC2Image{}, nil, mappings)
}

// LaunchVolumesFromImageForTest is [LaunchVolumesForTest] for a launch from img, whose mapping's
// snapshots resolve from snapshots. The mappings are completed from img's devices first, as
// RunInstances completes them, and the root device the instance records is returned beside the
// volumes.
func LaunchVolumesFromImageForTest(
	instanceID, availabilityZone string,
	img EC2Image,
	snapshots []EC2Snapshot,
	mappings []EC2BlockDeviceMapping,
) []EC2Volume {
	vols, _ := LaunchVolumesAndRootForTest(instanceID, availabilityZone, img, snapshots, mappings)
	return vols
}

// LaunchVolumesAndRootForTest is [LaunchVolumesFromImageForTest], returning the root device name
// the launched instance records too.
func LaunchVolumesAndRootForTest(
	instanceID, availabilityZone string,
	img EC2Image,
	snapshots []EC2Snapshot,
	mappings []EC2BlockDeviceMapping,
) ([]EC2Volume, string) {
	inst := &EC2Instance{
		InstanceID:       instanceID,
		AvailabilityZone: availabilityZone,
		AccountID:        "123456789012",
		Region:           "us-east-1",
	}
	resolve := func(id string) (EC2Snapshot, bool) {
		for _, snap := range snapshots {
			if snap.SnapshotID == id {
				return snap, true
			}
		}
		return EC2Snapshot{}, false
	}
	image := ec2ImageDevicesFor(img, resolve)
	mappings = ec2InheritImageDevices(mappings, image)
	return ec2LaunchVolumesFor(NewIDMint("launch-volumes-for-test"), inst, mappings, image, nil, "2026-01-01T00:00:00Z"),
		image.rootFor(mappings)
}

// RequestTagKeysForTest wraps requestTagKeys for external tests.
//
// The sorted order it produces cannot be observed through any API surface: every
// operator that reads aws:TagKeys is set-semantic, so reordering the slice changes no
// decision. What it does change is whether the same request produces the same
// recorded context twice, since three of addRequestTags' arms iterate a Go map — so
// this is the only place the ordering can be asserted at all, the same reason
// S3PersistedContentEncodingForTest exists (#690).
func RequestTagKeysForTest(condCtx map[string]string) []string { return requestTagKeys(condCtx) }

// AddRequestTagsForTest wraps addRequestTags, returning the aws:RequestTag entries it
// reads out of a request together with the aws:TagKeys value derived from them. It
// pairs the two halves the way CheckAccess does, so a test can assert that a service
// arm feeds both without going through a whole authorized request.
func AddRequestTagsForTest(req *AWSRequest) (map[string]string, []string) {
	tags := make(map[string]string)
	addRequestTags(tags, req)
	return tags, requestTagKeys(tags)
}

// --- IAM state keys (#737) -------------------------------------------------
//
// A test that seeds IAM state directly needs to spell the same key the plugin
// does, and since #737 that key carries an account. Exporting the builders is
// what keeps a test from hardcoding the layout: when the layout changes again,
// the tests move with the production code instead of drifting into addressing
// keys nothing reads.

// IAMUserKeyForTest wraps iamUserKey for external tests.
func IAMUserKeyForTest(accountID, userName string) string { return iamUserKey(accountID, userName) }

// IAMRoleKeyForTest wraps iamRoleKey for external tests.
func IAMRoleKeyForTest(accountID, roleName string) string { return iamRoleKey(accountID, roleName) }

// IAMGroupKeyForTest wraps iamGroupKey for external tests.
func IAMGroupKeyForTest(accountID, groupName string) string {
	return iamGroupKey(accountID, groupName)
}

// IAMPolicyKeyForTest wraps iamPolicyKey for external tests. The account comes from
// the ARN, as it does in production.
func IAMPolicyKeyForTest(arn string) string { return iamPolicyKey(arn) }

// IAMPolicyPrefixForTest wraps iamPolicyPrefix for external tests.
func IAMPolicyPrefixForTest(accountID string) string { return iamPolicyPrefix(accountID) }

// IAMAttachedPoliciesKeyForTest wraps iamAttachedPoliciesKey for external tests.
func IAMAttachedPoliciesKeyForTest(accountID, kind, name string) string {
	return iamAttachedPoliciesKey(accountID, kind, name)
}

// IAMAttachedPoliciesPrefixForTest wraps iamAttachedPoliciesPrefix for external tests.
func IAMAttachedPoliciesPrefixForTest(accountID, kind string) string {
	return iamAttachedPoliciesPrefix(accountID, kind)
}

// IAMInlinePolicyKeyForTest wraps iamInlinePolicyKey for external tests.
func IAMInlinePolicyKeyForTest(accountID, kind, entityName, policyName string) string {
	return iamInlinePolicyKey(accountID, kind, entityName, policyName)
}

// --- SQS state keys (#1088) ------------------------------------------------
//
// Exported for the same reason the IAM builders above are, and with the same history behind it: six
// tests spelled `"queue:" + account + "/" + name` by hand, so when #1088 put the Region in the key
// each of them had to be found and edited rather than moving with the production code. Anything
// seeding or reading SQS state directly builds its key from these two.

// SQSQueueStateKeyForTest wraps sqsQueueStateKey for external tests.
func SQSQueueStateKeyForTest(accountID, region, name string) string {
	return sqsQueueStateKey(accountID, region, name)
}

// SQSQueueKeyComponentForTest wraps sqsQueueKeyComponent for external tests, for the `msg:`,
// `msg_ids:` and `fifo_dedup:` keys that carry the same triple under a different prefix.
func SQSQueueKeyComponentForTest(accountID, region, name string) string {
	return sqsQueueKeyComponent(accountID, region, name)
}

// IAMInlinePolicyNamesKeyForTest wraps iamInlinePolicyNamesKey for external tests.
func IAMInlinePolicyNamesKeyForTest(accountID, kind, entityName string) string {
	return iamInlinePolicyNamesKey(accountID, kind, entityName)
}

// IAMGroupUsersKeyForTest wraps iamGroupUsersKey for external tests.
func IAMGroupUsersKeyForTest(accountID, groupName string) string {
	return iamGroupUsersKey(accountID, groupName)
}

// IAMUserGroupsKeyForTest wraps iamUserGroupsKey for external tests.
func IAMUserGroupsKeyForTest(accountID, userName string) string {
	return iamUserGroupsKey(accountID, userName)
}

// IAMAccessKeyKeyForTest wraps iamAccessKeyKey for external tests. It takes no
// account: an access key ID determines one, so the record carries it instead.
func IAMAccessKeyKeyForTest(accessKeyID string) string { return iamAccessKeyKey(accessKeyID) }

// IAMInstanceProfileKeyForTest wraps iamInstanceProfileKey for external tests.
func IAMInstanceProfileKeyForTest(accountID, name string) string {
	return iamInstanceProfileKey(accountID, name)
}

// IAMUserPrefixForTest wraps iamUserPrefix for external tests.
func IAMUserPrefixForTest(accountID string) string { return iamUserPrefix(accountID) }

// IAMRolePrefixForTest wraps iamRolePrefix for external tests.
func IAMRolePrefixForTest(accountID string) string { return iamRolePrefix(accountID) }

// IAMGroupPrefixForTest wraps iamGroupPrefix for external tests.
func IAMGroupPrefixForTest(accountID string) string { return iamGroupPrefix(accountID) }

// IAMInstanceProfilePrefixForTest wraps iamInstanceProfilePrefix for external tests.
func IAMInstanceProfilePrefixForTest(accountID string) string {
	return iamInstanceProfilePrefix(accountID)
}

// ELBTagsByARNForTest wraps elbLoadTagsByARN for external tests, so a test can assert what
// a create or a tagging call actually persisted rather than re-reading it through
// DescribeTags — which would let a bug in the reader hide a bug in the writer.
func ELBTagsByARNForTest(state StateManager, accountID, region, arn string) ([]ELBTag, error) {
	return elbLoadTagsByARN(state, accountID+"/"+region, arn)
}

// CBORPairForTest is one member of a map built by [CBORMapForTest].
type CBORPairForTest struct {
	// Key is the member name.
	Key string

	// Value is the member's value.
	Value any
}

// CBORMapForTest builds the codec's ordered map type from pairs, so an external test can
// pin the bytes of a structure without cborMap itself being exported. Order is preserved,
// which is the property under test.
func CBORMapForTest(pairs ...CBORPairForTest) any {
	m := make(cborMap, 0, len(pairs))
	for _, p := range pairs {
		m = append(m, cborEntry(p))
	}
	return m
}

// CBOREncodeForTest wraps cborEncode for external tests, which is where the wire bytes are
// asserted.
func CBOREncodeForTest(v any) ([]byte, error) { return cborEncode(v) }

// CBORDecodeForTest wraps cborDecode for external tests.
func CBORDecodeForTest(data []byte) (any, error) { return cborDecode(data) }

// CWNormalizeInputForTest wraps cwNormalizeInput, returning the flattened parameter map.
//
// The flattening is where a JSON or CBOR request becomes something a handler can read, so
// a test asserts the query-form keys it produces rather than the handler's behavior over
// them (#785).
func CWNormalizeInputForTest(protocol WireProtocol, body []byte) (map[string]string, error) {
	req := &AWSRequest{Protocol: protocol, Body: body}
	if err := cwNormalizeInput(req); err != nil {
		return nil, err
	}
	return req.Params, nil
}

// CWRespondForTest renders a DescribeAlarms-shaped response over alarms in the given
// protocol, returning the response's status, body and headers.
//
// Going through [CWAlarm] rather than exposing the neutral document keeps cwDoc internal
// while still exercising every part of it: nested structures, lists of structures, lists
// of strings, a double, two integers, a boolean, and members that are absent rather than
// empty.
func CWRespondForTest(protocol WireProtocol, operation, requestID string, alarms []CWAlarm) (int, []byte, map[string]string, error) {
	req := &AWSRequest{Protocol: protocol}
	resp, err := cwRespond(req, operation, requestID, cwDoc{}.with("MetricAlarms", cwAlarmList(alarms)))
	if err != nil {
		return 0, nil, nil, err
	}
	return resp.StatusCode, resp.Body, resp.Headers, nil
}

// CWUnitResponseForTest wraps cwUnitResponse, the answer for the six CloudWatch
// operations whose modeled output is smithy.api#Unit.
func CWUnitResponseForTest(protocol WireProtocol, operation, requestID string) (int, []byte, map[string]string, error) {
	req := &AWSRequest{Protocol: protocol}
	resp, err := cwUnitResponse(req, operation, requestID)
	if err != nil {
		return 0, nil, nil, err
	}
	return resp.StatusCode, resp.Body, resp.Headers, nil
}

// CWXMLTextForTest wraps cwXMLText, which renders a scalar as query-protocol character
// data. Exported separately because timestamps and blobs appear in CloudWatch's model but
// not in any response substrate currently builds.
func CWXMLTextForTest(v any) (string, error) { return cwXMLText(v) }

// CWParamTextForTest wraps cwParamText, the same scalars in the query form's request
// spelling.
func CWParamTextForTest(v any) (string, error) { return cwParamText(v) }

// AuthzActionResourceTypesForTest wraps authzActionResourceTypes, the reader for the
// generated Service Reference Information table (authz_reference_gen.go).
func AuthzActionResourceTypesForTest(service, operation string) ([]string, bool) {
	return authzActionResourceTypes(service, operation)
}

// AuthzActionSupportsResourceTypeForTest wraps authzActionSupportsResourceType, the gate
// that decides whether an operation may be authorized against a resource at all.
func AuthzActionSupportsResourceTypeForTest(service, operation, resourceType string) bool {
	return authzActionSupportsResourceType(service, operation, resourceType)
}

// AuthzResourceARNFormatsForTest wraps authzResourceARNFormats, AWS's documented ARN
// shapes for a resource type.
func AuthzResourceARNFormatsForTest(service, resourceType string) ([]string, bool) {
	return authzResourceARNFormats(service, resourceType)
}

// ResourceTypeMatchesForTest wraps resourceTypeMatches, the ResourceTypeFilters comparison
// GetResources applies to every scanned ARN.
//
// It is exported because the property under test is about ARN *shapes*, not about resources: the
// filter has to read a type out of a slash-delimited portion, a colon-delimited one, one behind a
// leading slash, and one that embeds no type at all. Reaching every shape through the wire would mean
// creating a resource in six services to assert one string comparison, and two of the shapes — an S3
// bucket whose name begins with "bucket", a malformed ARN — cannot be created at all. #936 is
// precisely a defect in that comparison, so it is pinned where it lives.
func ResourceTypeMatchesForTest(arn string, filters []string) bool {
	return resourceTypeMatches(arn, filters)
}

// TaggingResolveARNForTest wraps (*TaggingPlugin).resolveARN, the tagging API's ARN-to-state-key
// resolver.
//
// It is exported so a guard table can assert *where* an ARN is refused rather than only that it
// is. Both halves of the request path — a resolver that has no arm for the type, and a merge that
// finds no record at the key — answer a FailedResourcesMap entry over the wire, so a row that was
// refused by the resolver and is now refused by the merge, because its type gained an arm, stays
// green while no longer guarding the thing it is named for. That is #939, and three rows had gone
// stale that way before it was caught by reading a log line.
//
// The state manager is a parameter because one arm — elasticloadbalancing — resolves an ARN by
// finding the record it names rather than by building a key, so a zero-value plugin is no longer
// enough to call the resolver (#863). Passing nil is safe for every other arm and for an ELB ARN
// refused before the lookup, which is what the guard table exercises; a row that needs the lookup
// passes a real state manager.
//
// The caller's account is fixed at [TaggingResolveTestAccount]. Only an arm whose ARN format carries
// no account reads it (API Gateway, #1307), so a row exercising any other arm cannot depend on it.
func TaggingResolveARNForTest(state StateManager, arn string) (ns, key string, err error) {
	return (&TaggingPlugin{state: state}).resolveARN(arn, TaggingResolveTestAccount)
}

// TaggingResolveTestAccount is the caller's account [TaggingResolveARNForTest] resolves with.
const TaggingResolveTestAccount = "123456789012"

// MergeResourceTagsForTest wraps mergeResourceTags with the quota mode chosen by the caller, the
// tagging API's and the CloudFormation deployer's shared tag writer.
//
// It is exported so a test can assert that the two modes differ on the same record, which is the one
// claim the wire cannot make: both deployer call sites pass skipTagQuota, and no CloudFormation
// template in the tree brings a resource near a tag quota, so nothing over the wire distinguishes a
// gate scoped to the tagging API from one that is simply absent (#1000).
func MergeResourceTagsForTest(
	state StateManager, ns, key string,
	addTags map[string]string, removeKeys []string, enforceQuota bool,
) error {
	mode := skipTagQuota
	if enforceQuota {
		mode = enforceTagQuota
	}
	return mergeResourceTags(context.Background(), nil, state, ns, key, addTags, removeKeys, mode)
}

// ELBResourceKindFromARNForTest wraps elbResourceKindFromARN, which classifies an ELBv2 ARN as
// one of the four taggable kinds.
//
// It is exported so a test can assert that the pre-#774 nested listener and rule ARNs an earlier
// version recorded are still recognized alongside the flat ones AWS publishes — a property no
// request-level assertion can reach, because nothing mints the old shape any more.
func ELBResourceKindFromARNForTest(arn string) string {
	return elbResourceKindFromARN(arn)
}

// EC2TaggableARNTypeForTest resolves an EC2 resource ID to the ARN type
// [ec2TaggableResource] gives it, or "" for a prefix it does not recognize.
//
// The type is what the authorization reference is consulted with, so a test can sweep
// every prefix substrate resolves and assert AWS publishes the type it names.
func EC2TaggableARNTypeForTest(id string) string {
	target, ok := ec2TaggableResource(NewMemoryStateManager(),
		&RequestContext{AccountID: "123456789012", Region: "us-east-1"}, id)
	if !ok {
		return ""
	}
	return target.arnType
}

// EC2AuthzNamedResourceARNsForTest returns the ARNs [ec2AuthzNamedResources] resolves for an
// operation and its parameters, in the order the decision walks them.
//
// It exists for the one case the plugin cannot reach: an operation AWS's reference does not
// publish cannot be dispatched, since substrate does not route it, yet the resolver's answer
// for such an operation is exactly what stops a stale snapshot from widening a grant (#762).
func EC2AuthzNamedResourceARNsForTest(state StateManager, operation string, params map[string]string) []string {
	reqCtx := &RequestContext{AccountID: "123456789012", Region: "us-east-1"}
	resources := ec2AuthzNamedResources(state, reqCtx, &AWSRequest{
		Service:   "ec2",
		Operation: operation,
		Params:    params,
	})
	arns := make([]string, 0, len(resources))
	for _, r := range resources {
		arns = append(arns, r.ARN)
	}
	return arns
}

// AuthzPrincipalContextForTest returns the condition keys [authzPrincipalContext] publishes
// for a principal, in a fresh map.
//
// It is how a test distinguishes an *absent* key from an empty one, which is the whole of
// the fallback contract for `aws:userid`: a policy testing it with `Null` inverts on the
// difference, and a decision test that only asserted allow/deny would pass either way (#771).
func AuthzPrincipalContextForTest(principal *Principal) map[string]string {
	ctx := make(map[string]string)
	authzPrincipalContext(ctx, principal)
	return ctx
}

// IAMPrincipalTagsForTest wraps iamPrincipalTags, the per-request read of the tags on the
// entity a principal ARN names.
func IAMPrincipalTagsForTest(state StateManager, principalARN string) map[string]string {
	return iamPrincipalTags(context.Background(), state, principalARN)
}

// IAMEntityForPrincipalARNForTest wraps iamEntityForPrincipalARN, returning the account, kind
// and friendly name a principal ARN resolves to and whether it names an entity at all.
//
// Exported because the two arms disagree deliberately — a user or role ARN's name is its
// *last* segment while an assumed-role ARN's is its *first*, since that form carries no path
// (#801) — and a decision test cannot tell "resolved to nothing" from "resolved and was
// permitted": both allow.
func IAMEntityForPrincipalARNForTest(principalARN string) (account, kind, name string, ok bool) {
	entity, found := iamEntityForPrincipalARN(principalARN)
	return entity.Account, entity.Kind, entity.Name, found
}

// IAMCallerUserNameForTest wraps iamCallerUserName, the user an operation acts on when its
// UserName parameter is absent.
func IAMCallerUserNameForTest(principal *Principal) string {
	return iamCallerUserName(&RequestContext{Principal: principal})
}

// AuthzServiceActionResourcesForTest returns every action AWS's reference publishes for a
// service, mapped to the resource types it publishes for that action.
//
// It reads the generated map directly, which [authzActionResourceTypes]' own file forbids
// production code from doing — the point of that rule is that the *meaning* of an absent key
// stays in one place, and enumeration asks nothing about absence. A test needs the enumeration
// to check the other direction of #770's claim: that every IAM action AWS publishes no resource
// types for is absent from [iamAuthzOperationResource]. Asserting only the rows that exist
// would pass a table that had quietly acquired a row for ListUsers.
func AuthzServiceActionResourcesForTest(service string) map[string][]string {
	prefix := service + ":"
	actions := make(map[string][]string)
	for key, types := range authzActionResources {
		if operation, ok := strings.CutPrefix(key, prefix); ok {
			actions[operation] = types
		}
	}
	return actions
}

// AuthzResourceARNsForTest returns the resource ARNs [AuthController.buildResourceARNs]
// decides a request against.
//
// It is the generic gate's half of #770's both-doors invariant: the same request put to
// [IAMAuthzResourceForTest] must produce the same string, or one policy gets two answers
// depending on which door the caller arrived at.
func AuthzResourceARNsForTest(a *AuthController, reqCtx *RequestContext, req *AWSRequest) []string {
	resources := a.buildResourceARNs(reqCtx, req)
	arns := make([]string, 0, len(resources))
	for _, res := range resources {
		arns = append(arns, res.ARN)
	}
	return arns
}

// IAMAuthzResourceForTest wraps [IAMPlugin.authzResource], the resource every gate inside the
// IAM plugin passes — the plugin door's half of the same invariant. It answers the ARN, which
// is what that invariant is about; [IAMAuthzResourceTagsForTest] answers the tags beside it.
func IAMAuthzResourceForTest(p *IAMPlugin, reqCtx *RequestContext, req *AWSRequest) string {
	return p.authzResource(reqCtx, req).ARN
}

// IAMAuthzResourceTagsForTest answers the tags the plugin door publishes for a request, and
// [AuthzResourceTagsForTest] the ones the generic gate does.
//
// They are the same invariant as the ARN, one condition key over: a tag read at one door and
// not the other means one policy gets two answers depending on which door the caller arrived
// at, which is what #804 was on the resource side of (#770).
func IAMAuthzResourceTagsForTest(p *IAMPlugin, reqCtx *RequestContext, req *AWSRequest) map[string]string {
	return p.authzResource(reqCtx, req).Tags
}

// AuthzResourceTagsForTest returns the tags the generic gate pairs with each resource a
// request names, in the same order as [AuthzResourceARNsForTest].
func AuthzResourceTagsForTest(a *AuthController, reqCtx *RequestContext, req *AWSRequest) []map[string]string {
	resources := a.buildResourceARNs(reqCtx, req)
	tags := make([]map[string]string, 0, len(resources))
	for _, res := range resources {
		tags = append(tags, res.Tags)
	}
	return tags
}

// IAMAuthzAccountResourceARNForTest wraps iamAuthzAccountResourceARN, the resource an IAM
// request whose own resource substrate cannot resolve is decided against.
func IAMAuthzAccountResourceARNForTest(accountID string) string {
	return iamAuthzAccountResourceARN(accountID)
}

// IAMOIDCProviderARNForTest wraps iamOIDCProviderARN for external tests.
func IAMOIDCProviderARNForTest(accountID, hostPath string) string {
	return iamOIDCProviderARN(accountID, hostPath)
}

// IAMSAMLProviderARNForTest wraps iamSAMLProviderARN for external tests.
func IAMSAMLProviderARNForTest(accountID, name string) string {
	return iamSAMLProviderARN(accountID, name)
}

// IAMInstanceProfileARNForTest wraps iamInstanceProfileARN, which joined the other four
// minters with #770.
func IAMInstanceProfileARNForTest(accountID, path, name string) string {
	return iamInstanceProfileARN(accountID, path, name)
}

// IAMAuthzResourceRowForTest is one row of [iamAuthzOperationResource], flattened into
// exported fields so a test outside the package can sweep the whole table.
type IAMAuthzResourceRowForTest struct {
	// Operation is the row's key.
	Operation string
	// Type is the resource type AWS publishes for the action, or "" for a row whose parameter
	// carries a finished ARN of varying type.
	Type string
	// NameParams are the request parameters that may carry the resource's name.
	NameParams []string
	// CallerIsResource reports that an absent name means the calling user.
	CallerIsResource bool
}

// IAMAuthzOperationResourceRowsForTest returns every row of [iamAuthzOperationResource].
//
// The order is unspecified, matching the map it comes from: every assertion written against it
// is per row or a set membership, so nothing may depend on the runtime's iteration order.
func IAMAuthzOperationResourceRowsForTest() []IAMAuthzResourceRowForTest {
	rows := make([]IAMAuthzResourceRowForTest, 0, len(iamAuthzOperationResource))
	for operation, ref := range iamAuthzOperationResource {
		rows = append(rows, IAMAuthzResourceRowForTest{
			Operation:        operation,
			Type:             ref.Type,
			NameParams:       ref.NameParams,
			CallerIsResource: ref.CallerIsResource,
		})
	}
	return rows
}

// PayloadPathsForTest returns every file path in the S3 plugin's payload filesystem,
// sorted. It reports the paths rather than the bytes, which is all an assertion about
// a reset needs.
//
// Exported because the payloads are unobservable through the wire by construction:
// every read of the filesystem is gated on object metadata the state manager holds,
// so after a reset no request can tell an emptied filesystem from one still holding
// the previous run's bytes. That is why the leak in #902 went unnoticed, and it is
// why asserting on it needs a way in from outside. The payloads a test asserts on are
// still written by a real PutObject, so #765's rule — that a helper writing state
// directly cannot prove anything about the owning service — is not in play.
func (p *S3Plugin) PayloadPathsForTest() ([]string, error) {
	var paths []string
	err := afero.Walk(p.fs, "/", func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			paths = append(paths, path)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk s3 payload filesystem: %w", err)
	}
	sort.Strings(paths)
	return paths, nil
}

// S3BodyPathForTest returns the payload-filesystem path of the body of the current
// object at key in bucket, so a test asserting on the filesystem names the file the
// plugin writes rather than a path it would never write (#1755).
func S3BodyPathForTest(bucket, key string) string { return s3BodyPath(bucket, key) }

// S3VersionBodyPathForTest returns the payload-filesystem path of the body of version
// versionID of key in bucket.
func S3VersionBodyPathForTest(bucket, key, versionID string) string {
	return s3VersionBodyPath(bucket, key, versionID)
}

// OwnsFilesystemForTest reports whether the S3 plugin created its own payload
// filesystem rather than being handed one as Options["filesystem"] — the condition
// [S3Plugin.ResetForRun] empties it on.
func (p *S3Plugin) OwnsFilesystemForTest() bool { return p.ownsFS }

// KeyLockHeldForTest reports whether some writer holds the per-key lock guarding
// bucket/key. It probes with TryLock and releases the stripe if the probe took it.
func (p *S3Plugin) KeyLockHeldForTest(bucket, key string) bool {
	mu := p.keyLocks.stripe(bucket, key)
	if mu.TryLock() {
		mu.Unlock()
		return false
	}
	return true
}

// ESMPollerCountForTest returns the number of event-source mappings [LambdaPlugin.RunDue]
// polls: the enabled SQS mappings it has been told about and not yet told to forget.
func (p *LambdaPlugin) ESMPollerCountForTest() int {
	p.esmMu.Lock()
	defer p.esmMu.Unlock()
	return len(p.esmActive)
}

// CheckReplayGatesForTest runs the four pre-plugin gates a [ReplayPipeline] holds and
// reports the step that refused ("" when none did), the refusal, and any latency a
// fault rule asked for.
//
// Exported because the gate is what #833 added and what it decides is otherwise only
// observable through a whole replay: a quota or consistency refusal is *expected to be
// absent* on replay, and a test that asserted its absence by replaying could not tell
// "the controller was consulted and exempted the request" from "the controller was
// never reached" — which is the exact confusion that left three isReplaying guards
// unreachable for as long as they existed.
func CheckReplayGatesForTest(p ReplayPipeline, reqCtx *RequestContext, req *AWSRequest) (string, time.Duration, error) {
	out := p.gates().check(reqCtx, req)
	return string(out.step), out.latency, out.err
}

// RewindFaultsForTest returns the controller to its armed state, as a replay does at
// its start. It is exported so a test can assert the rewind's effect on
// [FaultController.GetConfig] directly, rather than only through the replay that calls
// it (#833).
func RewindFaultsForTest(f *FaultController) { f.rewindForReplay() }

// ReplayBodyDifference is one difference from a response-body comparison, in the
// shape a test asserts on: the [EventDifference.Field] the replay engine would
// record and the two values.
type ReplayBodyDifference struct {
	// Field is the value bodyDifferenceField renders for the difference's path.
	Field string

	// Expected is the value the recorded body carries.
	Expected interface{}

	// Actual is the value the replayed body carries.
	Actual interface{}
}

// CompareResponseBodiesForTest compares two response bodies the way replay
// verification does and returns the differences.
//
// Exported because the comparison is worth testing on a pair of bodies rather than
// only through a whole replay: the normalisation policy #817 asks to have stated —
// JSON member order ignored, XML indentation ignored, collection order and every
// minted identifier reported — is a claim about specific pairs of documents, and a
// recording cannot be made to contain most of them on demand.
func CompareResponseBodiesForTest(recorded, replayed []byte) []ReplayBodyDifference {
	diffs := responseBodyDifferences(&AWSResponse{Body: recorded}, &AWSResponse{Body: replayed})
	out := make([]ReplayBodyDifference, 0, len(diffs))
	for _, d := range diffs {
		out = append(out, ReplayBodyDifference{
			Field:    bodyDifferenceField(d.path),
			Expected: d.expected,
			Actual:   d.actual,
		})
	}
	return out
}

// ReplayBodyDiffLimitForTest is the per-body cap on reported differences, so a test
// asserting the truncation marker does not restate the constant.
func ReplayBodyDiffLimitForTest() int { return replayBodyDiffLimit }

// ReplayBodyDiffTruncatedForTest is the Actual value of the difference appended when
// a comparison stops at the cap.
func ReplayBodyDiffTruncatedForTest() string { return replayBodyDiffTruncated }

// ReplayBodyMemberAbsentForTest is the value reported for a side that has no member,
// element or attribute at a path.
func ReplayBodyMemberAbsentForTest() string { return bodyMemberAbsent }

// S3AccountingPrefixForTest returns the S3 bucket and the accounting prefix a
// request's request-rate counts against.
//
// Exported because the rule is substrate's own choice (#818) and worth asserting
// directly: the key-to-prefix mapping is a claim about paths, and reaching every
// case through the gate would take one server call per case to assert something the
// derivation states in one line.
func S3AccountingPrefixForTest(req *AWSRequest) (bucket, prefix string) {
	return s3AccountingPrefix(req)
}

// S3PrefixRateRuleKeysForTest returns the two [QuotaConfig.Rules] keys that carry
// S3's published per-prefix ceilings, read and write in that order.
func S3PrefixRateRuleKeysForTest() (read, write string) {
	return s3RateRuleKey(s3RateRead), s3RateRuleKey(s3RateWrite)
}

// S3PrefixRateDefaultsForTest returns the published per-prefix request-rate
// ceilings, so a test asserting the built-in rules does not restate the figures.
func S3PrefixRateDefaultsForTest() (read, write float64) {
	return s3PrefixReadRequestsPerSecond, s3PrefixWriteRequestsPerSecond
}

// DefaultQuotaRulesForTest returns the built-in rate limits.
func DefaultQuotaRulesForTest() map[string]RateRule { return defaultQuotaRules() }

// CFNDecodeRecordTagsForTest wraps cfnDecodeRecordTags, which reads the tag member off a stored
// record for #764's stack-tag propagation.
//
// Exported because one of the shapes it has to read is unreachable through the deploy path.
// Reconciliation only compares against an existing tag set on a *second* deployment, and the one
// record in the tree spelling its members `TagKey`/`TagValue` belongs to a KMS key, whose
// `UpdateStack` mints a new key rather than reusing the one a caller could have tagged — so the
// reconciliation never sees the record whose shape is at issue. The end-to-end assertion for the
// same defect goes through an SNS topic and an SSM parameter, whose identities do survive an update;
// this covers the spelling that one cannot reach (#819).
func CFNDecodeRecordTagsForTest(member []byte) map[string]string {
	return cfnDecodeRecordTags(member)
}

// CFNStampConfigResourceForTest wraps cfnStampConfigResource, the AWS Config arm of #819's stamp.
//
// CFNPropagateConfigStackTagsForTest wraps its #764 counterpart. Both are exported for the same
// reason, and it is the reason [CFNDecodeRecordTagsForTest] gives: each opens with two guards no
// template can reach. A recorder's and a rule's ARN is read back from the service at deploy time, so
// a resource that deployed always has one and always resolves — an empty ARN means the read-back
// failed and an unresolvable one means somebody deleted the resource between two runs. Both are
// nonetheless contracts rather than dead code: each answers `(false, nil)`, which the deployer
// renders as "skipped in silence", so a stack is never failed by a resource its own bookkeeping
// cannot reach. Asserting that here is what keeps a later `return true, err` from turning a deleted
// Config rule into a failed `UpdateStack`.
func CFNStampConfigResourceForTest(
	state StateManager, reqCtx *RequestContext, dr DeployedResource, tags []EC2Tag,
) (bool, error) {
	return cfnStampConfigResource(state, reqCtx, dr, tags)
}

// CFNPropagateConfigStackTagsForTest wraps cfnPropagateConfigStackTags — see
// [CFNStampConfigResourceForTest] for why both are exported.
func CFNPropagateConfigStackTagsForTest(
	state StateManager, reqCtx *RequestContext, dr DeployedResource, prev, next map[string]string,
) (bool, error) {
	return cfnPropagateConfigStackTags(state, reqCtx, dr, prev, next)
}

// AthenaStateNamespaceForTest is the state namespace the Athena plugin keeps its records in.
//
// Exported so #1086's ordering assertion can count the reads the Athena listings make and no others.
// Athena's index loader reports a store failure as an empty index, so the sealed-store assertion the
// other sites use cannot tell the two orderings apart there; counting can, but only if the server's own
// authorization reads — which happen in the iam namespace before any plugin is dispatched to — are
// excluded. The namespace comes from the plugin's own constant rather than being spelled in the test.
func AthenaStateNamespaceForTest() string {
	return athenaNamespace
}

// SNSSubscriptionIndexKeyForTest is the state key a topic's subscription index is written at.
//
// Exported so #1086's ordering assertion can seal that one read. ListSubscriptionsByTopic resolves the
// topic before it looks at the token, so #926's NotFound keeps precedence — which means a test that
// sealed every Get would fail the topic lookup and prove nothing about the token. Sealing this key
// alone leaves the topic readable and the index unreachable, which is exactly the boundary the decode
// has to sit above. The key comes from the builder that writes it rather than being spelled again in
// the test, which is the single-producer rule the key layout's own comment in sns_plugin.go states.
func SNSSubscriptionIndexKeyForTest(accountID, region, topicName string) string {
	return snsSubTopicIDsStateKey(accountID, region, topicName)
}

// CWLogStreamNamesKeyForTest is the state key a log group's stream-name index is written at.
//
// Exported for the same reason as [SNSSubscriptionIndexKeyForTest], and for the same shape of
// ordering: since #1224, DescribeLogStreams and FilterLogEvents resolve the log group before they look
// at the token, so a test that sealed every Get would fail the group lookup and prove nothing about
// the token. Sealing this key alone leaves the group readable and the listing unreachable, which is
// the boundary the decode has to sit above.
func CWLogStreamNamesKeyForTest(accountID, region, logGroupName string) string {
	return cwLogStreamNamesKey(accountID, region, logGroupName)
}

// CWLogEventsKeyForTest is the state key one log stream's events are written at.
//
// GetLogEvents' listing is this key rather than an index, so it is the read its own ordering assertion
// seals — see [CWLogStreamNamesKeyForTest] for why sealing every Get would assert nothing there.
func CWLogEventsKeyForTest(accountID, region, logGroupName, logStreamName string) string {
	return cwLogEventsKey(accountID, region, logGroupName, logStreamName)
}

// SeedSNSTopicAttributeForTest writes name=value into a topic record's stored attribute map, bypassing
// SetTopicAttributes.
//
// It exists because #1067 closed the only route a test had to the property
// TestSNSStoredAttributeCannotShadowADerivedOne exists to pin. getTopicAttributes merges the stored map
// first and its derived members over the top, so a stored TopicArn cannot shadow the real one — but the
// four derived names are read-only on AWS's own page and SetTopicAttributes now refuses all four, so
// there is no request that can put one in the map. Seeding through state keeps the assertion about the
// merge order rather than about the refusal, which is a different test.
//
// The key is built through [snsTopicStateKey] from the same account and Region the record carries, so
// the seed lands on exactly the record requireTopic will load rather than on a key nothing reads.
func SeedSNSTopicAttributeForTest(
	ctx context.Context, state StateManager, accountID, region, topicName, name, value string,
) error {
	key := snsTopicStateKey(accountID, region, topicName)
	data, err := state.Get(ctx, snsNamespace, key)
	if err != nil {
		return fmt.Errorf("seed sns topic attribute state.Get: %w", err)
	}
	if data == nil {
		return fmt.Errorf("seed sns topic attribute: no topic at %s/%s", snsNamespace, key)
	}
	var topic SNSTopic
	if err := json.Unmarshal(data, &topic); err != nil {
		return fmt.Errorf("seed sns topic attribute unmarshal: %w", err)
	}
	if topic.Attributes == nil {
		topic.Attributes = make(map[string]string)
	}
	topic.Attributes[name] = value
	encoded, err := json.Marshal(&topic)
	if err != nil {
		return fmt.Errorf("seed sns topic attribute marshal: %w", err)
	}
	if err := state.Put(ctx, snsNamespace, key, encoded); err != nil {
		return fmt.Errorf("seed sns topic attribute state.Put: %w", err)
	}
	return nil
}

// SeedSNSSubscriptionAttributeForTest writes an attribute straight into a subscription record's stored
// map, bypassing SetSubscriptionAttributes and its allowlist.
//
// The subscription counterpart of [SeedSNSTopicAttributeForTest], and it exists for the same reason:
// getSubscriptionAttributes merges the stored map first and its derived members over the top, and since
// setSubscriptionAttributes refuses all five of the read-only names API_GetSubscriptionAttributes
// publishes, there is no request that can put one in the map. Seeding through state keeps the assertion
// about the merge order rather than about the refusal, which is a different test.
//
// The key is built through [snsSubStateKey] from the account and Region the caller subscribed under —
// not the ARN's segments — because that is where [SNSPlugin.requireSubscription] will look for it.
func SeedSNSSubscriptionAttributeForTest(
	ctx context.Context, state StateManager, accountID, region, subARN, name, value string,
) error {
	key := snsSubStateKey(accountID, region, subARN)
	data, err := state.Get(ctx, snsNamespace, key)
	if err != nil {
		return fmt.Errorf("seed sns subscription attribute state.Get: %w", err)
	}
	if data == nil {
		return fmt.Errorf("seed sns subscription attribute: no subscription at %s/%s", snsNamespace, key)
	}
	var sub SNSSubscription
	if err := json.Unmarshal(data, &sub); err != nil {
		return fmt.Errorf("seed sns subscription attribute unmarshal: %w", err)
	}
	if sub.Attributes == nil {
		sub.Attributes = make(map[string]string)
	}
	sub.Attributes[name] = value
	encoded, err := json.Marshal(&sub)
	if err != nil {
		return fmt.Errorf("seed sns subscription attribute marshal: %w", err)
	}
	if err := state.Put(ctx, snsNamespace, key, encoded); err != nil {
		return fmt.Errorf("seed sns subscription attribute state.Put: %w", err)
	}
	return nil
}

// ParseLambdaOperationForTest wraps parseLambdaOperation for external tests.
//
// Exported because the parser decides more than routing: it is Lambda's entry in
// [operationResolvers], so the name it returns is what authorization, metering and fault
// injection see. Over the wire a request under an undocumented API version and one naming an
// operation substrate does not route are the same 404, and only the resolved name distinguishes
// them (#1142).
func ParseLambdaOperationForTest(method, path string) (op, name, subResource string) {
	return parseLambdaOperation(method, path)
}

// LambdaAuthzResourceARNForTest wraps lambdaAuthzResourceARN for external tests.
//
// Exported because the resource a request is authorized against is not observable from the
// response: a server with no registered principal authorizes everything, and one with a policy
// reports only the allow/deny. Asserting the ARN directly is what pins that a tags request is
// evaluated against the ARN it names rather than against "*" (#1142).
func LambdaAuthzResourceARNForTest(path, region, accountID string) string {
	return lambdaAuthzResourceARN(http.MethodGet, path, "", region, accountID)
}

// LambdaQualifiedAuthzResourceARNForTest is [LambdaAuthzResourceARNForTest] for a request carrying a
// Qualifier parameter.
func LambdaQualifiedAuthzResourceARNForTest(method, path, qualifier, region, accountID string) string {
	return lambdaAuthzResourceARN(method, path, qualifier, region, accountID)
}

// LambdaRouteAliasForTest wraps lambdaRouteAlias with a mint derived from seed, for an alias on
// primary routing weight to extra.
//
// Exported because the property under test is that the choice is a function of the request id,
// which no request can show: over the wire two invocations always carry different request ids.
func LambdaRouteAliasForTest(seed, primary, extra string, weight float64) string {
	return lambdaRouteAlias(NewIDMint(seed), &LambdaAlias{
		FunctionVersion: primary, AdditionalVersionWeights: map[string]float64{extra: weight},
	})
}

// IAMInstanceProfileStateKeyForTest returns the namespace and key IAM stores one instance profile
// under, so a test can write there through [TestServer.StateManager].
//
// Exported for the resolution EC2 does on an instance's iamInstanceProfile (#1291): it has to
// answer for a record the IAM plugin would not itself write — a state encoding from an older
// substrate, or one a replayed event log restored that predates a field — and the only way in
// through the wire is a record IAM created, which is by construction well-formed.
func IAMInstanceProfileStateKeyForTest(accountID, name string) (namespace, key string) {
	return iamNamespace, iamInstanceProfileKey(accountID, name)
}

// GlueTimeOrNilForTest wraps glueTimeOrNil for external tests.
//
// Exported because its nil arm is unreachable through the wire: every Glue handler sets the
// record's timestamp from the simulated clock, so no request produces a record whose time is
// zero. The arm exists for the encoding that can — a state snapshot from an older substrate, or
// one a replayed event log restored that predates the field — and it is the whole reason the
// projection's timestamps are pointers: a bare EpochSeconds would report `null` there, a member
// AWS omits (#756).
func GlueTimeOrNilForTest(t time.Time) *EpochSeconds {
	return glueTimeOrNil(t)
}

// RDSTimeOrNilForTest wraps rdsTimeOrNil for external tests.
//
// Exported for the same reason as [GlueTimeOrNilForTest], with one difference worth naming: RDS's
// zero arm *is* reachable in principle, because deleteDBInstance, deleteDBCluster and
// deleteDBSnapshot each fall back to a record holding only the identifier when the stored JSON will
// not decode — but reaching it through the wire means writing undecodable bytes into the state
// manager, which no request does. The arm is what keeps a creation time AWS marks Required: No from
// being reported as `0001-01-01T00:00:00Z` (#756).
func RDSTimeOrNilForTest(t time.Time) *time.Time {
	return rdsTimeOrNil(t)
}

// ElastiCacheTimeOrNilForTest wraps elasticacheTimeOrNil for external tests.
//
// Exported for the same reason as [RDSTimeOrNilForTest], which it mirrors exactly: the zero arm is
// reachable in principle, because deleteCacheCluster and deleteReplicationGroup each fall back to a
// record holding only the identifier when the stored JSON will not decode, but reaching it through
// the wire means writing undecodable bytes into the state manager, which no request does. The arm is
// what keeps CacheClusterCreateTime and ReplicationGroupCreateTime — both Required: No — from being
// reported as `0001-01-01T00:00:00Z` (#756).
func ElastiCacheTimeOrNilForTest(t time.Time) *time.Time {
	return elasticacheTimeOrNil(t)
}

// CognitoTimeOrNilForTest wraps cognitoTimeOrNil for external tests.
//
// Exported for the same reason as [GlueTimeOrNilForTest], which it mirrors exactly: every Cognito
// handler stamps its record from the simulated clock, so no request produces a record whose time is
// zero, and the arm exists for a state encoding this substrate did not write. What it keeps out of a
// body is a published member AWS marks Required: No reported as the epoch-seconds `null` a zero
// EpochSeconds marshals to, or — worse, had the conversion been the record's — as 1970 (#756).
func CognitoTimeOrNilForTest(t time.Time) *EpochSeconds {
	return cognitoTimeOrNil(t)
}

// AutoScalingTargetOnDemandForTest wraps asgTargetOnDemand, the On-Demand count a
// mixed-instances group holds at a size. Exported so the scaling-behavior table the
// mixed-instances setup overview publishes can be checked row by row without launching
// forty instances per row.
func AutoScalingTargetOnDemandForTest(total, base, pct int) int {
	return asgTargetOnDemand(total, AutoScalingInstancesDistribution{
		OnDemandBaseCapacity:                base,
		OnDemandPercentageAboveBaseCapacity: pct,
	})
}

// AutoScalingMatchInstanceTypesForTest returns the catalog types asgMatchInstanceTypes
// selects for req and an AMI of architecture arch ("" for none), in launch-priority order.
func AutoScalingMatchInstanceTypesForTest(req *AutoScalingInstanceRequirements, arch string) []string {
	var out []string
	for _, info := range asgMatchInstanceTypes(req, arch) {
		out = append(out, info.InstanceType)
	}
	return out
}

// SchedOccurrencesForTest returns up to n occurrences of a schedule expression evaluated in tz,
// for a configuration armed at armed with the given StartDate and EndDate (#1501). An expression
// substrate cannot evaluate is an error.
func SchedOccurrencesForTest(expr, tz string, armed time.Time, start, end *time.Time, n int) ([]time.Time, error) {
	e, err := parseSchedExpression(expr, tz)
	if err != nil {
		return nil, err
	}
	var out []time.Time
	next := e.first(armed, start, end)
	for next != nil && len(out) < n {
		out = append(out, *next)
		if e.kind == schedExprAt {
			break
		}
		next = e.next(*next, end)
	}
	return out, nil
}

// SchedTargetRequestForTest builds the request a schedule in us-east-1/123456789012 with the given
// target ARN and Input would make (#1501). failureCode is set when the Input is refused before any
// dispatch, and intent when the target is recorded rather than dispatched.
func SchedTargetRequestForTest(targetARN, input string) (req *AWSRequest, failureCode, intent string) {
	return SchedTargetRequestForRecordForTest(&SchedulerRecord{Target: SchedulerTarget{ARN: targetARN}}, input)
}

// SchedTargetRequestForRecordForTest is [SchedTargetRequestForTest] for a whole schedule record, so a
// test can set the target's parameter objects. An empty account or Region defaults as above.
func SchedTargetRequestForRecordForTest(rec *SchedulerRecord, input string) (req *AWSRequest, failureCode, intent string) {
	if rec.AccountID == "" {
		rec.AccountID = "123456789012"
	}
	if rec.Region == "" {
		rec.Region = "us-east-1"
	}
	call := buildTargetCall(rec, input)
	if call.invalid != nil {
		failureCode = call.invalid.Code
	}
	return call.req, failureCode, call.intent
}

// SchedTargetFailureForTest reads a dispatched target's answer as the Scheduler plugin does: ok is
// false when the answer is a success, and otherwise code, message and retryable describe the
// failure (#1501).
func SchedTargetFailureForTest(resp *AWSResponse, err error) (code, message string, retryable, ok bool) {
	f := schedTargetFailure(resp, err)
	if f == nil {
		return "", "", false, false
	}
	return f.Code, f.Message, f.retryable(), true
}

// SchedQueryHintForTest is the Query serialization hint the generated model table holds, exported so
// a test can drive the flattener with shapes today's routed operations do not have (#1501).
type SchedQueryHintForTest = schedQueryHint

// SchedQueryFlattenForTest flattens a JSON Input into awsQuery (or ec2) form parameters under the
// given hints instead of the generated table's.
func SchedQueryFlattenForTest(input string, ec2 bool, hints map[string]SchedQueryHintForTest) (map[string]string, error) {
	var v map[string]any
	dec := json.NewDecoder(strings.NewReader(input))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("decode input: %w", err)
	}
	f := schedQueryFlattener{out: map[string]string{}, hints: hints, ec2: ec2}
	f.value("", "", v)
	return f.out, nil
}

// SchedQueryParamsForTest flattens a universal target's JSON Input into the Query form parameters
// of sdkID's operation op, as the Scheduler plugin does for an awsQuery (or, for "ec2", an
// EC2-protocol) target (#1501).
func SchedQueryParamsForTest(input, sdkID, op string) (map[string]string, error) {
	params, failure := schedQueryParams(input, sdkID, op, sdkID == "ec2")
	if failure != nil {
		return nil, fmt.Errorf("%s: %s", failure.Code, failure.Message)
	}
	return params, nil
}

// PolicyDocumentsEqualForTest wraps policyDocumentsEqual for external tests.
func PolicyDocumentsEqualForTest(a, b PolicyDocument) bool { return policyDocumentsEqual(a, b) }

// ParseRoute53OperationForTest wraps parseRoute53Operation for external tests.
func ParseRoute53OperationForTest(method, path string) (op, zoneID string) {
	return parseRoute53Operation(method, path)
}

// CFNEmulatedTypesForTest lists, sorted, the resource types cfnResourceDeployers emulates (#1605).
func CFNEmulatedTypesForTest() []string { return cfnSortedKeys(cfnResourceDeployers) }

// CFNSchemaHasTypeForTest reports whether the vendored specification lists a resource type.
func CFNSchemaHasTypeForTest(typ string) bool {
	_, ok := cfnSchemaLookup(typ)
	return ok
}

// CFNSchemaAttributesForTest lists the Fn::GetAtt attributes the vendored specification
// publishes for a resource type, sorted.
func CFNSchemaAttributesForTest(typ string) []string {
	t, ok := cfnSchemaLookup(typ)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(t.Attributes))
	for _, a := range t.Attributes {
		out = append(out, a.Name)
	}
	return out
}

// CFNSchemaPropertyForTest reports whether the specification declares a top-level property of
// a type, and whether it is required.
func CFNSchemaPropertyForTest(typ, prop string) (declared, required bool) {
	t, ok := cfnSchemaLookup(typ)
	if !ok {
		return false, false
	}
	p, ok := t.property(prop)
	return ok, p.Required
}

// CFNAttributeIsListForTest wraps cfnAttributeIsList.
func CFNAttributeIsListForTest(typ, attr string) bool { return cfnAttributeIsList(typ, attr) }

// CFNSchemaVersionForTest is the specification version the table was generated from.
const CFNSchemaVersionForTest = cfnSchemaVersion

// CFNUnmodelledAttributeForTest reports whether substrate refuses a published attribute as one it
// holds no value for (#1591).
func CFNUnmodelledAttributeForTest(typ, attr string) bool {
	_, ok := cfnUnmodelledAttribute(typ, attr)
	return ok
}

// CFNParameterTypeRecognizedForTest wraps cfnParameterTypeRecognized.
func CFNParameterTypeRecognizedForTest(t string) bool { return cfnParameterTypeRecognized(t) }

// RewriteStackTemplateForTest replaces the template a stack's record holds, the way a record
// written before a template check existed would hold one that check now refuses (#1605).
func (d *StackDeployer) RewriteStackTemplateForTest(ctx context.Context, name, body string) error {
	data, err := d.state.Get(ctx, cfnNamespace, d.stackKey(name))
	if err != nil || data == nil {
		return fmt.Errorf("read stack %s: %v", name, err)
	}
	var st CFNStackState
	if err := json.Unmarshal(data, &st); err != nil {
		return err
	}
	st.TemplateBody = body
	out, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return d.state.Put(ctx, cfnNamespace, d.stackKey(name), out)
}

// CFNGetAttValueForTest resolves Fn::GetAtt attr of dr in region, returning the value and the
// resolution failures it recorded.
func CFNGetAttValueForTest(dr DeployedResource, attr, region string) (string, []string) {
	cctx := &cfnContext{region: region, resources: map[string]DeployedResource{}}
	v := cfnGetAttValue(dr, attr, cctx)
	return v, cctx.takeFailures()
}

// CFNRecognizedTypeForTest wraps cfnRecognizedType.
func CFNRecognizedTypeForTest(typ string) bool { return cfnRecognizedType(typ) }

// CFNELBHostedZoneIDForTest wraps cfnELBHostedZoneID.
func CFNELBHostedZoneIDForTest(region, lbType string) string {
	return cfnELBHostedZoneID(region, lbType)
}

// TaggingProvidersForTest returns the sorted names of the plugins in registry that answer the
// tagging API for their own resources: those implementing taggableResourceLister and those
// implementing resourceTagger. Neither interface is exported, so no request can tell which path
// answered (#1609).
func TaggingProvidersForTest(registry *PluginRegistry) (listers, taggers []string) {
	return registry.taggingProviderNames()
}

// TaggingScanPlanForTest describes p's GetResources scan, one entry per step: "owner:lister" for a
// step the owning plugin answers, and "owner:direct" for one the tagging plugin reads from the
// owner's state itself.
func TaggingScanPlanForTest(p *TaggingPlugin) []string {
	steps := p.scanPlan()
	out := make([]string, len(steps))
	for i, s := range steps {
		how := "direct"
		if s.lister != nil {
			how = "lister"
		}
		out[i] = s.owner + ":" + how
	}
	return out
}

// TaggingWriterForTest names the plugin that writes the tags of the resource arn names for p, or
// returns "" when p merges them itself.
func TaggingWriterForTest(p *TaggingPlugin, arn string) string {
	owner, _, ok := p.taggerFor(arn)
	if !ok {
		return ""
	}
	return owner
}

// CFNRoute53ChangeForTest wraps cfnRoute53Change, the change a record set's stack delete sends.
func CFNRoute53ChangeForTest(action string, rrset Route53ResourceRecordSet) string {
	return cfnRoute53Change(action, rrset)
}

// R53OnlyNotFoundForTest wraps r53OnlyNotFound, which a record set's stack delete reads as "already
// gone".
func R53OnlyNotFoundForTest(err error) bool {
	return r53OnlyNotFound(err)
}

// CFNStackCreatorRoundTripForTest records creator on a stack as a deployment does, round-trips the
// stack record through JSON as state does, and returns the creator a later operation resolves.
func CFNStackCreatorRoundTripForTest(creator *Principal) (*Principal, error) {
	var s CFNStackState
	s.setAttribution(cfnAttribution{creator: creator})
	raw, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	var back CFNStackState
	if err := json.Unmarshal(raw, &back); err != nil {
		return nil, err
	}
	return back.attribution(context.Background(), nil).creator, nil
}

// CFNStackCreatorWithStateForTest is CFNStackCreatorRoundTripForTest resolving the creator against
// state, as a later stack operation does.
func CFNStackCreatorWithStateForTest(state StateManager, creator *Principal) (*Principal, error) {
	var s CFNStackState
	s.setAttribution(cfnAttribution{creator: creator})
	return s.attribution(context.Background(), state).creator, nil
}

// EC2LookupSubnetNetworkACLAssociationForTest wraps ec2LookupSubnetNetworkACLAssociation, the
// value of CloudFormation's subnet NetworkAclAssociationId attribute. No request reads it for a
// subnet in a VPC that does not exist, which is the case a test needs to pin.
func EC2LookupSubnetNetworkACLAssociationForTest(state StateManager, accountID, region, subnetID string) (string, error) {
	return ec2LookupSubnetNetworkACLAssociation(context.Background(), state, accountID, region, subnetID)
}

// AssociateSubnetWithDefaultNetworkACLForTest calls associateSubnetWithDefaultNetworkACL for a
// subnet ID directly, so a test can stand in for the DeleteSubnet that ran between CreateSubnet's
// subnet write and its association, which no sequence of requests can interleave on purpose.
func (p *EC2Plugin) AssociateSubnetWithDefaultNetworkACLForTest(reqCtx *RequestContext, subnetID, vpcID string) error {
	return p.associateSubnetWithDefaultNetworkACL(context.Background(), reqCtx, subnetID, vpcID)
}

// LambdaTaggedEventSourceMappingsForTest wraps lambdaTaggedEventSourceMappings, which the tagging
// scan calls, and returns the ARN of each mapping it reports, so a test can hand it records no
// request can write: another account's mapping in the shared key space, and an unreadable one.
func LambdaTaggedEventSourceMappingsForTest(state StateManager, accountID, region string) ([]string, error) {
	got, err := lambdaTaggedEventSourceMappings(context.Background(), state, accountID, region)
	arns := make([]string, 0, len(got))
	for _, m := range got {
		arns = append(arns, m.ResourceARN)
	}
	return arns, err
}

// EC2SecurityGroupRuleIDsForTest returns the sgr- IDs of sg's rules, ingress first.
func EC2SecurityGroupRuleIDsForTest(sg EC2SecurityGroup) []string {
	var out []string
	for _, r := range ec2SecurityGroupRules(sg) {
		out = append(out, r.ID)
	}
	return out
}

// EC2TagSecurityGroupRuleForTest sets the tags of sg's i-th rule, as CreateTags on its sgr- ID
// would.
func EC2TagSecurityGroupRuleForTest(sg *EC2SecurityGroup, i int, tags []EC2Tag) {
	key := ec2SecurityGroupRules(*sg)[i].Key
	ec2SetRuleMeta(sg, key, func(m *EC2SecurityGroupRuleMeta) { m.Tags = tags })
}

// IAMActionsForTest returns the IAM actions req is decided as, by iamActions.
func IAMActionsForTest(req *AWSRequest, service, operation string) []string {
	return iamActions(req, service, operation)
}

// IAMServicePrefixesForTest returns every plugin in iamServices mapped to the IAM service
// prefix its actions are published under.
func IAMServicePrefixesForTest() map[string]string {
	out := make(map[string]string, len(iamServices))
	for name, svc := range iamServices {
		out[name] = svc.prefix
	}
	return out
}

// IAMVerbNamedServicesForTest returns the plugins whose actions are named by HTTP method or
// are a single fixed action, sorted: their routed operation names are not action names, so
// a test walking the operation catalog resolves them through a request instead.
func IAMVerbNamedServicesForTest() []string {
	var out []string
	for name, svc := range iamServices {
		if svc.form != iamActionPerOperation {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}
