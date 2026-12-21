package emulator

import (
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// defaultAccountID is the AWS account every request is attributed to unless the
// server is told otherwise. It is AWS's documented example account ID.
//
// There is deliberately only one. Substrate used to run two: a request signed
// with an "AKIA"-prefixed access key was filed under this account and everything
// else — the documented test/test pair, an unsigned request, an "ASIA" session
// key — under a zero fallback, so one server served two accounts depending on
// which credential the client happened to pick and resources created under one
// were invisible to the other (#734). Nothing about a request off the wire
// carries an account, so inventing a second one from the shape of an access key
// was a guess; the account now comes from configuration
// ([AccountCfg.Default]), from a wired [CredentialRegistry], or from an STS
// session record — each of which actually knows.
const defaultAccountID = "123456789012"

// defaultRegion is used when no region can be extracted from the request.
const defaultRegion = "us-east-1"

// ParseAWSRequest extracts service, operation and region from r and returns a
// populated [AWSRequest] and [RequestContext]. It is a pure function that does
// not perform SigV4 signature verification (deferred to a later release).
//
// The account is [defaultAccountID] for every request: nothing on the wire names
// one, and this function has no configuration to consult. A server overrides it
// from [AccountCfg.Default], from a wired [CredentialRegistry] and from an STS
// session record, in that order.
//
// The request ID, its [IDMint] and the timestamp are placeholders of the same kind: an
// unseeded request ID and the wall clock, since this function has neither the server's
// [RequestIDSource] nor its [TimeController]. [Server.handleAWSRequest] replaces all
// three, so no response a server writes renders them (#1598, #1600).
func ParseAWSRequest(r *http.Request) (*AWSRequest, *RequestContext, error) {
	if r == nil {
		return nil, nil, fmt.Errorf("request must not be nil")
	}

	// Build flat headers map.
	headers := make(map[string]string, len(r.Header))
	for k, vs := range r.Header {
		if len(vs) > 0 {
			headers[k] = vs[0]
		}
	}

	// Build flat params map from query string and form values.
	// Bare keys (e.g. ?uploads, ?versions) have no "=" at all and are stored as
	// "1" so callers can detect their presence with a map lookup. Keys with an
	// explicit empty value (e.g. ?prefix=, or ImageId= in a query-protocol form
	// body) must be preserved as "", so that a caller distinguishing "absent"
	// from "present but empty" — and any required-parameter check — sees the
	// truth rather than the sentinel.
	params := make(map[string]string)
	// Only the URL's raw query can contain bare keys: r.Form merges the query
	// string with the form body, and the sentinel must not be applied to a body
	// parameter that was legitimately sent empty. Deriving the bare set from the
	// query alone is why this is a positive test rather than the inverse: an
	// "explicitly empty" set built from the query cannot say anything about body
	// keys, so empty body parameters were silently promoted to "1" — an empty
	// ImageId on RunInstances launched an instance from an AMI named "1" (#412).
	bareKeys := make(map[string]bool)
	for _, part := range strings.Split(r.URL.RawQuery, "&") {
		if part != "" && !strings.Contains(part, "=") {
			bareKeys[part] = true
		}
	}
	if err := r.ParseForm(); err == nil {
		for k, vs := range r.Form {
			v := ""
			if len(vs) > 0 {
				v = vs[0]
			}
			if v == "" && bareKeys[k] {
				v = "1" // bare key (e.g. ?uploads, ?versions)
			}
			params[k] = v
		}
	} else if action := r.Form.Get("Action"); action != "" {
		// A form with a malformed escape elsewhere ("Action=ListDomains&x=%zz") still names its
		// Query operation: url.ParseQuery keeps every pair it could decode and reports the first
		// failure. The rest of the form is not trusted, but the Action is kept, because the error
		// envelope (requestNamesAction, reading r.Form) and the authorization gate's code
		// (errorProtocolForAWSRequest, reading this map) must classify the request the same way.
		params["Action"] = action
	}

	host := r.Host
	if host == "" {
		host = r.Header.Get("Host")
	}
	// Ensure the Host is always present in the headers map so that plugins
	// such as APIGatewayProxyPlugin can read it without special-casing r.Host.
	if _, ok := headers["Host"]; !ok && host != "" {
		headers["Host"] = host
	}

	target := r.Header.Get("X-Amz-Target")
	authHeader := r.Header.Get("Authorization")
	// Presigned requests carry auth in query params instead of an Authorization
	// header.  Synthesize a minimal credential string so all header-based
	// extraction helpers (service, region, account) work transparently.
	if authHeader == "" {
		if credParam := params["X-Amz-Credential"]; credParam != "" {
			authHeader = "AWS4-HMAC-SHA256 Credential=" + credParam + ","
		}
	}

	// S3 virtual-hosted-style URL normalisation.
	// mybucket.s3[.<region>].amazonaws.com → service="s3", path="/mybucket/..."
	effectivePath := r.URL.Path
	service := extractService(target, host, r.URL.Path, authHeader)
	if service == "unknown" && authHeader == "" {
		service = extractUnsignedService(params["Action"])
	}
	if _, normPath, ok := normalizeS3VirtualHost(host, r.URL.Path); ok {
		effectivePath = normPath
		service = "s3"
	} else if service == "s3" {
		// S3 Control signs for "s3" too, and a client pointed at a custom endpoint prepends the
		// account ID to the host ("123456789012.localhost:4566"), which would otherwise read as a
		// virtual-hosted bucket below. The path and the x-amz-account-id header tell the two apart
		// (isS3ControlRequest); an amazonaws.com S3 host names S3 itself, so only a custom endpoint
		// is refined (#1717).
		if !isAmazonAWSHost(host) && isS3ControlRequest(r.URL.Path, r.Header.Get("X-Amz-Account-Id")) {
			service = "s3control"
		} else if _, normPath, ok := normalizeS3CustomEndpointVirtualHost(host, r.URL.Path); ok {
			// Custom-endpoint virtual-hosted style: <bucket>.<host>:<port>
			// AWS SDK v2 prepends the bucket name to the base-endpoint host even for
			// non-amazonaws.com endpoints (e.g. my-bucket.localhost:4566).
			// normalizeS3VirtualHost did not fire, but we already know service=="s3"
			// from the SigV4 credential scope, so normalise the path here.
			effectivePath = normPath
		}
	}

	// A REST service names its operation by method and path alone, and its plugin dispatches on
	// those, so the signals that name an RPC operation (an X-Amz-Target, an Action parameter, a
	// Smithy RPC v2 "/operation/" path) are ignored for it. Honoring one would let a caller choose
	// the operation authorization, metering, fault injection and the event log see while the plugin
	// ran another: "DELETE /schedules/nightly?Action=GetSchedule" would be authorized as
	// scheduler:GetSchedule and delete the schedule (#1787). resolveOperationName names the request
	// from its method and path below, and an unresolvable one stays the verb.
	//
	// An RPC v2 CBOR request names its operation in the path and nowhere else, so an Action
	// parameter beside the path is ignored for the same reason: honoring
	// "/service/CodeBuild_20161006/operation/ListProjects?Action=DeleteProject" would delete a
	// project the caller asked to list. A target beside the path is refused outright
	// ([rpcV2CBORTargetConflict]).
	protocol := detectWireProtocol(r)
	operation := r.Method
	switch {
	case isRESTProtocolService(service):
	case protocol == WireRPCV2CBOR:
		if op := extractOperationFromPath(r.URL.Path); op != "" {
			operation = op
		}
	default:
		operation = extractOperation(target, params, r.Method, r.URL.Path)
	}
	region := extractRegion(host, authHeader)
	rawPath := ""
	if effectivePath == r.URL.Path {
		rawPath = r.URL.RawPath
	}

	req := &AWSRequest{
		Service:          service,
		Operation:        operation,
		HTTPMethod:       r.Method,
		Headers:          headers,
		Params:           params,
		MultiValueParams: repeatedQueryParams(r.URL.Query()),
		Path:             effectivePath,
		RawPath:          rawPath,
		// Classified here rather than at response time so every step of the pipeline
		// — authorization, fault injection, the plugin, and the error serializer —
		// agrees about what the caller sent. Both are pure reads of r's headers and
		// path, so they cost nothing on the query path that ignores them (#757).
		Protocol:  protocol,
		QueryMode: detectQueryMode(r),
	}

	// A REST service supplies none of extractOperation's first three signals, so
	// it fell through to the HTTP-method fallback and every request entered the
	// pipeline named "PUT"/"GET"/"POST"/"DELETE"/"HEAD"/"PATCH". The plugin
	// resolved the semantic name, but not until it handled the request — one step
	// after authorization, fault injection, cost and consistency had already read
	// req.Operation. A fault rule naming PutObject therefore matched nothing while
	// a rule naming PUT took out UploadPart too (#480), and a policy granting
	// lambda:InvokeFunction was refused because the action evaluated was
	// lambda:POST (#572). The resolvers are pure and depend only on the fields
	// populated above, so resolving here makes the canonical name available to
	// every step. #480 did this for S3 alone; #572 generalized it to the rest.
	resolveOperationName(req)

	requestID := generateRequestID()
	reqCtx := &RequestContext{
		RequestID: requestID,
		AccountID: defaultAccountID,
		Region:    region,
		Timestamp: time.Now(),
		IDs:       NewIDMint(requestID),
		Metadata:  make(map[string]interface{}),
	}

	return req, reqCtx, nil
}

// extractService determines the AWS service name from available signals, in
// priority order: X-Amz-Target header, Host header, URL path prefix, SigV4
// credential scope. A resolved "apigateway" is then refined by path, because API
// Gateway v1 and v2 are indistinguishable by every other signal.
func extractService(target, host, urlPath, authHeader string) string {
	return refineSESVersion(refineAPIGatewayVersion(extractServiceSignals(target, host, urlPath, authHeader), urlPath), urlPath)
}

// refineSESVersion resolves SES v1 versus SES v2, which share every routing signal: both
// models declare the endpoint prefix "email" and the signing name "ses", and neither sends
// X-Amz-Target. The path separates them. Every requestUri in the sesv2 model lives under
// "/v2/", while SES v1 is the Query protocol, which POSTs its form to "/" (every operation's
// requestUri in the ses model). So a "/v2/" path is SES v2 and anything else is SES v1.
//
// Like refineAPIGatewayVersion it acts only on a request that already resolved to the
// service: a "/v2/" path alone is not evidence of SES.
func refineSESVersion(service, urlPath string) string {
	if service == "ses" && strings.HasPrefix(urlPath, "/v2/") {
		return "sesv2"
	}
	return service
}

// refineAPIGatewayVersion resolves API Gateway v1 versus v2, which no other
// routing signal can distinguish: an apigatewayv2 client's SigV4 signing name
// *is* "apigateway", its Host is the same "apigateway.<region>.amazonaws.com",
// and neither client sends X-Amz-Target. Every v2 request therefore reached
// APIGatewayPlugin, which answered NotFoundException for all of them — the v2
// plugin was registered, tested in-process, and unreachable from any SDK (#529).
//
// The path is unambiguous. Every one of the 103 requestUris in the apigatewayv2
// model lives under "/v2/", and none of the v1 model's URI space does — v1's
// roots are /account, /apikeys, /clientcertificates, /domainnames,
// /domainnameaccessassociations, /rejectdomainnameaccessassociations, /restapis,
// /sdktypes, /tags, /usageplans and /vpclinks. So a "/v2/" path cannot be a v1
// call, and this cannot misroute one.
//
// The check is deliberately confined to requests that already resolved to
// "apigateway": a bare "/v2/..." path is not evidence of API Gateway by itself,
// and some other service's endpoint is free to use one.
func refineAPIGatewayVersion(service, urlPath string) string {
	if service == "apigateway" && strings.HasPrefix(urlPath, "/v2/") {
		return "apigatewayv2"
	}
	return service
}

// extractServiceSignals applies the four routing signals in priority order and
// returns the service they name, or "unknown".
func extractServiceSignals(target, host, urlPath, authHeader string) string {
	// 1. X-Amz-Target: "AmazonDynamoDB.GetItem" → "dynamodb"
	//    or "DynamoDB_20120810.GetItem" → "dynamodb"
	if target != "" {
		if svc := extractServiceFromTarget(target); svc != "" {
			return svc
		}
	}

	// 2. Host: "<service>.<region>.amazonaws.com" or "<service>.amazonaws.com"
	if host != "" {
		if svc := extractServiceFromHost(host); svc != "" {
			return svc
		}
	}

	// 3. URL path prefix: "/service/..." — emulator-local routing fallback.
	if svc := extractServiceFromPath(urlPath); svc != "" {
		return svc
	}

	// 4. SigV4 Authorization credential scope: the scope encodes the service
	// name explicitly (e.g. "…/us-east-1/sts/aws4_request"). This covers the
	// common pattern where callers use a single base-endpoint URL (e.g.
	// config.WithBaseEndpoint("http://localhost:4566")) so the Host is the
	// emulator address rather than the service-specific amazonaws.com host.
	if authHeader != "" {
		if svc := extractServiceFromAuth(authHeader); svc != "" {
			return svc
		}
	}

	return "unknown"
}

// extractUnsignedService resolves a request that carries none of the four routing signals: no
// X-Amz-Target, a Host that is the emulator's own, no service path and no SigV4 credential scope.
//
// AssumeRoleWithWebIdentity and AssumeRoleWithSAML are the two operations a client sends that way.
// Both pages say calling them "does not require the use of AWS security credentials", so the SDKs
// send them unsigned, and a client pointed at a single base endpoint leaves nothing but the
// Query protocol's Action to say they are STS calls. Their names are unique to STS, so reading
// them here cannot misroute another service's request. Anything else stays "unknown".
func extractUnsignedService(action string) string {
	switch action {
	case "AssumeRoleWithWebIdentity", "AssumeRoleWithSAML":
		return "sts"
	}
	return "unknown"
}

// targetServiceAliases maps derived lowercase service names to canonical AWS
// service names. It is consulted by both extractServiceFromTarget (for
// X-Amz-Target namespace names) and extractServiceFromHost (for subdomain
// names that do not match the emulator's canonical service name).
var targetServiceAliases = map[string]string{
	// "AmazonIdentityManagementService" → strip "Amazon" → "identitymanagementservice"
	"identitymanagementservice": "iam",
	// "AWSSecurityTokenService" → no strip → "awssecuritytokenservice"
	"awssecuritytokenservice": "sts",
	// "AWSCognitoIdentityService" → no strip → "awscognitoidentityservice"
	"awscognitoidentityservice": "cognito-identity",
	// "AWSCognitoIdentityProviderService" → no strip → "awscognitoidentityproviderservice"
	"awscognitoidentityproviderservice": "cognito-idp",
	// "ResourceGroupsTaggingAPI_20170126" → strip version → "resourcegroupstaggingapi"
	"resourcegroupstaggingapi": "tagging",
	// "TrentService" is the internal code-name for KMS.
	"trentservice": "kms",
	// "AmazonEventBridge" → strip "Amazon" → "eventbridge" (already correct), but
	// the host "events.*" produces "events" which must alias to "eventbridge".
	"events": "eventbridge",
	// "AWSEvents" → no strip → "awsevents", which is what every SDK actually sends:
	// the EventBridge model's target prefix is AWSEvents, not AmazonEventBridge. Host
	// routing hid this until a live run pointed the CLI at --endpoint-url, where the
	// host is localhost and the target is the only signal — so every EventBridge call
	// answered ServiceNotAvailable (#734).
	"awsevents": "eventbridge",
	// "CertificateManager" is the ACM target namespace prefix.
	"certificatemanager": "acm",
	// "AmazonEC2ContainerServiceV20141113" → strip "Amazon" → "ec2containerservicev20141113"
	"ec2containerservicev20141113": "ecs",
	// "AmazonEC2ContainerRegistry_V1_1_0" → strip "Amazon" → strip after "_" → "ec2containerregistry"
	"ec2containerregistry": "ecr",
	// "elasticfilesystem" is the subdomain name for Amazon EFS.
	"elasticfilesystem": "efs",
	// "AWSGlue" → no strip → "awsglue".
	"awsglue": "glue",
	// "AWSInsightsIndexService" → no strip → "awsinsightsindexservice" → "ce".
	"awsinsightsindexservice": "ce",
	// "AmazonBudgetServiceGateway" → strip "Amazon" → "budgetservicegateway" → "budgets".
	// "AWSBudgetServiceGateway" → no strip → "awsbudgetservicegateway", which is
	// the prefix the model actually declares and every client sends.
	"budgetservicegateway":    "budgets",
	"awsbudgetservicegateway": "budgets",
	// "AWSHealth_20160804" → no strip → strip version → "awshealth". The table
	// held an invented "healthservice" in this slot instead — a guessed prefix no
	// client sends, sitting exactly where the real one was needed, which is the
	// #561 failure repeated and is what hid HealthPlugin's unreachability until
	// the sweep in #739. AWS Health is also not regionalized, so its partition
	// endpoint "global.health.amazonaws.com" missed the host path as well.
	"awshealth": "health",
	// "GraniteServiceVersion20100801" → no strip, no "_" version suffix →
	// "graniteserviceversion20100801". Granite is the internal code-name for
	// CloudWatch, the way Trent is for KMS. CloudWatch's model declares protocols
	// ['smithy-rpc-v2-cbor','json','query']: botocore resolves "json" first and sends
	// this target, while aws-sdk-go-v2 sends the same name in the rpc-v2-cbor URL
	// path, which extractServiceFromPath reduces through this table too (#739).
	"graniteserviceversion20100801": "monitoring",
	// "email" is the endpoint prefix of both SES APIs; refineSESVersion separates them.
	"email": "ses",
	// "Kafka_20181101" → strip version → "Kafka" → lowercase → "kafka" → "msk".
	"kafka": "msk",
	// "AWSSimbaAPIService_v20180301" → strip "_" → "AWSSimbaAPIService" → lowercase → "awssimbaapiservice" → "fsx".
	// The AWS Go SDK v2 FSx client uses this as the X-Amz-Target namespace.
	"awssimbaapiservice": "fsx",
	// aws-sdk-go-v2 Service Quotas uses "servicequotasv20190624" as the SigV4
	// signing name in the credential scope.
	"servicequotasv20190624": "servicequotas",
	// "AWSStepFunctions" → lowercase → "awsstepfunctions" → "states".
	// aws-sdk-go-v2 sfn serializers use "AWSStepFunctions" as the X-Amz-Target prefix.
	"awsstepfunctions": "states",
	// aws-sdk-go-v2 EMR Serverless uses "emr-serverless" as the SigV4 signing name.
	"emr-serverless": "emrserverless",
	// "AmazonAthena" → strip "Amazon" → "athena" (already correct, but alias
	// ensures host-based routing of "athena.*" also resolves correctly).
	"amazonathena": "athena",
	// OpenSearch Service uses SigV4 service name "es" or "aoss".
	"es":   "opensearch",
	"aoss": "opensearch",
	// boto3's bedrock-runtime client uses "bedrock" (not "bedrock-runtime") as
	// the SigV4 signing name in the credential scope when AWS_ENDPOINT_URL is set.
	// Route these requests to BedrockRuntimePlugin.
	"bedrock": "bedrock-runtime",
	// "AmazonSQS" → strip "Amazon" → "amazonsqs" → "sqs".
	// aws-sdk-go-v2 SQS JSON protocol uses X-Amz-Target: AmazonSQS.{Op}.
	"amazonsqs": "sqs",
	// "AWSWAF_20190729" → strip "AWS" → "waf_20190729" → strip version suffix
	// → "waf" → but extractServiceFromTarget lowercases the whole prefix:
	// "AWSWAF_20190729" → lowercase → "awswaf_20190729" → strip "_" suffix → "awswaf" → "wafv2".
	"awswaf": "wafv2",
	// "TransferService" → lowercase → "transferservice" → "transfer".
	// aws-sdk-go-v2 Transfer Family uses X-Amz-Target: TransferService.{Op}.
	"transferservice": "transfer",
	// "SWBExternalService" → no strip → "swbexternalservice" → "sso".
	// This is the sso-admin model's targetPrefix, and what both boto3 and
	// aws-sdk-go-v2 actually send. The "AWSSSOAdminService" prefix below was
	// derived by guesswork and matches no client, so SSOPlugin was registered,
	// tested in-process, and unreachable from any SDK — every call fell through
	// to "service not emulated: swbexternalservice" (#561). Kept alongside the
	// real prefix rather than replacing it: it costs nothing, and it keeps
	// working for any caller that does send it.
	"swbexternalservice": "sso",
	"awsssoadminservice": "sso",
	// "RedshiftData_20191217" → strip version → "RedshiftData" → lowercase → "redshiftdata".
	// Both aws-sdk-go-v2 and boto3 use this X-Amz-Target namespace for the Data API.
	"redshiftdata": "redshift-data",
	// "AWSPriceListService" → no strip → "awspricelistservice" → "pricing".
	// Both aws-sdk-go-v2 and boto3 use X-Amz-Target: AWSPriceListService.{Op}
	// for the Price List Query API, whose SigV4 signing name is "pricing".
	"awspricelistservice": "pricing",
	// "AWSOrganizationsV20161128" → no "Amazon" to strip, no "_" version suffix
	// → lowercase → "awsorganizationsv20161128" → "organizations". The version
	// rides in the prefix itself rather than after an underscore, so the generic
	// suffix strip above never fires and the name never reduces on its own.
	// Without this alias OrganizationsPlugin was registered and unit-tested but
	// unreachable from any SDK, exactly as SSOPlugin was in #561: every
	// aws-sdk-go-v2 and boto3 call fell through to
	// "service not emulated: awsorganizationsv20161128".
	"awsorganizationsv20161128": "organizations",
	// "StarlingDoveService" → no "Amazon" to strip, no "_" version suffix →
	// lowercase → "starlingdoveservice" → "config". StarlingDove is the internal
	// code-name for AWS Config, the way TrentService is for KMS, so the target
	// prefix bears no resemblance to the endpoint prefix and reduces to nothing on
	// its own. The host "config.*" and the SigV4 signing name already yield
	// "config", so only the target path needed this — and the target path is the
	// one every aws-sdk-go-v2 and boto3 Config call takes.
	//
	// Without the alias ConfigServicePlugin would be registered and unit-tested
	// green while unreachable from any SDK, exactly as SSOPlugin was in #561 and
	// OrganizationsPlugin above: every call would fall through to "service not
	// emulated: starlingdoveservice" (#580).
	"starlingdoveservice": "config",
	// "Route53AutoNaming_v20170314" → strip version → "Route53AutoNaming" → lowercase →
	// "route53autonaming" → "servicediscovery". Route 53 Auto Naming is Cloud Map's original name.
	"route53autonaming": "servicediscovery",
	// DiscoverInstances' model gives it the endpoint hostPrefix "data-", so its host is
	// "data-servicediscovery.{region}.amazonaws.com", whose first label is not the plugin name.
	"data-servicediscovery": "servicediscovery",
	// "AnyScaleFrontendService" → no "Amazon" to strip, no "_" version suffix → lowercase →
	// "anyscalefrontendservice" → "application-autoscaling". AnyScale is Application Auto Scaling's
	// internal code-name, so the target prefix bears no resemblance to the endpoint prefix; the host
	// "application-autoscaling.*" and the signing name already yield the plugin name.
	"anyscalefrontendservice": "application-autoscaling",
}

// extractServiceFromTarget parses an X-Amz-Target value such as
// "AmazonDynamoDB.GetItem", "DynamoDB_20120810.GetItem" or
// "com.amazonaws.cloudtrail.v20131101.CloudTrail_20131101.DescribeTrails" into a
// lowercase service name.
func extractServiceFromTarget(target string) string {
	// The operation is whatever follows the final dot, which is where
	// extractOperation splits too, so the namespace is everything before it.
	dot := strings.LastIndexByte(target, '.')
	if dot < 0 {
		return ""
	}
	ns := target[:dot]

	// A namespace may itself be dot-qualified, and only its final segment names
	// the service: botocore sends CloudTrail's as
	// "com.amazonaws.cloudtrail.v20131101.CloudTrail_20131101", which splitting at
	// the *first* dot reduced to "com", so every AWS CLI and boto3 CloudTrail call
	// answered ServiceNotAvailable while aws-sdk-go-v2's terser
	// "CloudTrail_20131101" resolved (#739). An alias could not fix it: "com"
	// prefixes every fully-qualified namespace, so aliasing it would hijack any
	// other service that sends the long form. Of the 430 botocore models only
	// three carry a dotted prefix — cloudtrail, codeconnections and
	// codestar-connections, the latter two not substrate plugins — and their final
	// segments do not collide, so the reduction is safe.
	if seg := strings.LastIndexByte(ns, '.'); seg >= 0 {
		ns = ns[seg+1:]
	}
	return serviceFromNamespace(ns)
}

// serviceFromNamespace reduces a service namespace to a lowercase service name: an
// X-Amz-Target namespace, or the Smithy service name an RPC v2 CBOR path carries. The two are
// one name — aws-sdk-go-v2 puts the service shape's name in the CBOR path, and a JSON model's
// targetPrefix is that same shape name — so one reduction serves both, and a JSON plugin whose
// target routes is reachable over CBOR as well (#1733).
func serviceFromNamespace(ns string) string {
	// Strip known prefixes: "Amazon" prefix (AmazonDynamoDB → dynamodb). Note
	// that "AWS" is *not* stripped — an "AWS…" namespace resolves through
	// targetServiceAliases with the prefix intact.
	ns = strings.TrimPrefix(ns, "Amazon")

	// Strip version suffix: "DynamoDB_20120810" → "DynamoDB".
	if under := strings.IndexByte(ns, '_'); under > 0 {
		ns = ns[:under]
	}

	svc := strings.ToLower(ns)
	if canonical, ok := targetServiceAliases[svc]; ok {
		return canonical
	}
	return svc
}

// isAmazonAWSHost reports whether host, with any port, is an amazonaws.com name.
func isAmazonAWSHost(host string) bool {
	if colon := strings.LastIndexByte(host, ':'); colon > 0 {
		host = host[:colon]
	}
	return strings.HasSuffix(host, ".amazonaws.com")
}

// extractServiceFromHost parses a Host header value such as
// "dynamodb.us-east-1.amazonaws.com" or "iam.amazonaws.com".
func extractServiceFromHost(host string) string {
	// Strip port if present.
	if colon := strings.LastIndexByte(host, ':'); colon > 0 {
		host = host[:colon]
	}

	// Must end with ".amazonaws.com".
	if !strings.HasSuffix(host, ".amazonaws.com") {
		return ""
	}
	host = strings.TrimSuffix(host, ".amazonaws.com")

	// OpenSearch managed domain: {domain}.{region}.es (before .amazonaws.com strip)
	// or OpenSearch Serverless: {domain}.{region}.aoss
	if strings.Contains(host, ".es.") || strings.HasSuffix(host, ".es") {
		return "opensearch"
	}
	if strings.Contains(host, ".aoss.") || strings.HasSuffix(host, ".aoss") {
		return "opensearch"
	}

	// AppSync execution endpoint: {apiId}.appsync-api.{region}
	if strings.Contains(host, ".appsync-api.") {
		return "appsync"
	}

	// API Gateway runtime endpoint: {apiId}.execute-api.{region}
	if strings.Contains(host, ".execute-api.") {
		return "execute-api"
	}

	// S3 Control endpoint; see isS3ControlHost.
	if isS3ControlHost(host) {
		return "s3control"
	}

	// Timestream endpoint discovery hands a client a host whose first label is the
	// operation class rather than the service: "ingest.timestream.{region}" for
	// writes, "query.timestream.{region}" for queries. Both reduced to "ingest" or
	// "query" and reached no plugin (#739). A caller passing --endpoint-url was
	// unaffected, which is why the suite never saw it. The cell hosts DescribeEndpoints hands out,
	// "ingest-cellN.timestream.{region}" and "query-cellN.timestream.{region}", are the addresses a
	// discovering client then calls, so they route here too (#1209).
	if isTimestreamEndpointHost(host) {
		return "timestream"
	}

	// "global.<service>": a non-regionalized service's partition endpoint carries
	// a literal "global" label ahead of the service name — AWS Health's is
	// "global.health.amazonaws.com" (endpoints.json, partitionEndpoint
	// "aws-global"). Taking the first label routed it to a service named "global".
	if rest, ok := strings.CutPrefix(host, "global."); ok && rest != "" {
		host = rest
	}

	// "api.<service>.<region>": several services front their endpoint with a
	// literal "api" label — the Price List Query API
	// (api.pricing.us-east-1.amazonaws.com), ECR (api.ecr.*), SageMaker
	// (api.sagemaker.*). Taking the first label would route all of them to a
	// service named "api" (#401).
	if rest, ok := strings.CutPrefix(host, "api."); ok && rest != "" {
		host = rest
	}

	// "<service>.<region>" or just "<service>".
	parts := strings.SplitN(host, ".", 2)
	svc := strings.ToLower(parts[0])
	if canonical, ok := targetServiceAliases[svc]; ok {
		return canonical
	}
	return svc
}

// isS3ControlHost reports whether host, with ".amazonaws.com" already removed, is an S3
// Control endpoint: "s3-control.{region}", "s3-control-fips.{region}", or either with a
// ".dualstack" label after it, each optionally prefixed "{AccountId}.". The s3control model
// gives its account-scoped operations the endpoint hostPrefix "{AccountId}.", so the first
// label is often the caller's account ID rather than the service, and taking it would name a
// service "123456789012". A custom endpoint ("{AccountId}.localhost") carries no such label;
// ParseAWSRequest recognizes it by path and header instead ([isS3ControlRequest]) (#1717).
func isS3ControlHost(host string) bool {
	_, ok := s3ControlHostRegionLabel(strings.Split(host, "."))
	return ok
}

// s3ControlHostRegionLabel finds the S3 Control service label in the labels of a host with
// ".amazonaws.com" removed, and returns the label naming the region: the one after the service,
// or after "dualstack" when that follows it. ok is false when the host is not an S3 Control
// endpoint, which includes one whose region label is not a Region.
func s3ControlHostRegionLabel(labels []string) (region string, ok bool) {
	for i, label := range labels {
		if i > 1 || i+1 >= len(labels) {
			return "", false
		}
		if label != "s3-control" && label != "s3-control-fips" {
			continue
		}
		if i == 1 && (labels[0] == "" || !isDigitsOnly(labels[0])) {
			return "", false
		}
		next := labels[i+1]
		if next == "dualstack" && i+2 < len(labels) {
			next = labels[i+2]
		}
		if regionCandidate(next) == "" {
			return "", false
		}
		return next, true
	}
	return "", false
}

// extractServiceFromPath returns the service named by the first path segment when the URL path
// begins with "/service/<name>/", the shape of a Smithy RPC v2 CBOR request
// (/service/<ServiceName>/operation/<Op>). The segment is the Smithy service shape's name —
// "GraniteServiceVersion20100801" for CloudWatch, "Route53AutoNaming_v20170314" for Cloud Map —
// and is reduced by [serviceFromNamespace], the reduction an X-Amz-Target namespace takes.
func extractServiceFromPath(urlPath string) string {
	// Expected pattern: /service/<name>/...
	const prefix = "/service/"
	if !strings.HasPrefix(urlPath, prefix) {
		return ""
	}
	name := urlPath[len(prefix):]
	if slash := strings.IndexByte(name, '/'); slash >= 0 {
		name = name[:slash]
	}
	if name == "" {
		return ""
	}
	return serviceFromNamespace(name)
}

// extractOperationFromPath extracts the operation name from a Smithy RPC v2
// URL of the form /service/<ServiceId>/operation/<OperationName>.
func extractOperationFromPath(urlPath string) string {
	const opToken = "/operation/"
	idx := strings.Index(urlPath, opToken)
	if idx < 0 {
		return ""
	}
	op := urlPath[idx+len(opToken):]
	if slash := strings.IndexByte(op, '/'); slash >= 0 {
		op = op[:slash]
	}
	return op
}

// isRESTProtocolService reports whether service is a built-in plugin whose protocol is REST-JSON
// or REST-XML ([PluginRouting.REST]), so that its operation is named by method and path and by
// nothing else (#1787).
func isRESTProtocolService(service string) bool {
	return pluginRouting[service].REST
}

// extractOperation determines the API operation from available signals, in
// priority order: X-Amz-Target suffix, Action query/form parameter, Smithy
// RPC v2 URL path, HTTP method. ParseAWSRequest does not consult it for a REST
// service ([isRESTProtocolService]).
func extractOperation(target string, params map[string]string, method, urlPath string) string {
	// 1. X-Amz-Target: "AmazonDynamoDB.GetItem" → "GetItem"
	if target != "" {
		if dot := strings.LastIndexByte(target, '.'); dot >= 0 && dot < len(target)-1 {
			return target[dot+1:]
		}
	}

	// 2. Action query/form parameter (EC2, SQS, SNS, …).
	if action := params["Action"]; action != "" {
		return action
	}

	// 3. Smithy RPC v2 URL: /service/<ServiceId>/operation/<OperationName>
	if op := extractOperationFromPath(urlPath); op != "" {
		return op
	}

	// 4. Fallback: HTTP method.
	return method
}

// extractRegion determines the AWS region from available signals.
func extractRegion(host, authHeader string) string {
	// 1. Host: "<service>.<region>.amazonaws.com"
	if region := extractRegionFromHost(host); region != "" {
		return region
	}

	// 2. Authorization SigV4 credential scope.
	if region := extractRegionFromAuth(authHeader); region != "" {
		return region
	}

	// 3. Default region.
	return defaultRegion
}

// extractRegionFromHost parses the region segment from a Host header value
// such as "s3.us-west-2.amazonaws.com" or
// "mybucket.s3.us-east-1.amazonaws.com" (virtual-hosted S3).
//
// Every candidate is checked against the shape of a region code before being
// returned, so an unrecognized host layout yields "" rather than a service name
// masquerading as a region; see regionCandidate.
func extractRegionFromHost(host string) string {
	// Strip port if present.
	if colon := strings.LastIndexByte(host, ':'); colon > 0 {
		host = host[:colon]
	}

	if !strings.HasSuffix(host, ".amazonaws.com") {
		return ""
	}
	trimmed := strings.TrimSuffix(host, ".amazonaws.com")

	parts := strings.Split(trimmed, ".")

	// For S3 virtual-hosted and path-style hosts the region (if present) is the
	// segment immediately after the literal "s3" token.
	for i, p := range parts {
		if p == "s3" {
			if i+1 < len(parts) {
				return regionCandidate(parts[i+1])
			}
			return "" // s3 at the end → global, no region
		}
	}

	// S3 Control: "{AccountId}.s3-control[-fips][.dualstack].{region}"; see isS3ControlHost.
	if region, ok := s3ControlHostRegionLabel(parts); ok {
		return regionCandidate(region)
	}

	// execute-api runtime: "{apiId}.execute-api.{region}".
	if len(parts) >= 3 && parts[1] == "execute-api" {
		return regionCandidate(parts[2])
	}

	// "api.<service>.<region>": the layout the Price List Query API and other
	// services that front their endpoint with a literal "api" label use, e.g.
	// "api.pricing.us-east-1.amazonaws.com". Without this the region is read
	// from the wrong label (#403).
	if len(parts) >= 3 && parts[0] == "api" {
		return regionCandidate(parts[2])
	}

	// Non-S3: "<service>.<region>" or just "<service>".
	if len(parts) < 2 {
		return ""
	}
	return regionCandidate(parts[1])
}

// regionCandidate returns s when it has the shape of an AWS region code, and ""
// otherwise.
//
// This is what makes extractRegionFromHost fail closed. Without it, a host
// layout the parser does not recognize still produced an answer — whichever
// label happened to sit in the position a region usually occupies, which is
// typically a service name — and a caller had no way to tell that apart from a
// real region. Returning "" instead routes the request through the fallbacks
// extractRegion already has: the SigV4 credential scope, then defaultRegion.
//
// The shape is a two-letter geography, one or two lowercase words, and a
// trailing ordinal: "us-east-1", "ap-southeast-4", "il-central-1",
// "cn-northwest-1", and the four-segment partition forms "us-gov-west-1" and
// "us-iso-east-1". Verified against the region table in the AWS General
// Reference (docs.aws.amazon.com/general/latest/gr/rande.html).
func regionCandidate(s string) string {
	segs := strings.Split(s, "-")
	if len(segs) < 3 || len(segs) > 4 {
		return ""
	}
	// Geography: exactly two lowercase letters — us, ap, eu, af, me, sa, ca,
	// il, mx, cn.
	if len(segs[0]) != 2 || !isLowerAlpha(segs[0]) {
		return ""
	}
	// Compass and partition words: east, southeast, central, gov, iso.
	for _, seg := range segs[1 : len(segs)-1] {
		if seg == "" || !isLowerAlpha(seg) {
			return ""
		}
	}
	// Trailing ordinal: digits only.
	last := segs[len(segs)-1]
	if last == "" {
		return ""
	}
	for _, c := range last {
		if c < '0' || c > '9' {
			return ""
		}
	}
	return s
}

// isLowerAlpha reports whether s consists only of the ASCII letters a-z. An
// empty string satisfies it vacuously; callers that care reject "" themselves.
func isLowerAlpha(s string) bool {
	for _, c := range s {
		if c < 'a' || c > 'z' {
			return false
		}
	}
	return true
}

// normalizeS3VirtualHost detects an S3 virtual-hosted-style request
// (e.g., mybucket.s3[.<region>].amazonaws.com) and returns the bucket name,
// the normalised path (with bucket prepended), and ok=true when detected.
// For path-style S3 (s3[.<region>].amazonaws.com) and non-S3 hosts ok is false.
func normalizeS3VirtualHost(host, urlPath string) (bucket, normPath string, ok bool) {
	// Strip port if present.
	if colon := strings.LastIndexByte(host, ':'); colon > 0 {
		host = host[:colon]
	}

	if !strings.HasSuffix(host, ".amazonaws.com") {
		return "", "", false
	}
	trimmed := strings.TrimSuffix(host, ".amazonaws.com")

	// Find the "s3" segment.
	parts := strings.Split(trimmed, ".")
	s3Idx := -1
	for i, p := range parts {
		if p == "s3" {
			s3Idx = i
			break
		}
	}

	// s3Idx == 0 means path-style (s3.amazonaws.com or s3.<region>.amazonaws.com).
	// s3Idx < 0 means not an S3 host at all.
	if s3Idx <= 0 {
		return "", "", false
	}

	// Bucket is everything before the "s3" token.
	bucket = strings.Join(parts[:s3Idx], ".")
	// Normalised path: /<bucket><urlPath>.
	normPath = "/" + bucket + urlPath
	return bucket, normPath, true
}

// normalizeS3CustomEndpointVirtualHost detects virtual-hosted-style S3 requests
// sent to a non-amazonaws.com base endpoint (e.g. my-bucket.localhost:4566).
// AWS SDK v2 always prepends the bucket name to the configured base-endpoint
// host, so when callers use config.WithBaseEndpoint the Host header looks like
// "<bucket>.<emulator-host>:<port>" rather than the usual
// "<bucket>.s3.<region>.amazonaws.com".
//
// This function must only be called after the service has already been
// identified as "s3" via another signal (SigV4 credential scope); it should
// not be used as a standalone service detector.
func normalizeS3CustomEndpointVirtualHost(host, urlPath string) (bucket, normPath string, ok bool) {
	// Strip port.
	if colon := strings.LastIndexByte(host, ':'); colon > 0 {
		host = host[:colon]
	}

	// Standard amazonaws.com virtual-hosted paths are handled by
	// normalizeS3VirtualHost; skip them here.
	if strings.HasSuffix(host, ".amazonaws.com") {
		return "", "", false
	}

	// IPv4 addresses (e.g. "127.0.0.1") contain dots and would be incorrectly
	// treated as virtual-hosted hosts. IPv6 addresses in bracket notation
	// (e.g. "[::1]") must also be excluded. Both are always path-style.
	ipHost := host
	if strings.HasPrefix(ipHost, "[") && strings.HasSuffix(ipHost, "]") {
		ipHost = ipHost[1 : len(ipHost)-1] // strip "[" / "]" from IPv6 URL notation
	}
	if net.ParseIP(ipHost) != nil {
		return "", "", false
	}

	// The bucket is the first DNS label when the host has at least one dot.
	// A bare hostname (e.g. "localhost") has no dot and is path-style.
	dot := strings.IndexByte(host, '.')
	if dot <= 0 {
		return "", "", false
	}

	bucket = host[:dot]
	normPath = "/" + bucket + urlPath
	return bucket, normPath, true
}

// extractRegionFromAuth parses the credential scope embedded in a SigV4
// Authorization header, e.g.:
//
//	AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, …
func extractRegionFromAuth(authHeader string) string {
	const credPrefix = "Credential="
	idx := strings.Index(authHeader, credPrefix)
	if idx < 0 {
		return ""
	}
	cred := authHeader[idx+len(credPrefix):]
	// Trim trailing comma or space.
	if end := strings.IndexAny(cred, ", "); end > 0 {
		cred = cred[:end]
	}
	// cred is now: "<access-key>/<date>/<region>/<service>/aws4_request"
	parts := strings.Split(cred, "/")
	if len(parts) < 3 {
		return ""
	}
	return parts[2]
}

// extractServiceFromAuth parses the AWS service name from the SigV4
// Authorization header credential scope, e.g.:
//
//	AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20130524/us-east-1/sts/aws4_request, …
//
// This is the authoritative fallback for query-protocol requests that arrive at
// a single base endpoint (e.g. localhost:4566) where the Host header does not
// identify the service.
func extractServiceFromAuth(authHeader string) string {
	const credPrefix = "Credential="
	idx := strings.Index(authHeader, credPrefix)
	if idx < 0 {
		return ""
	}
	cred := authHeader[idx+len(credPrefix):]
	if end := strings.IndexAny(cred, ", "); end > 0 {
		cred = cred[:end]
	}
	// cred is now: "<access-key>/<date>/<region>/<service>/aws4_request"
	parts := strings.Split(cred, "/")
	if len(parts) < 4 {
		return ""
	}
	svc := strings.ToLower(parts[3])
	if canonical, ok := targetServiceAliases[svc]; ok {
		return canonical
	}
	return svc
}

// generateRequestID produces a unique, unseeded request ID string. It is what a server
// with no run.seed assigns, through an unseeded [RequestIDSource]; a seeded source
// assigns `req-<prefix>-<n>` instead, distinct by its counter rather than by the clock
// (#1598).
//
// An unseeded request's id still derives from the wall clock, deliberately. What the
// determinism rule asks for is that a *recorded* run replays to the same bytes, and
// that is met by recording the value on the event ([Event.RequestID]) and
// dispatching a replay with it (see replayRequestID) rather than by deriving the id
// from the request. Deriving it would collide two identical requests onto one id —
// the same objection iamSLRTaskUUID's comment records — and every consumer that
// correlates a response with a log line needs them distinct. Making every minted
// value derived, request ids included, is #856's question, not this one's (#866).
//
// #856 made distinctness load-bearing rather than merely tidy: every other identifier a
// request mints is derived from this one ([RequestContext.IDs]), so two requests sharing an
// id would mint the same volume id as each other. The wall clock alone does not guarantee
// that — Windows and some container runtimes report a coarse monotonic clock, and two
// requests served within one tick would agree — so a random suffix is appended. It costs
// nothing in reproducibility: the value is recorded on the event and restored on replay, not
// re-derived.
func generateRequestID() string {
	return fmt.Sprintf("req-%d-%s", time.Now().UnixNano(), NewIDMint("").Hex(4))
}

// repeatedQueryParams returns the query-string keys q carries more than once, with every value in
// the order sent, or nil when no key repeats. See [AWSRequest.MultiValueParams].
func repeatedQueryParams(q url.Values) map[string][]string {
	var out map[string][]string
	for k, vs := range q {
		if len(vs) < 2 {
			continue
		}
		if out == nil {
			out = make(map[string][]string)
		}
		out[k] = vs
	}
	return out
}
