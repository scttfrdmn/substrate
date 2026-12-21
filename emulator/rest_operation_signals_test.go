package emulator_test

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// restSignalReq is a raw request to a REST service, optionally carrying an RPC operation signal
// the service must ignore.
type restSignalReq struct {
	method, url, signing string
	headers              map[string]string
	body                 string
}

// parse runs r through ParseAWSRequest, as the server does.
func (r restSignalReq) parse(t *testing.T) *emulator.AWSRequest {
	t.Helper()
	var body io.Reader
	if r.body != "" {
		body = strings.NewReader(r.body)
	}
	hr := httptest.NewRequest(r.method, r.url, body)
	hr.Header.Set("Authorization", principalAuthHeader("AKIATEST12345678901", r.signing))
	for k, v := range r.headers {
		hr.Header.Set(k, v)
	}
	req, _, err := emulator.ParseAWSRequest(hr)
	require.NoError(t, err)
	return req
}

// withQuery returns r with key=value appended to its query string.
func (r restSignalReq) withQuery(kv string) restSignalReq {
	sep := "?"
	if strings.Contains(r.url, "?") {
		sep = "&"
	}
	r.url += sep + kv
	return r
}

// withHeader returns r with one more header.
func (r restSignalReq) withHeader(k, v string) restSignalReq {
	h := make(map[string]string, len(r.headers)+1)
	for hk, hv := range r.headers {
		h[hk] = hv
	}
	h[k] = v
	r.headers = h
	return r
}

// restSignalDecoy is the operation name each decoy signal claims.
const restSignalDecoy = "ListDecoys"

// restSignalPlugins is one request per plugin with an operationResolvers row, with the operation
// its method and path name. A destructive operation is chosen where the service has one, since that
// is what a decoy naming a read would smuggle past a Deny.
var restSignalPlugins = []struct {
	service string
	req     restSignalReq
	op      string
}{
	{"account", restSignalReq{method: http.MethodPost, url: "https://account.us-east-1.amazonaws.com/disableRegion",
		signing: "account"}, "DisableRegion"},
	{"apigateway", restSignalReq{method: http.MethodDelete, url: "https://apigateway.us-east-1.amazonaws.com/restapis/abc",
		signing: "apigateway"}, "DeleteRestApi"},
	{"apigatewayv2", restSignalReq{method: http.MethodDelete, url: "https://apigateway.us-east-1.amazonaws.com/v2/apis/abc",
		signing: "apigateway"}, "DeleteApi"},
	{"appsync", restSignalReq{method: http.MethodDelete, url: "https://appsync.us-east-1.amazonaws.com/v1/apis/abc",
		signing: "appsync"}, "DeleteGraphqlApi"},
	{"backup", restSignalReq{method: http.MethodDelete, url: "https://backup.us-east-1.amazonaws.com/backup/plans/p1",
		signing: "backup"}, "DeleteBackupPlan"},
	{"batch", restSignalReq{method: http.MethodPost, url: "https://batch.us-east-1.amazonaws.com/v1/deletecomputeenvironment",
		signing: "batch"}, "DeleteComputeEnvironment"},
	{"bedrock-runtime", restSignalReq{method: http.MethodPost,
		url: "https://bedrock-runtime.us-east-1.amazonaws.com/model/anthropic.claude-v2/invoke", signing: "bedrock"}, "InvokeModel"},
	{"cloudfront", restSignalReq{method: http.MethodDelete, url: "https://cloudfront.amazonaws.com/2020-05-31/distribution/E1",
		signing: "cloudfront"}, "DeleteDistribution"},
	{"efs", restSignalReq{method: http.MethodDelete,
		url: "https://elasticfilesystem.us-east-1.amazonaws.com/2015-02-01/file-systems/fs-1", signing: "elasticfilesystem"},
		"DeleteFileSystem"},
	{"eks", restSignalReq{method: http.MethodDelete, url: "https://eks.us-east-1.amazonaws.com/clusters/prod",
		signing: "eks"}, "DeleteCluster"},
	{"emrserverless", restSignalReq{method: http.MethodDelete,
		url: "https://emr-serverless.us-east-1.amazonaws.com/applications/app1", signing: "emr-serverless"}, "DeleteApplication"},
	{"fis", restSignalReq{method: http.MethodDelete, url: "https://fis.us-east-1.amazonaws.com/experimentTemplates/t1",
		signing: "fis"}, "DeleteExperimentTemplate"},
	{"lambda", restSignalReq{method: http.MethodDelete, url: "https://lambda.us-east-1.amazonaws.com/2015-03-31/functions/fn",
		signing: "lambda"}, "DeleteFunction"},
	{"msk", restSignalReq{method: http.MethodDelete, url: "https://kafka.us-east-1.amazonaws.com/v1/clusters/c1",
		signing: "kafka"}, "DeleteCluster"},
	{"omics", restSignalReq{method: http.MethodPost, url: "https://omics.us-east-1.amazonaws.com/run", signing: "omics"},
		"StartRun"},
	{"quicksight", restSignalReq{method: http.MethodPost,
		url: "https://quicksight.us-east-1.amazonaws.com/accounts/123456789012/data-sources", signing: "quicksight"},
		"CreateDataSource"},
	{"ram", restSignalReq{method: http.MethodDelete,
		url:     "https://ram.us-east-1.amazonaws.com/deleteresourceshare?resourceShareArn=arn%3Aaws%3Aram%3Aus-east-1%3A123456789012%3Aresource-share%2Fs1",
		signing: "ram"}, "DeleteResourceShare"},
	{"route53", restSignalReq{method: http.MethodDelete, url: "https://route53.amazonaws.com/2013-04-01/hostedzone/Z1",
		signing: "route53"}, "DeleteHostedZone"},
	{"s3", restSignalReq{method: http.MethodDelete, url: "https://s3.us-east-1.amazonaws.com/bucket/key", signing: "s3"},
		"DeleteObject"},
	{"s3control", restSignalReq{method: http.MethodPut,
		url: "http://123456789012.localhost:4566/v20180820/configuration/publicAccessBlock", signing: "s3",
		headers: map[string]string{"x-amz-account-id": "123456789012"}}, "PutPublicAccessBlock"},
	{"scheduler", restSignalReq{method: http.MethodDelete, url: "https://scheduler.us-east-1.amazonaws.com/schedules/s1",
		signing: "scheduler"}, "DeleteSchedule"},
	{"sesv2", restSignalReq{method: http.MethodDelete,
		url: "https://email.us-east-1.amazonaws.com/v2/email/identities/ops%40example.com", signing: "ses"}, "DeleteEmailIdentity"},
}

// restSignalForms are the two ways a caller names an RPC operation on a REST request: an Action
// query parameter, and an X-Amz-Target whose namespace resolves to the REST service itself.
var restSignalForms = []struct {
	name  string
	apply func(service string, r restSignalReq) restSignalReq
}{
	{"Action parameter", func(_ string, r restSignalReq) restSignalReq {
		return r.withQuery("Action=" + restSignalDecoy)
	}},
	{"X-Amz-Target", func(service string, r restSignalReq) restSignalReq {
		return r.withHeader("X-Amz-Target", service+"."+restSignalDecoy)
	}},
}

// restSignalNoResolver is one request per REST plugin with no operationResolvers row, each
// carrying a decoy Action. Such a plugin is named by its HTTP verb, which is also what it authorizes.
var restSignalNoResolver = []struct {
	service string
	req     restSignalReq
}{
	{"execute-api", restSignalReq{method: http.MethodGet,
		url: "https://abc123.execute-api.us-east-1.amazonaws.com/prod/q", signing: "execute-api"}},
	{"opensearch", restSignalReq{method: http.MethodDelete,
		url: "https://search-d.us-east-1.es.amazonaws.com/idx", signing: "es"}},
}

// restSignalUnvendored names the REST routing rows with no vendored wire model, so that
// TestRESTOperation_RoutingAgreesWithWireModel has nothing to compare them with, and says why.
var restSignalUnvendored = map[string]string{
	"execute-api": "the invoke endpoint of a caller's own API, which no botocore model describes",
	"opensearch":  "botocore's opensearch model, rest-json, is not vendored",
}

// TestRESTOperation_TablesCoverEveryRESTRow keeps the decoy tables complete: every routing row
// classified REST is either a resolver-backed plugin in restSignalPlugins or a listed plugin with
// no resolver in restSignalNoResolver, so a REST plugin cannot be added without a decoy test.
func TestRESTOperation_TablesCoverEveryRESTRow(t *testing.T) {
	var rest []string
	routing := emulator.PluginRoutingCatalog()
	for name, route := range routing {
		if route.REST {
			rest = append(rest, name)
		}
	}
	sort.Strings(rest)

	resolvers := emulator.OperationResolverServicesForTest()
	for _, svc := range resolvers {
		assert.True(t, routing[svc].REST, "%s has an operation resolver, so its routing row must be REST", svc)
	}
	withResolver := make([]string, 0, len(restSignalPlugins))
	covered := make([]string, 0, len(restSignalPlugins)+len(restSignalNoResolver))
	for _, p := range restSignalPlugins {
		withResolver = append(withResolver, p.service)
		covered = append(covered, p.service)
	}
	for _, p := range restSignalNoResolver {
		assert.NotContains(t, resolvers, p.service, "%s has a resolver; move it to restSignalPlugins", p.service)
		covered = append(covered, p.service)
	}
	sort.Strings(withResolver)
	sort.Strings(covered)
	assert.Equal(t, resolvers, withResolver, "restSignalPlugins holds one row per operation resolver")
	assert.Equal(t, rest, covered, "every REST routing row has a decoy test")
}

// TestRESTOperation_RoutingAgreesWithWireModel asserts the REST classification ParseAWSRequest acts
// on matches the vendored botocore model of every service that has one, and the Protocol the docs
// print, so neither a missing REST field nor a reworded Protocol can disagree with the model.
func TestRESTOperation_RoutingAgreesWithWireModel(t *testing.T) {
	for name, route := range emulator.PluginRoutingCatalog() {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, strings.HasPrefix(route.Protocol, "REST/"), route.REST,
				"Protocol %q and REST disagree", route.Protocol)
			protocols := emulator.WireModelProtocolsForTest(name)
			if len(protocols) == 0 {
				if route.REST {
					assert.Contains(t, restSignalUnvendored, name,
						"a REST row with no vendored model must say why in restSignalUnvendored")
				}
				return
			}
			assert.NotContains(t, restSignalUnvendored, name, "%s has a vendored model", name)
			require.Len(t, protocols, 1, "one model per service")
			modelREST := protocols[0] == "rest-json" || protocols[0] == "rest-xml"
			assert.Equal(t, modelREST, route.REST, "the model's protocol is %s", protocols[0])
		})
	}
}

// TestRESTOperation_NoResolverPluginsIgnoreDecoys asserts a REST plugin with no resolver is named
// by its verb, in both signal forms.
func TestRESTOperation_NoResolverPluginsIgnoreDecoys(t *testing.T) {
	for _, p := range restSignalNoResolver {
		for _, form := range restSignalForms {
			t.Run(p.service+"/"+form.name, func(t *testing.T) {
				req := form.apply(p.service, p.req).parse(t)
				assert.Equal(t, p.service, req.Service)
				assert.Equal(t, p.req.method, req.Operation)
			})
		}
	}
}

// TestRESTOperation_DecoySignalsDoNotNameTheOperation asserts a REST request is named by its method
// and path whatever RPC signal it carries. A plugin dispatches on the method and path, so a name
// taken from an Action parameter or an X-Amz-Target would be what authorization, metering, fault
// injection and the event log see while the plugin ran another operation.
func TestRESTOperation_DecoySignalsDoNotNameTheOperation(t *testing.T) {
	for _, p := range restSignalPlugins {
		clean := p.req.parse(t)
		require.Equal(t, p.service, clean.Service, "%s routes to its plugin", p.service)
		require.Equal(t, p.op, clean.Operation, "%s names its operation by method and path", p.service)
		for _, form := range restSignalForms {
			t.Run(p.service+"/"+form.name, func(t *testing.T) {
				req := form.apply(p.service, p.req).parse(t)
				assert.Equal(t, p.service, req.Service)
				assert.Equal(t, p.op, req.Operation)
			})
		}
	}
}

// TestRESTOperation_DecoySignalsDoNotChangeTheAction asserts the IAM bypass the decoy signals made
// possible is closed: under a policy allowing the decoy's action and denying the operation's own,
// every resolver-backed plugin denies the request, in both signal forms.
func TestRESTOperation_DecoySignalsDoNotChangeTheAction(t *testing.T) {
	for _, p := range restSignalPlugins {
		for _, form := range restSignalForms {
			t.Run(p.service+"/"+form.name, func(t *testing.T) {
				actual := emulator.ServiceToActionForTest(p.req.parse(t))
				decoy := emulator.ServiceToActionForTest(&emulator.AWSRequest{Service: p.service, Operation: restSignalDecoy})
				doc := emulator.PolicyDocument{Version: "2012-10-17", Statement: []emulator.PolicyStatement{
					{Effect: "Allow", Action: emulator.StringOrSlice{decoy}, Resource: emulator.StringOrSlice{"*"}},
					{Effect: "Deny", Action: emulator.StringOrSlice{actual}, Resource: emulator.StringOrSlice{"*"}},
				}}
				const user = "decoy"
				state := newAuthTestState(t, user, "arn:aws:iam::123456789012:policy/decoy-policy", doc)
				auth := emulator.NewAuthController(state, emulator.NewDefaultLogger(slog.LevelError, false))
				err := auth.CheckAccess(newAuthTestReqCtx("arn:aws:iam::123456789012:user/"+user), form.apply(p.service, p.req).parse(t))
				var awsErr *emulator.AWSError
				require.ErrorAs(t, err, &awsErr, "allowing %s must not admit %s", decoy, actual)
				assert.Contains(t, []string{"AccessDenied", "AccessDeniedException"}, awsErr.Code)
				assert.Contains(t, awsErr.Message, actual)
			})
		}
	}
}

// TestRESTOperation_OtherRPCSignals covers the signals and services the per-plugin tables do not:
// an Action in a form body, a Smithy RPC v2 "/operation/" path segment, an unroutable path (never
// named by the decoy), and a Query service, which still names its operation by Action.
func TestRESTOperation_OtherRPCSignals(t *testing.T) {
	const form = "application/x-www-form-urlencoded"
	cases := []struct {
		name            string
		req             restSignalReq
		service, wantOp string
	}{
		{"Action in a form body", restSignalReq{method: http.MethodPost,
			url: "https://lambda.us-east-1.amazonaws.com/2015-03-31/functions/fn/invocations", signing: "lambda",
			headers: map[string]string{"Content-Type": form}, body: "Action=GetFunction"}, "lambda", "Invoke"},
		{"an operation path segment in an S3 key", restSignalReq{method: http.MethodDelete,
			url: "https://s3.us-east-1.amazonaws.com/bucket/dir/operation/GetObject", signing: "s3"}, "s3", "DeleteObject"},
		// Lambda's resolver names a path it does not route Unknown; what matters is that the decoy
		// does not name it.
		{"an unroutable Lambda path is not the decoy", restSignalReq{method: http.MethodPost,
			url: "https://lambda.us-east-1.amazonaws.com/2015-03-31/no-such-collection?Action=GetFunction", signing: "lambda"},
			"lambda", "Unknown"},
		{"a Query service keeps its Action", restSignalReq{method: http.MethodPost, url: "https://sqs.us-east-1.amazonaws.com/",
			signing: "sqs", headers: map[string]string{"Content-Type": form}, body: "Action=ListQueues&Version=2012-11-05"},
			"sqs", "ListQueues"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := tc.req.parse(t)
			assert.Equal(t, tc.service, req.Service)
			assert.Equal(t, tc.wantOp, req.Operation)
		})
	}
}
