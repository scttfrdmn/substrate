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

// TestRESTOperation_TableCoversEveryResolver keeps restSignalPlugins complete: a REST plugin added
// to operationResolvers without a row here would ship without the decoy tests below.
func TestRESTOperation_TableCoversEveryResolver(t *testing.T) {
	got := make([]string, 0, len(restSignalPlugins))
	for _, p := range restSignalPlugins {
		got = append(got, p.service)
	}
	sort.Strings(got)
	assert.Equal(t, emulator.OperationResolverServicesForTest(), got)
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

// TestRESTOperation_OtherRPCSignals covers the signals and services the per-plugin table does not:
// an Action in a form body, a Smithy RPC v2 "/operation/" path segment, the two REST plugins with
// no resolver (named by their verb), an unroutable path (never named by the decoy), and a Query
// service, which still names its operation by Action.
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
		{"OpenSearch has no resolver", restSignalReq{method: http.MethodDelete,
			url: "https://search-d.us-east-1.es.amazonaws.com/idx?Action=ESHttpGet", signing: "es"}, "opensearch", http.MethodDelete},
		{"execute-api has no resolver", restSignalReq{method: http.MethodGet,
			url: "https://abc123.execute-api.us-east-1.amazonaws.com/prod/q?Action=SendMessage", signing: "execute-api"},
			"execute-api", http.MethodGet},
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
