package emulator_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scttfrdmn/substrate/emulator"
)

// publishedIAMActions reads every action name the vendored Service Authorization Reference
// publishes, keyed by service prefix: the full snapshots under authzref and the action-name
// snapshot beside them (authzref/actions.json). Both come from the same reference, refreshed
// by `make authz-reference-fetch`.
func publishedIAMActions(t *testing.T) map[string]map[string]bool {
	t.Helper()
	const dir = "authzref"
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)

	published := make(map[string]map[string]bool)
	add := func(prefix string, names []string) {
		require.NotContains(t, published, prefix, "%s is vendored twice", prefix)
		set := make(map[string]bool, len(names))
		for _, n := range names {
			set[n] = true
		}
		published[prefix] = set
	}
	for _, e := range entries {
		raw, err := os.ReadFile(filepath.Join(dir, e.Name())) //nolint:gosec // a file under the test's own data directory.
		require.NoError(t, err)
		if e.Name() == "actions.json" {
			var idx struct {
				Services []struct {
					Name    string   `json:"Name"`
					Actions []string `json:"Actions"`
				} `json:"Services"`
			}
			require.NoError(t, json.Unmarshal(raw, &idx))
			for _, svc := range idx.Services {
				add(svc.Name, svc.Actions)
			}
			continue
		}
		var svc struct {
			Name    string `json:"Name"`
			Actions []struct {
				Name string `json:"Name"`
			} `json:"Actions"`
		}
		require.NoError(t, json.Unmarshal(raw, &svc), e.Name())
		names := make([]string, len(svc.Actions))
		for i, a := range svc.Actions {
			names[i] = a.Name
		}
		add(svc.Name, names)
	}
	return published
}

// requirePublished fails unless action is one the vendored reference publishes.
func requirePublished(t *testing.T, published map[string]map[string]bool, action, context string) {
	t.Helper()
	prefix, name, ok := strings.Cut(action, ":")
	require.True(t, ok, "%s: %q is not prefix:name", context, action)
	set, vendored := published[prefix]
	require.True(t, vendored,
		"%s: the IAM prefix %q is not in the vendored reference; add it to actionServices in "+
			"cmd/gen-authz-reference/main.go and run `make authz-reference-fetch`", context, prefix)
	assert.True(t, set[name],
		"%s authorizes as %s, which the Service Authorization Reference does not publish; name the "+
			"action AWS authorizes it as in iamServices (emulator/authz_actions.go)", context, action)
}

// newDefaultRegistryForAuthz returns a registry holding every default plugin.
func newDefaultRegistryForAuthz(t *testing.T) *emulator.PluginRegistry {
	t.Helper()
	tc := emulator.NewTimeController(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	registry := emulator.NewPluginRegistry()
	store := emulator.NewEventStore(emulator.DefaultConfig().EventStore.ToEventStoreConfig(),
		emulator.WithTimeController(tc))
	require.NoError(t, emulator.RegisterDefaultPlugins(context.Background(), registry,
		emulator.NewMemoryStateManager(), tc, emulator.NewDefaultLogger(slog.LevelError, false), store, nil))
	return registry
}

// A plugin registered without an IAM decision would be authorized under its own registration
// name, which no AWS policy names: a Deny written in AWS's terms would never apply to it. The
// assertion is driven from the registry, so a new plugin fails here whatever it is called.
func TestIAMActions_EveryRegisteredPluginHasAnEntry(t *testing.T) {
	t.Parallel()
	prefixes := emulator.IAMServicePrefixesForTest()
	names := newDefaultRegistryForAuthz(t).Names()
	require.NotEmpty(t, names)
	for _, name := range names {
		assert.Contains(t, prefixes, name,
			"plugin %q has no iamServices entry (emulator/authz_actions.go): give it the service prefix "+
				"the Service Authorization Reference publishes its actions under", name)
	}
	for name := range prefixes {
		assert.Contains(t, names, name, "iamServices names %q, which is not a registered plugin", name)
	}
}

// Every routed operation of every plugin resolves to actions the Service Authorization
// Reference publishes. This is the check that finds a plugin authorized under its
// registration name (msk:DeleteCluster for kafka:DeleteCluster) and an operation whose action
// is not its own name (sqs:SendMessageBatch for sqs:SendMessage) (#1793).
//
// The request carries no body, so an operation whose actions are read from the request
// resolves to every action it can require; each of those must be published too.
func TestIAMActions_EveryRoutedOperationIsAPublishedAction(t *testing.T) {
	t.Parallel()
	published := publishedIAMActions(t)
	prefixes := emulator.IAMServicePrefixesForTest()
	verbNamed := emulator.IAMVerbNamedServicesForTest()

	checked := 0
	for _, svc := range emulator.RoutedServices() {
		if slices.Contains(verbNamed, svc) {
			continue
		}
		for _, op := range emulator.RoutedOperations(svc) {
			actions := emulator.IAMActionsForTest(&emulator.AWSRequest{Service: svc, Operation: op}, svc, op)
			require.NotEmpty(t, actions, "%s %s", svc, op)
			for _, action := range actions {
				assert.True(t, strings.HasPrefix(action, prefixes[svc]+":"),
					"%s %s authorizes as %s, outside its prefix %q", svc, op, action, prefixes[svc])
				requirePublished(t, published, action, svc+" "+op)
				checked++
			}
		}
	}
	assert.Greater(t, checked, 1000, "the walk must cover the operation catalog")
}

// The services whose action is not named by operation resolve through the request. Pinning
// the set means a service moved to a new form is reviewed here, where its actions are checked.
func TestIAMActions_VerbNamedServices(t *testing.T) {
	t.Parallel()
	published := publishedIAMActions(t)
	assert.Equal(t, []string{"apigateway", "apigatewayv2", "execute-api", "opensearch"},
		emulator.IAMVerbNamedServicesForTest())

	verbs := []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete}
	for _, svc := range []string{"apigateway", "apigatewayv2"} {
		for _, verb := range verbs {
			req := &emulator.AWSRequest{Service: svc, Operation: "CreateApi", HTTPMethod: verb}
			got := emulator.IAMActionsForTest(req, svc, req.Operation)
			assert.Equal(t, []string{"apigateway:" + verb}, got, "%s %s", svc, verb)
			requirePublished(t, published, got[0], svc+" "+verb)
		}
	}

	osVerbs := map[string]string{
		http.MethodGet: "ESHttpGet", http.MethodHead: "ESHttpHead", http.MethodPut: "ESHttpPut",
		http.MethodPost: "ESHttpPost", http.MethodDelete: "ESHttpDelete", http.MethodPatch: "ESHttpPatch",
	}
	for verb, name := range osVerbs {
		req := &emulator.AWSRequest{Service: "opensearch", Operation: verb, HTTPMethod: verb,
			Headers: map[string]string{"Host": "search-logs-abc123.us-east-1.es.amazonaws.com"}}
		got := emulator.IAMActionsForTest(req, req.Service, req.Operation)
		assert.Equal(t, []string{"es:" + name}, got, verb)
		requirePublished(t, published, got[0], "opensearch "+verb)
	}

	// The Host header decides, because it is what the handler picks the request's store by: the
	// signing name is the caller's to choose, and must not choose the action.
	const signedForAOSS = "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261201/us-east-1/aoss/aws4_request, " +
		"SignedHeaders=host, Signature=x"
	for _, tc := range []struct {
		name, host, authorization, want string
	}{
		{"a collection endpoint", "col1.us-east-1.aoss.amazonaws.com", "", "aoss:APIAccessAll"},
		{"a collection endpoint signed for es", "col1.us-east-1.aoss.amazonaws.com",
			"AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261201/us-east-1/es/aws4_request, SignedHeaders=host, Signature=x",
			"aoss:APIAccessAll"},
		{"a base endpoint signed for aoss reaches the default domain", "localhost:4566", signedForAOSS, "es:ESHttpPut"},
		{"a domain endpoint signed for aoss", "search-logs-abc123.us-east-1.es.amazonaws.com", signedForAOSS, "es:ESHttpPut"},
		{"a domain endpoint whose scope has aoss appended", "search-logs-abc123.us-east-1.es.amazonaws.com",
			"AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261201/us-east-1/es/aws4_request/aoss/aws4_request, " +
				"SignedHeaders=host, Signature=x", "es:ESHttpPut"},
	} {
		req := &emulator.AWSRequest{Service: "opensearch", Operation: http.MethodPut, HTTPMethod: http.MethodPut,
			Headers: map[string]string{"Host": tc.host, "Authorization": tc.authorization}}
		got := emulator.IAMActionsForTest(req, req.Service, req.Operation)
		assert.Equal(t, []string{tc.want}, got, tc.name)
		requirePublished(t, published, got[0], "opensearch "+tc.name)
	}

	// With no request the operation is the verb, as it is for a REST request nothing resolved;
	// a method the reference names no action for keeps its name, which only a wildcard grants.
	assert.Equal(t, []string{"es:ESHttpGet"}, emulator.IAMActionsForTest(nil, "opensearch", http.MethodGet))
	assert.Equal(t, []string{"es:OPTIONS"}, emulator.IAMActionsForTest(
		&emulator.AWSRequest{Service: "opensearch", Operation: http.MethodOptions, HTTPMethod: http.MethodOptions},
		"opensearch", http.MethodOptions))
	assert.Equal(t, []string{"es:Search"}, emulator.IAMActionsForTest(nil, "opensearch", "Search"))

	for _, verb := range verbs {
		req := &emulator.AWSRequest{Service: "execute-api", Operation: verb, HTTPMethod: verb}
		got := emulator.IAMActionsForTest(req, req.Service, req.Operation)
		assert.Equal(t, []string{"execute-api:Invoke"}, got, verb)
		requirePublished(t, published, got[0], "execute-api "+verb)
	}
}

// One representative operation per registered plugin, and the action the Service
// Authorization Reference's Operations table authorizes it as. The walk above proves each
// action is published; this table pins which one, so a plugin cannot drift to another
// published action under the wrong prefix without a reviewer seeing the row change.
func TestIAMActions_RepresentativeActionPerPlugin(t *testing.T) {
	t.Parallel()
	tests := []struct {
		service, operation, method, host, want string
	}{
		{"account", "GetRegionOptStatus", "", "", "account:GetRegionOptStatus"},
		{"acm", "DeleteCertificate", "", "", "acm:DeleteCertificate"},
		{"apigateway", "CreateRestApi", http.MethodPost, "", "apigateway:POST"},
		{"apigatewayv2", "CreateApi", http.MethodPost, "", "apigateway:POST"},
		{"application-autoscaling", "DeleteScalingPolicy", "", "", "application-autoscaling:DeleteScalingPolicy"},
		{"appsync", "ExecuteGraphQL", "", "", "appsync:GraphQL"},
		{"athena", "DeleteWorkGroup", "", "", "athena:DeleteWorkGroup"},
		{"autoscaling", "DeleteAutoScalingGroup", "", "", "autoscaling:DeleteAutoScalingGroup"},
		{"backup", "DeleteBackupPlan", "", "", "backup:DeleteBackupPlan"},
		{"batch", "DeleteComputeEnvironment", "", "", "batch:DeleteComputeEnvironment"},
		{"bedrock-runtime", "InvokeModel", "", "", "bedrock:InvokeModel"},
		{"budgets", "DescribeBudgets", "", "", "budgets:ViewBudget"},
		{"ce", "GetCostAndUsage", "", "", "ce:GetCostAndUsage"},
		{"cloudformation", "DeleteChangeSet", "", "", "cloudformation:DeleteChangeSet"},
		{"cloudfront", "CreateDistribution", "", "", "cloudfront:CreateDistribution"},
		{"cloudtrail", "DeleteTrail", "", "", "cloudtrail:DeleteTrail"},
		{"codebuild", "DeleteProject", "", "", "codebuild:DeleteProject"},
		{"codedeploy", "DeleteApplication", "", "", "codedeploy:DeleteApplication"},
		{"codepipeline", "DeletePipeline", "", "", "codepipeline:DeletePipeline"},
		{"cognito-identity", "DeleteIdentityPool", "", "", "cognito-identity:DeleteIdentityPool"},
		{"cognito-idp", "DeleteGroup", "", "", "cognito-idp:DeleteGroup"},
		{"config", "DeleteConfigRule", "", "", "config:DeleteConfigRule"},
		{"dynamodb", "TransactGetItems", "", "", "dynamodb:GetItem"},
		{"ec2", "DeleteDhcpOptions", "", "", "ec2:DeleteDhcpOptions"},
		{"ecr", "DeletePullThroughCacheRule", "", "", "ecr:DeletePullThroughCacheRule"},
		{"ecs", "DeleteCluster", "", "", "ecs:DeleteCluster"},
		{"efs", "DeleteFileSystem", "", "", "elasticfilesystem:DeleteFileSystem"},
		{"eks", "DeleteCluster", "", "", "eks:DeleteCluster"},
		{"elasticache", "DeleteCacheCluster", "", "", "elasticache:DeleteCacheCluster"},
		{"elasticloadbalancing", "DeleteListener", "", "", "elasticloadbalancing:DeleteListener"},
		{"emrserverless", "StartJobRun", "", "", "emr-serverless:StartJobRun"},
		{"eventbridge", "PutEvents", "", "", "events:PutEvents"},
		{"execute-api", http.MethodGet, http.MethodGet, "abc123.execute-api.us-east-1.amazonaws.com", "execute-api:Invoke"},
		{"firehose", "DeleteDeliveryStream", "", "", "firehose:DeleteDeliveryStream"},
		{"fis", "DeleteExperimentTemplate", "", "", "fis:DeleteExperimentTemplate"},
		{"fsx", "DeleteFileSystem", "", "", "fsx:DeleteFileSystem"},
		{"glue", "DeleteConnection", "", "", "glue:DeleteConnection"},
		{"health", "DescribeAffectedEntities", "", "", "health:DescribeAffectedEntities"},
		{"iam", "DeleteAccessKey", "", "", "iam:DeleteAccessKey"},
		{"kinesis", "DeleteStream", "", "", "kinesis:DeleteStream"},
		{"kms", "Decrypt", "", "", "kms:Decrypt"},
		{"lambda", "Invoke", "", "", "lambda:InvokeFunction"},
		{"logs", "DeleteLogGroup", "", "", "logs:DeleteLogGroup"},
		{"monitoring", "PutMetricData", "", "", "cloudwatch:PutMetricData"},
		{"msk", "DeleteCluster", "", "", "kafka:DeleteCluster"},
		{"omics", "DeleteRun", "", "", "omics:DeleteRun"},
		{"opensearch", http.MethodDelete, http.MethodDelete, "search-logs-abc123.us-east-1.es.amazonaws.com", "es:ESHttpDelete"},
		{"organizations", "DeleteOrganization", "", "", "organizations:DeleteOrganization"},
		{"pricing", "GetAttributeValues", "", "", "pricing:GetAttributeValues"},
		{"quicksight", "CreateDataSet", "", "", "quicksight:CreateDataSet"},
		{"ram", "DeleteResourceShare", "", "", "ram:DeleteResourceShare"},
		{"rds", "DeleteDBCluster", "", "", "rds:DeleteDBCluster"},
		{"redshift", "DeleteCluster", "", "", "redshift:DeleteCluster"},
		{"redshift-data", "GetStatementResult", "", "", "redshift-data:GetStatementResult"},
		{"route53", "DeleteHealthCheck", "", "", "route53:DeleteHealthCheck"},
		{"s3", "HeadObject", "", "", "s3:GetObject"},
		{"s3control", "DeletePublicAccessBlock", "", "", "s3:PutAccountPublicAccessBlock"},
		{"sagemaker", "DeleteApp", "", "", "sagemaker:DeleteApp"},
		{"scheduler", "DeleteSchedule", "", "", "scheduler:DeleteSchedule"},
		{"secretsmanager", "DeleteResourcePolicy", "", "", "secretsmanager:DeleteResourcePolicy"},
		{"servicediscovery", "DeleteNamespace", "", "", "servicediscovery:DeleteNamespace"},
		{"servicequotas", "GetServiceQuota", "", "", "servicequotas:GetServiceQuota"},
		{"ses", "DeleteIdentity", "", "", "ses:DeleteIdentity"},
		{"sesv2", "SendEmail", "", "", "ses:SendEmail"},
		{"sns", "PublishBatch", "", "", "sns:Publish"},
		{"sqs", "SendMessageBatch", "", "", "sqs:SendMessage"},
		{"ssm", "DeleteParameter", "", "", "ssm:DeleteParameter"},
		{"sso", "DeleteAccountAssignment", "", "", "sso:DeleteAccountAssignment"},
		{"states", "DeleteActivity", "", "", "states:DeleteActivity"},
		{"sts", "GetCallerIdentity", "", "", "sts:GetCallerIdentity"},
		{"tagging", "GetResources", "", "", "tag:GetResources"},
		{"timestream", "Query", "", "", "timestream:Select"},
		{"transfer", "DeleteServer", "", "", "transfer:DeleteServer"},
		{"wafv2", "DeleteIPSet", "", "", "wafv2:DeleteIPSet"},
	}

	covered := make(map[string]bool, len(tests))
	for _, tt := range tests {
		covered[tt.service] = true
		t.Run(tt.service, func(t *testing.T) {
			t.Parallel()
			req := &emulator.AWSRequest{Service: tt.service, Operation: tt.operation, HTTPMethod: tt.method,
				Headers: map[string]string{"Host": tt.host}}
			assert.Equal(t, []string{tt.want}, emulator.IAMActionsForTest(req, tt.service, tt.operation))
		})
	}
	for name := range emulator.IAMServicePrefixesForTest() {
		assert.True(t, covered[name], "plugin %q has no representative row", name)
	}
}

// An operation AWS authorizes as more than one action, or as an action read from what the
// request carries, resolves to each of them.
func TestIAMActions_FromTheRequest(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, service, operation, body string
		want                           []string
	}{
		{"a SELECT", "dynamodb", "ExecuteStatement", `{"Statement":"SELECT * FROM \"t\""}`,
			[]string{"dynamodb:PartiQLSelect"}},
		{"a lowercase delete", "dynamodb", "ExecuteStatement", `{"Statement":"  delete from t where pk = 'a'"}`,
			[]string{"dynamodb:PartiQLDelete"}},
		{"a statement with no verb requires every PartiQL action", "dynamodb", "ExecuteStatement",
			`{"Statement":"EXPLAIN t"}`,
			[]string{"dynamodb:PartiQLSelect", "dynamodb:PartiQLInsert", "dynamodb:PartiQLUpdate", "dynamodb:PartiQLDelete"}},
		{"a body that is not JSON requires every PartiQL action", "dynamodb", "ExecuteStatement", `{`,
			[]string{"dynamodb:PartiQLSelect", "dynamodb:PartiQLInsert", "dynamodb:PartiQLUpdate", "dynamodb:PartiQLDelete"}},
		{"a batch requires each statement's action once", "dynamodb", "BatchExecuteStatement",
			`{"Statements":[{"Statement":"UPDATE t SET a = 1 WHERE pk = 'x'"},{"Statement":"INSERT INTO t VALUE {'pk':'y'}"},` +
				`{"Statement":"UPDATE t SET a = 2 WHERE pk = 'z'"}]}`,
			[]string{"dynamodb:PartiQLUpdate", "dynamodb:PartiQLInsert"}},
		{"a batch with an unreadable statement requires every PartiQL action", "dynamodb", "BatchExecuteStatement",
			`{"Statements":[{"Statement":"SELECT * FROM t"},{"Statement":"?"}]}`,
			[]string{"dynamodb:PartiQLSelect", "dynamodb:PartiQLInsert", "dynamodb:PartiQLUpdate", "dynamodb:PartiQLDelete"}},
		{"an empty batch requires every PartiQL action", "dynamodb", "BatchExecuteStatement", `{"Statements":[]}`,
			[]string{"dynamodb:PartiQLSelect", "dynamodb:PartiQLInsert", "dynamodb:PartiQLUpdate", "dynamodb:PartiQLDelete"}},
		{"a transaction requires each item's action once", "dynamodb", "TransactWriteItems",
			`{"TransactItems":[{"Delete":{}},{"Put":{}},{"Delete":{}},{"ConditionCheck":{}}]}`,
			[]string{"dynamodb:DeleteItem", "dynamodb:PutItem", "dynamodb:ConditionCheckItem"}},
		// The handler decodes members case-insensitively and performs the first present of Put,
		// Update, Delete and ConditionCheck, so that is the action required, whatever else the
		// entry names.
		{"a member spelled in lowercase is the member performed", "dynamodb", "TransactWriteItems",
			`{"TransactItems":[{"ConditionCheck":{"TableName":"t"},"put":{"TableName":"t"}}]}`,
			[]string{"dynamodb:PutItem"}},
		{"a member spelled in uppercase is the member performed", "dynamodb", "TransactWriteItems",
			`{"TransactItems":[{"CONDITIONCHECK":{},"DELETE":{}}]}`,
			[]string{"dynamodb:DeleteItem"}},
		{"an entry naming two members requires the one performed", "dynamodb", "TransactWriteItems",
			`{"TransactItems":[{"Delete":{},"Update":{}}]}`,
			[]string{"dynamodb:UpdateItem"}},
		{"a null member is absent", "dynamodb", "TransactWriteItems",
			`{"TransactItems":[{"Put":null,"ConditionCheck":{}}]}`,
			[]string{"dynamodb:ConditionCheckItem"}},
		{"an entry naming no member requires nothing", "dynamodb", "TransactWriteItems",
			`{"TransactItems":[{"Update":{}},{"Get":{}}]}`,
			[]string{"dynamodb:UpdateItem"}},
		{"entries naming no member at all require all four", "dynamodb", "TransactWriteItems",
			`{"TransactItems":[{"Get":{}}]}`,
			[]string{"dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem", "dynamodb:ConditionCheckItem"}},
		{"a member the handler cannot decode requires all four", "dynamodb", "TransactWriteItems",
			`{"TransactItems":[{"Put":5}]}`,
			[]string{"dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem", "dynamodb:ConditionCheckItem"}},
		{"an empty transaction requires all four", "dynamodb", "TransactWriteItems", ``,
			[]string{"dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem", "dynamodb:ConditionCheckItem"}},
		{"a statement member spelled in lowercase is the statement executed", "dynamodb", "ExecuteStatement",
			`{"statement":"DELETE FROM t WHERE pk = 'a'"}`, []string{"dynamodb:PartiQLDelete"}},
		{"of a repeated statement member the last is executed", "dynamodb", "ExecuteStatement",
			`{"Statement":"SELECT * FROM t","STATEMENT":"DELETE FROM t WHERE pk = 'a'"}`, []string{"dynamodb:PartiQLDelete"}},
		{"a batch's members are read as the handler reads them", "dynamodb", "BatchExecuteStatement",
			`{"statements":[{"statement":"SELECT * FROM t"},{"Statement":"SELECT * FROM t","statement":"INSERT INTO t VALUE {'pk':'y'}"}]}`,
			[]string{"dynamodb:PartiQLSelect", "dynamodb:PartiQLInsert"}},
		{"ReEncrypt", "kms", "ReEncrypt", `{}`, []string{"kms:ReEncryptFrom", "kms:ReEncryptTo"}},
		{"CreateDistributionWithTags", "cloudfront", "CreateDistributionWithTags", ``,
			[]string{"cloudfront:CreateDistribution", "cloudfront:TagResource"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			req := &emulator.AWSRequest{Service: tt.service, Operation: tt.operation, Body: []byte(tt.body)}
			assert.Equal(t, tt.want, emulator.IAMActionsForTest(req, tt.service, tt.operation))
		})
	}

	// An in-process caller with no request is decided against everything the operation can
	// require, as an unreadable body is.
	assert.Equal(t,
		[]string{"dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem", "dynamodb:ConditionCheckItem"},
		emulator.IAMActionsForTest(nil, "dynamodb", "TransactWriteItems"))
	assert.Equal(t, []string{"apigateway:CreateRestApi"}, emulator.IAMActionsForTest(nil, "apigateway", "CreateRestApi"),
		"with no request there is no verb, and the operation name is all there is")
	assert.Equal(t, []string{"s3-control:GetPublicAccessBlock"},
		emulator.IAMActionsForTest(nil, "s3-control", "GetPublicAccessBlock"),
		"a name no plugin serves keeps its own")
}

// authzActionCase is one request decided under one identity policy.
type authzActionCase struct {
	name       string
	service    string // the plugin the request must route to
	statements []emulator.PolicyStatement
	req        func(t *testing.T) *emulator.AWSRequest
	wantDenied string // the action the denial names, or "" for an allow
}

// allowAllAnd returns an Allow * statement followed by stmts.
func allowAllAnd(stmts ...emulator.PolicyStatement) []emulator.PolicyStatement {
	return append([]emulator.PolicyStatement{{Effect: "Allow", Action: emulator.StringOrSlice{"*"},
		Resource: emulator.StringOrSlice{"*"}}}, stmts...)
}

// stmt returns a statement with effect over actions on resources.
func stmt(effect string, resources []string, actions ...string) emulator.PolicyStatement {
	return emulator.PolicyStatement{Effect: effect, Action: emulator.StringOrSlice(actions),
		Resource: emulator.StringOrSlice(resources)}
}

// wireReq parses an HTTP request the way the server does, which sets the request's body after
// parsing it.
func wireReq(method, host, target, body string, headers map[string]string) func(t *testing.T) *emulator.AWSRequest {
	return func(t *testing.T) *emulator.AWSRequest {
		t.Helper()
		r := httptest.NewRequest(method, target, strings.NewReader(body))
		r.Host = host
		for k, v := range headers {
			r.Header.Set(k, v)
		}
		req, _, err := emulator.ParseAWSRequest(r)
		require.NoError(t, err)
		req.Body = []byte(body)
		return req
	}
}

// A policy written in AWS's terms decides the request, whatever substrate calls the plugin:
// the Deny that guards a destructive call applies, and the plugin's own name grants nothing
// (#1793).
func TestCheckAccess_DecidesTheActionAWSAuthorizes(t *testing.T) {
	t.Parallel()
	all := []string{"*"}
	const fsARN = "arn:aws:elasticfilesystem:us-east-1:123456789012:file-system/fs-0123456789abcdef0"
	json11 := func(target string) map[string]string {
		return map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": target}
	}
	json10 := func(target string) map[string]string {
		return map[string]string{"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": target}
	}

	tests := []authzActionCase{
		{
			name:       "Deny kafka:DeleteCluster denies an MSK DeleteCluster under Allow *",
			service:    "msk",
			statements: allowAllAnd(stmt("Deny", all, "kafka:DeleteCluster")),
			req: wireReq(http.MethodDelete, "kafka.us-east-1.amazonaws.com",
				"/v1/clusters/arn%3Aaws%3Akafka%3Aus-east-1%3A123456789012%3Acluster%2Fc1%2Fabc", "", nil),
			wantDenied: "kafka:DeleteCluster",
		},
		{
			name:       "msk:* grants nothing",
			service:    "msk",
			statements: []emulator.PolicyStatement{stmt("Allow", all, "msk:*")},
			req: wireReq(http.MethodDelete, "kafka.us-east-1.amazonaws.com",
				"/v1/clusters/arn%3Aaws%3Akafka%3Aus-east-1%3A123456789012%3Acluster%2Fc1%2Fabc", "", nil),
			wantDenied: "kafka:DeleteCluster",
		},
		{
			name:       "ses:SendEmail allows an SES v2 send",
			service:    "sesv2",
			statements: []emulator.PolicyStatement{stmt("Allow", all, "ses:SendEmail")},
			req: wireReq(http.MethodPost, "email.us-east-1.amazonaws.com", "/v2/email/outbound-emails", "{}",
				map[string]string{"Content-Type": "application/json"}),
		},
		{
			name:       "Deny cloudwatch:PutMetricData denies a metric write",
			service:    "monitoring",
			statements: allowAllAnd(stmt("Deny", all, "cloudwatch:PutMetricData")),
			req: wireReq(http.MethodPost, "monitoring.us-east-1.amazonaws.com", "/",
				"Action=PutMetricData&Version=2010-08-01&Namespace=App",
				map[string]string{"Content-Type": "application/x-www-form-urlencoded"}),
			wantDenied: "cloudwatch:PutMetricData",
		},
		{
			name:       "Deny events:PutEvents denies an EventBridge PutEvents",
			service:    "eventbridge",
			statements: allowAllAnd(stmt("Deny", all, "events:PutEvents")),
			req: wireReq(http.MethodPost, "events.us-east-1.amazonaws.com", "/", `{"Entries":[]}`,
				json11("AWSEvents.PutEvents")),
			wantDenied: "events:PutEvents",
		},
		{
			name:       "a file-system grant scoped to one ARN allows a delete of that file system",
			service:    "efs",
			statements: []emulator.PolicyStatement{stmt("Allow", []string{fsARN}, "elasticfilesystem:DeleteFileSystem")},
			req: wireReq(http.MethodDelete, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/file-systems/fs-0123456789abcdef0", "", nil),
		},
		{
			name:       "and does not reach another file system",
			service:    "efs",
			statements: []emulator.PolicyStatement{stmt("Allow", []string{fsARN}, "elasticfilesystem:DeleteFileSystem")},
			req: wireReq(http.MethodDelete, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/file-systems/fs-0fedcba9876543210", "", nil),
			wantDenied: "elasticfilesystem:DeleteFileSystem",
		},
		{
			// A mount target's ID sits where a file system's does in the path, and is not one:
			// the request is decided against "*", not a file-system ARN built from the
			// mount target's ID, so a statement scoped to that ARN does not match it.
			name:    "a mount-target path is not read as a file system",
			service: "efs",
			statements: []emulator.PolicyStatement{stmt("Allow",
				[]string{"arn:aws:elasticfilesystem:us-east-1:123456789012:file-system/fsmt-0123456789abcdef0"},
				"elasticfilesystem:DeleteMountTarget")},
			req: wireReq(http.MethodDelete, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/mount-targets/fsmt-0123456789abcdef0", "", nil),
			wantDenied: "elasticfilesystem:DeleteMountTarget",
		},
		{
			name:       "a Deny on the file system applies to an unversioned delete path",
			service:    "efs",
			statements: allowAllAnd(stmt("Deny", []string{fsARN}, "elasticfilesystem:DeleteFileSystem")),
			req: wireReq(http.MethodDelete, "elasticfilesystem.us-east-1.amazonaws.com",
				"/file-systems/fs-0123456789abcdef0", "", nil),
			wantDenied: "elasticfilesystem:DeleteFileSystem",
		},
		{
			name:    "a Deny on an access point applies to its delete",
			service: "efs",
			statements: allowAllAnd(stmt("Deny",
				[]string{"arn:aws:elasticfilesystem:us-east-1:123456789012:access-point/fsap-0123456789abcdef0"},
				"elasticfilesystem:DeleteAccessPoint")),
			req: wireReq(http.MethodDelete, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/access-points/fsap-0123456789abcdef0", "", nil),
			wantDenied: "elasticfilesystem:DeleteAccessPoint",
		},
		{
			name:    "an access point's tags are decided against the access point",
			service: "efs",
			statements: []emulator.PolicyStatement{stmt("Allow",
				[]string{"arn:aws:elasticfilesystem:us-east-1:123456789012:access-point/fsap-0123456789abcdef0"},
				"elasticfilesystem:ListTagsForResource")},
			req: wireReq(http.MethodGet, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/resource-tags/fsap-0123456789abcdef0", "", nil),
		},
		{
			name:       "a file system's tags are decided against the file system",
			service:    "efs",
			statements: allowAllAnd(stmt("Deny", []string{fsARN}, "elasticfilesystem:TagResource")),
			req: wireReq(http.MethodPost, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/resource-tags/fs-0123456789abcdef0", `{"Tags":[]}`, nil),
			wantDenied: "elasticfilesystem:TagResource",
		},
		{
			name:       "a describe naming its file system in the query is decided against it",
			service:    "efs",
			statements: []emulator.PolicyStatement{stmt("Allow", []string{fsARN}, "elasticfilesystem:DescribeFileSystems")},
			req: wireReq(http.MethodGet, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/file-systems?FileSystemId=fs-0123456789abcdef0", "", nil),
		},
		{
			name:    "an access-point describe naming its file system in the query is decided against it",
			service: "efs",
			statements: []emulator.PolicyStatement{stmt("Allow", []string{fsARN},
				"elasticfilesystem:DescribeAccessPoints")},
			req: wireReq(http.MethodGet, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/access-points?FileSystemId=fs-0123456789abcdef0", "", nil),
		},
		{
			name:    "an access-point describe naming the access point in the query is decided against it",
			service: "efs",
			statements: []emulator.PolicyStatement{stmt("Allow",
				[]string{"arn:aws:elasticfilesystem:us-east-1:123456789012:access-point/fsap-1"},
				"elasticfilesystem:DescribeAccessPoints")},
			req: wireReq(http.MethodGet, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/access-points?AccessPointId=fsap-1", "", nil),
		},
		{
			name:       "an update of a file system is decided against it",
			service:    "efs",
			statements: allowAllAnd(stmt("Deny", []string{fsARN}, "elasticfilesystem:UpdateFileSystem")),
			req: wireReq(http.MethodPut, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/file-systems/fs-0123456789abcdef0", `{}`, nil),
			wantDenied: "elasticfilesystem:UpdateFileSystem",
		},
		{
			name:       "a mount-target describe naming its file system in the query is decided against it",
			service:    "efs",
			statements: allowAllAnd(stmt("Deny", []string{fsARN}, "elasticfilesystem:DescribeMountTargets")),
			req: wireReq(http.MethodGet, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/mount-targets?FileSystemId=fs-0123456789abcdef0", "", nil),
			wantDenied: "elasticfilesystem:DescribeMountTargets",
		},
		{
			name:    "a mount-target describe naming an access point in the query is decided against it",
			service: "efs",
			statements: allowAllAnd(stmt("Deny",
				[]string{"arn:aws:elasticfilesystem:us-east-1:123456789012:access-point/fsap-1"},
				"elasticfilesystem:DescribeMountTargets")),
			req: wireReq(http.MethodGet, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/mount-targets?AccessPointId=fsap-1", "", nil),
			wantDenied: "elasticfilesystem:DescribeMountTargets",
		},
		{
			// The handler describes the mount target and ignores the FileSystemId beside it, so a
			// grant on that file system does not reach the mount target, whatever file system it
			// belongs to.
			name:       "a FileSystemId beside a MountTargetId is not the resource decided",
			service:    "efs",
			statements: []emulator.PolicyStatement{stmt("Allow", []string{fsARN}, "elasticfilesystem:DescribeMountTargets")},
			req: wireReq(http.MethodGet, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/mount-targets?MountTargetId=fsmt-1&FileSystemId=fs-0123456789abcdef0", "", nil),
			wantDenied: "elasticfilesystem:DescribeMountTargets",
		},
		{
			name:       "an access point is created against the file system its body names",
			service:    "efs",
			statements: allowAllAnd(stmt("Deny", []string{fsARN}, "elasticfilesystem:CreateAccessPoint")),
			req: wireReq(http.MethodPost, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/access-points", `{"ClientToken":"t","FileSystemId":"fs-0123456789abcdef0"}`, nil),
			wantDenied: "elasticfilesystem:CreateAccessPoint",
		},
		{
			name:       "and a grant on that file system allows it",
			service:    "efs",
			statements: []emulator.PolicyStatement{stmt("Allow", []string{fsARN}, "elasticfilesystem:CreateAccessPoint")},
			req: wireReq(http.MethodPost, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/access-points", `{"ClientToken":"t","FileSystemId":"fs-0123456789abcdef0"}`, nil),
		},
		{
			// encoding/json matches member names case-insensitively, in the handler and here alike.
			name:       "the body's file system is read as the handler reads it",
			service:    "efs",
			statements: allowAllAnd(stmt("Deny", []string{fsARN}, "elasticfilesystem:CreateAccessPoint")),
			req: wireReq(http.MethodPost, "elasticfilesystem.us-east-1.amazonaws.com",
				"/access-points", `{"filesystemid":"fs-0123456789abcdef0"}`, nil),
			wantDenied: "elasticfilesystem:CreateAccessPoint",
		},
		{
			name:       "a mount target is created against the file system its body names",
			service:    "efs",
			statements: allowAllAnd(stmt("Deny", []string{fsARN}, "elasticfilesystem:CreateMountTarget")),
			req: wireReq(http.MethodPost, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/mount-targets", `{"FileSystemId":"fs-0123456789abcdef0","SubnetId":"subnet-1"}`, nil),
			wantDenied: "elasticfilesystem:CreateMountTarget",
		},
		{
			name:       "an access point naming its file system by ARN is decided against it",
			service:    "efs",
			statements: allowAllAnd(stmt("Deny", []string{fsARN}, "elasticfilesystem:CreateAccessPoint")),
			req: wireReq(http.MethodPost, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/access-points", `{"FileSystemId":"`+fsARN+`"}`, nil),
			wantDenied: "elasticfilesystem:CreateAccessPoint",
		},
		{
			name:       "a mount target naming its file system by ARN is decided against it",
			service:    "efs",
			statements: allowAllAnd(stmt("Deny", []string{fsARN}, "elasticfilesystem:CreateMountTarget")),
			req: wireReq(http.MethodPost, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/mount-targets", `{"FileSystemId":"`+fsARN+`","SubnetId":"subnet-1"}`, nil),
			wantDenied: "elasticfilesystem:CreateMountTarget",
		},
		{
			// Another account's ARN is the resource the request names, not this account's file
			// system of the same ID, so a grant on the local file system does not reach it.
			name:       "an ARN in another account is not read as this account's file system",
			service:    "efs",
			statements: []emulator.PolicyStatement{stmt("Allow", []string{fsARN}, "elasticfilesystem:CreateAccessPoint")},
			req: wireReq(http.MethodPost, "elasticfilesystem.us-east-1.amazonaws.com", "/2015-02-01/access-points",
				`{"FileSystemId":"arn:aws:elasticfilesystem:us-east-1:210987654321:file-system/fs-0123456789abcdef0"}`, nil),
			wantDenied: "elasticfilesystem:CreateAccessPoint",
		},
		{
			name:    "and a Deny on that ARN applies to it",
			service: "efs",
			statements: allowAllAnd(stmt("Deny",
				[]string{"arn:aws:elasticfilesystem:us-east-1:210987654321:file-system/*"}, "elasticfilesystem:CreateMountTarget")),
			req: wireReq(http.MethodPost, "elasticfilesystem.us-east-1.amazonaws.com", "/2015-02-01/mount-targets",
				`{"FileSystemId":"arn:aws:elasticfilesystem:us-east-1:210987654321:file-system/fs-0123456789abcdef0"}`, nil),
			wantDenied: "elasticfilesystem:CreateMountTarget",
		},
		{
			name:       "an EFS create whose body does not decode is refused",
			service:    "efs",
			statements: allowAllAnd(),
			req: wireReq(http.MethodPost, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/mount-targets", `{"FileSystemId":`, nil),
			wantDenied: "elasticfilesystem:CreateMountTarget",
		},
		{
			name:       "as is an access point create",
			service:    "efs",
			statements: allowAllAnd(),
			req: wireReq(http.MethodPost, "elasticfilesystem.us-east-1.amazonaws.com",
				"/2015-02-01/access-points", `{"FileSystemId":5}`, nil),
			wantDenied: "elasticfilesystem:CreateAccessPoint",
		},
		{
			name:       "a lowercase put beside a ConditionCheck is decided as the put the handler performs",
			service:    "dynamodb",
			statements: allowAllAnd(stmt("Deny", all, "dynamodb:PutItem")),
			req: wireReq(http.MethodPost, "dynamodb.us-east-1.amazonaws.com", "/",
				`{"TransactItems":[{"ConditionCheck":{"TableName":"t","Key":{}},"put":{"TableName":"t","Item":{}}}]}`,
				json10("DynamoDB_20120810.TransactWriteItems")),
			wantDenied: "dynamodb:PutItem",
		},
		{
			name:       "Deny es:ESHttpDelete denies an index delete on a domain",
			service:    "opensearch",
			statements: allowAllAnd(stmt("Deny", all, "es:ESHttpDelete")),
			req:        wireReq(http.MethodDelete, "search-logs-abc123.us-east-1.es.amazonaws.com", "/idx", "", nil),
			wantDenied: "es:ESHttpDelete",
		},
		{
			name:       "aoss:APIAccessAll allows a search on a collection",
			service:    "opensearch",
			statements: []emulator.PolicyStatement{stmt("Allow", all, "aoss:APIAccessAll")},
			req:        wireReq(http.MethodGet, "col1.us-east-1.aoss.amazonaws.com", "/idx/_search", "", nil),
		},
		{
			name:       "execute-api:Invoke allows a call to a deployed stage",
			service:    "execute-api",
			statements: []emulator.PolicyStatement{stmt("Allow", all, "execute-api:Invoke")},
			req:        wireReq(http.MethodGet, "abc123.execute-api.us-east-1.amazonaws.com", "/prod/items", "", nil),
		},
		{
			name:       "Deny dynamodb:DeleteItem denies a transaction that deletes",
			service:    "dynamodb",
			statements: allowAllAnd(stmt("Deny", all, "dynamodb:DeleteItem")),
			req: wireReq(http.MethodPost, "dynamodb.us-east-1.amazonaws.com", "/",
				`{"TransactItems":[{"Put":{"TableName":"t","Item":{}}},{"Delete":{"TableName":"t","Key":{}}}]}`,
				json10("DynamoDB_20120810.TransactWriteItems")),
			wantDenied: "dynamodb:DeleteItem",
		},
		{
			name:    "the per-item actions together allow it",
			service: "dynamodb",
			statements: []emulator.PolicyStatement{stmt("Allow", all,
				"dynamodb:PutItem", "dynamodb:DeleteItem")},
			req: wireReq(http.MethodPost, "dynamodb.us-east-1.amazonaws.com", "/",
				`{"TransactItems":[{"Put":{"TableName":"t","Item":{}}},{"Delete":{"TableName":"t","Key":{}}}]}`,
				json10("DynamoDB_20120810.TransactWriteItems")),
		},
		{
			name:       "Deny dynamodb:PartiQLDelete denies a PartiQL delete",
			service:    "dynamodb",
			statements: allowAllAnd(stmt("Deny", all, "dynamodb:PartiQLDelete")),
			req: wireReq(http.MethodPost, "dynamodb.us-east-1.amazonaws.com", "/",
				`{"Statement":"DELETE FROM \"t\" WHERE pk = 'a'"}`, json10("DynamoDB_20120810.ExecuteStatement")),
			wantDenied: "dynamodb:PartiQLDelete",
		},
		{
			name:       "ReEncrypt needs kms:ReEncryptTo as well as kms:ReEncryptFrom",
			service:    "kms",
			statements: []emulator.PolicyStatement{stmt("Allow", all, "kms:ReEncryptFrom")},
			req: wireReq(http.MethodPost, "kms.us-east-1.amazonaws.com", "/", `{"CiphertextBlob":"AA==",`+
				`"DestinationKeyId":"alias/b"}`, json11("TrentService.ReEncrypt")),
			wantDenied: "kms:ReEncryptTo",
		},
		{
			name:       "sqs:SendMessage allows a batch send",
			service:    "sqs",
			statements: []emulator.PolicyStatement{stmt("Allow", all, "sqs:SendMessage")},
			req: wireReq(http.MethodPost, "sqs.us-east-1.amazonaws.com", "/",
				`{"QueueUrl":"https://sqs.us-east-1.amazonaws.com/123456789012/q","Entries":[]}`,
				map[string]string{"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "AmazonSQS.SendMessageBatch"}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			const policyARN = "arn:aws:iam::123456789012:policy/p"
			state := newAuthTestState(t, "alice", policyARN,
				emulator.PolicyDocument{Version: "2012-10-17", Statement: tt.statements})
			auth := emulator.NewAuthController(state, emulator.NewDefaultLogger(slog.LevelError, false))
			req := tt.req(t)
			require.Equal(t, tt.service, req.Service, "precondition: the request routes to the plugin under test")
			err := auth.CheckAccess(newAuthTestReqCtx("arn:aws:iam::123456789012:user/alice"), req)
			if tt.wantDenied == "" {
				assert.NoError(t, err)
				return
			}
			var awsErr *emulator.AWSError
			require.ErrorAs(t, err, &awsErr)
			assert.Equal(t, http.StatusForbidden, awsErr.HTTPStatus)
			assert.Contains(t, awsErr.Message, "perform: "+tt.wantDenied+" ")
		})
	}
}

// A session whose role cannot be resolved is still narrowed by its own session policies, and
// they are written in AWS's terms too.
func TestCheckAccess_SessionPoliciesUseTheActionAWSAuthorizes(t *testing.T) {
	t.Parallel()
	req := wireReq(http.MethodDelete, "kafka.us-east-1.amazonaws.com",
		"/v1/clusters/arn%3Aaws%3Akafka%3Aus-east-1%3A123456789012%3Acluster%2Fc1%2Fabc", "", nil)(t)
	auth := emulator.NewAuthController(emulator.NewMemoryStateManager(),
		emulator.NewDefaultLogger(slog.LevelError, false))
	ctxFor := func(actions ...string) *emulator.RequestContext {
		reqCtx := newAuthTestReqCtx("arn:aws:sts::123456789012:assumed-role/gone/s")
		reqCtx.Principal.SessionPolicies = []emulator.PolicyDocument{{Version: "2012-10-17",
			Statement: []emulator.PolicyStatement{stmt("Allow", []string{"*"}, actions...)}}}
		return reqCtx
	}

	assert.NoError(t, auth.CheckAccess(ctxFor("kafka:DeleteCluster"), req))

	err := auth.CheckAccess(ctxFor("msk:DeleteCluster"), req)
	var awsErr *emulator.AWSError
	require.ErrorAs(t, err, &awsErr)
	assert.Contains(t, awsErr.Message, "perform: kafka:DeleteCluster (blocked by session policy)")
}

// The action authorization requires for a transaction entry is the one the handler performs,
// however the entry spells its members: an entry carrying a ConditionCheck beside a lowercase
// "put" is performed as a put, and so must require dynamodb:PutItem rather than
// dynamodb:ConditionCheckItem (#1793).
func TestIAMActions_TransactWriteItemsRequiresWhatTheHandlerPerforms(t *testing.T) {
	t.Parallel()
	srv := newDynamoDBTestServer(t)
	resp := dynamodbRequest(t, srv, "CreateTable", map[string]any{
		"TableName":            "t",
		"KeySchema":            []any{map[string]any{"AttributeName": "pk", "KeyType": "HASH"}},
		"AttributeDefinitions": []any{map[string]any{"AttributeName": "pk", "AttributeType": "S"}},
		"BillingMode":          "PAY_PER_REQUEST",
	})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.NoError(t, resp.Body.Close())

	body := map[string]any{"TransactItems": []any{map[string]any{
		"ConditionCheck": map[string]any{"TableName": "t", "Key": map[string]any{"pk": av("a")},
			"ConditionExpression": "attribute_not_exists(pk)"},
		"put": map[string]any{"TableName": "t", "Item": map[string]any{"pk": av("a"), "v": av("x")}},
	}}}
	resp = dynamodbRequest(t, srv, "TransactWriteItems", body)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.NoError(t, resp.Body.Close())

	resp = dynamodbRequest(t, srv, "GetItem", map[string]any{"TableName": "t", "Key": map[string]any{"pk": av("a")}})
	var got struct {
		Item map[string]map[string]string `json:"Item"`
	}
	decodeDynamoJSON(t, resp, &got)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "x", got.Item["v"]["S"], "precondition: the handler performed the put")

	raw, err := json.Marshal(body)
	require.NoError(t, err)
	assert.Equal(t, []string{"dynamodb:PutItem"}, emulator.IAMActionsForTest(
		&emulator.AWSRequest{Service: "dynamodb", Operation: "TransactWriteItems", Body: raw}, "dynamodb", "TransactWriteItems"))
}
