package emulator

import (
	"encoding/json"
	"net/http"
	"strings"
)

// This file names the IAM actions a request is decided as (#1793).
//
// An action is `<prefix>:<name>`. The prefix is the service prefix AWS's Service
// Authorization Reference publishes the actions under, which is not always the name a plugin
// is registered under: msk's actions are kafka:*, efs's elasticfilesystem:*, sesv2's ses:*.
// The name is usually the operation's, except where the reference names it otherwise. Both
// come from [iamServices]. A registered plugin with no entry would be decided under its own
// name, which no AWS policy names, so a test fails for every such plugin, and another
// requires every routed operation to resolve to an action the vendored reference
// (authzref/actions.json and the full snapshots beside it) publishes.

// iamActionForm is how a service forms the names of the actions its requests are decided as.
type iamActionForm int

const (
	// iamActionPerOperation names the action after the operation, unless the service's
	// actions or fromRequest table says otherwise.
	iamActionPerOperation iamActionForm = iota

	// iamActionPerVerb names the action after the request's HTTP method. API Gateway's
	// management API is authorized this way, both versions of it: the reference publishes
	// apigateway:GET, POST, PUT, PATCH and DELETE and no action named for an operation, and
	// its Operations table authorizes API Gateway v2's CreateApi as apigateway:POST, the same
	// prefix as v1's.
	iamActionPerVerb

	// iamActionOpenSearchData names an OpenSearch data-plane request: es:ESHttp<Verb>
	// against a domain, the reference's ESHttpGet, ESHttpPut, ESHttpPost, ESHttpDelete,
	// ESHttpHead and ESHttpPatch, and aoss:APIAccessAll against a Serverless collection
	// ("The aoss:APIAccessAll permission allows data plane access", OpenSearch Service
	// developer guide, "Identity and Access Management for Amazon OpenSearch Serverless").
	iamActionOpenSearchData

	// iamActionInvoke names every request execute-api:Invoke, the action the reference
	// publishes for calling a deployed API. ManageConnections, the WebSocket @connections
	// action, is not one substrate serves.
	iamActionInvoke
)

// iamService is how one plugin's requests are named in IAM policies.
type iamService struct {
	// prefix is the service prefix the Service Authorization Reference publishes the
	// plugin's actions under.
	prefix string

	// form is how the action names are formed.
	form iamActionForm

	// actions maps an operation whose action is not its own name to the names it is
	// decided as, without the prefix. More than one name means AWS requires each of them,
	// and the request is decided against every one, in order.
	actions map[string][]string

	// fromRequest maps an operation whose actions depend on what the request carries to the
	// function that reads them, without the prefix. It is consulted before actions.
	fromRequest map[string]func(req *AWSRequest) []string
}

// iamServices maps every registered plugin to how its requests are named in IAM policies.
//
// A rename is cited where it is not self-evident; the rest are from the reference's
// Operations table, which maps each SDK operation to the actions it authorizes.
var iamServices = map[string]iamService{
	"account":                 {prefix: "account"},
	"acm":                     {prefix: "acm"},
	"apigateway":              {prefix: "apigateway", form: iamActionPerVerb},
	"apigatewayv2":            {prefix: "apigateway", form: iamActionPerVerb},
	"application-autoscaling": {prefix: "application-autoscaling"},
	"appsync": {prefix: "appsync", actions: map[string][]string{
		// The data-plane request a client sends to an API's GraphQL endpoint is
		// authorized as appsync:GraphQL; ExecuteGraphQL is substrate's name for it.
		"ExecuteGraphQL": {"GraphQL"},
	}},
	"athena":          {prefix: "athena"},
	"autoscaling":     {prefix: "autoscaling"},
	"backup":          {prefix: "backup"},
	"batch":           {prefix: "batch"},
	"bedrock-runtime": {prefix: "bedrock"},
	"budgets": {prefix: "budgets", actions: map[string][]string{
		// The Budgets API is authorized as two actions, not one per operation: a change
		// requires budgets:ModifyBudget and a read budgets:ViewBudget.
		"CreateBudget":    {"ModifyBudget"},
		"UpdateBudget":    {"ModifyBudget"},
		"DeleteBudget":    {"ModifyBudget"},
		"DescribeBudget":  {"ViewBudget"},
		"DescribeBudgets": {"ViewBudget"},
	}},
	"ce":             {prefix: "ce"},
	"cloudformation": {prefix: "cloudformation"},
	"cloudfront": {prefix: "cloudfront", actions: map[string][]string{
		// There is no cloudfront:CreateDistributionWithTags action: the operation
		// authorizes as the create and, for the tags it applies, cloudfront:TagResource.
		"CreateDistributionWithTags": {"CreateDistribution", "TagResource"},
	}},
	"cloudtrail":       {prefix: "cloudtrail"},
	"codebuild":        {prefix: "codebuild"},
	"codedeploy":       {prefix: "codedeploy"},
	"codepipeline":     {prefix: "codepipeline"},
	"cognito-identity": {prefix: "cognito-identity"},
	"cognito-idp":      {prefix: "cognito-idp"},
	"config":           {prefix: "config"},
	"dynamodb": {prefix: "dynamodb",
		actions: map[string][]string{
			// "Permissions for Put, Update, Delete, and Get actions are governed by the
			// permissions used for the underlying PutItem, UpdateItem, DeleteItem, and
			// GetItem operations" (DynamoDB developer guide, "Using IAM with DynamoDB
			// transactions").
			"TransactGetItems": {"GetItem"},
		},
		fromRequest: map[string]func(req *AWSRequest) []string{
			"ExecuteStatement":      dynamoDBExecuteStatementActions,
			"BatchExecuteStatement": dynamoDBBatchExecuteStatementActions,
			"TransactWriteItems":    dynamoDBTransactWriteActions,
		},
	},
	"ec2":                  {prefix: "ec2"},
	"ecr":                  {prefix: "ecr"},
	"ecs":                  {prefix: "ecs"},
	"efs":                  {prefix: "elasticfilesystem"},
	"eks":                  {prefix: "eks"},
	"elasticache":          {prefix: "elasticache"},
	"elasticloadbalancing": {prefix: "elasticloadbalancing"},
	"emrserverless":        {prefix: "emr-serverless"},
	"eventbridge":          {prefix: "events"},
	"execute-api":          {prefix: "execute-api", form: iamActionInvoke},
	"firehose":             {prefix: "firehose"},
	"fis":                  {prefix: "fis"},
	"fsx":                  {prefix: "fsx"},
	"glue":                 {prefix: "glue"},
	"health":               {prefix: "health"},
	"iam":                  {prefix: "iam"},
	"kinesis":              {prefix: "kinesis"},
	"kms": {prefix: "kms", actions: map[string][]string{
		// "Required permissions: kms:ReEncryptFrom permission on the source KMS key ...
		// kms:ReEncryptTo permission on the destination KMS key" (API_ReEncrypt).
		"ReEncrypt": {"ReEncryptFrom", "ReEncryptTo"},
	}},
	"lambda": {prefix: "lambda", actions: map[string][]string{
		"Invoke":               {"InvokeFunction"},
		"GetLayerVersionByArn": {"GetLayerVersion"},
	}},
	"logs":             {prefix: "logs"},
	"monitoring":       {prefix: "cloudwatch"},
	"msk":              {prefix: "kafka"},
	"omics":            {prefix: "omics"},
	"opensearch":       {prefix: "es", form: iamActionOpenSearchData},
	"organizations":    {prefix: "organizations"},
	"pricing":          {prefix: "pricing"},
	"quicksight":       {prefix: "quicksight"},
	"ram":              {prefix: "ram"},
	"rds":              {prefix: "rds"},
	"redshift":         {prefix: "redshift"},
	"redshift-data":    {prefix: "redshift-data"},
	"route53":          {prefix: "route53"},
	"s3":               {prefix: "s3", actions: s3OperationActions, fromRequest: s3VersionedOperations},
	"s3control":        {prefix: "s3", actions: s3controlOperationActions},
	"sagemaker":        {prefix: "sagemaker"},
	"scheduler":        {prefix: "scheduler"},
	"secretsmanager":   {prefix: "secretsmanager"},
	"servicediscovery": {prefix: "servicediscovery"},
	"servicequotas": {prefix: "servicequotas", actions: map[string][]string{
		// The name the handler also answers to for ListRequestedServiceQuotaChangeHistory,
		// which is the operation and the action.
		"ListRequestedServiceQuotaChangesByService": {"ListRequestedServiceQuotaChangeHistory"},
	}},
	"ses":   {prefix: "ses"},
	"sesv2": {prefix: "ses"},
	"sns": {prefix: "sns", actions: map[string][]string{
		"PublishBatch": {"Publish"},
	}},
	"sqs": {prefix: "sqs", actions: map[string][]string{
		// Each batch operation is authorized as the action it batches.
		"SendMessageBatch":             {"SendMessage"},
		"DeleteMessageBatch":           {"DeleteMessage"},
		"ChangeMessageVisibilityBatch": {"ChangeMessageVisibility"},
	}},
	"ssm":     {prefix: "ssm"},
	"sso":     {prefix: "sso"},
	"states":  {prefix: "states"},
	"sts":     {prefix: "sts"},
	"tagging": {prefix: "tag"},
	"timestream": {prefix: "timestream", actions: map[string][]string{
		// A query is authorized as timestream:Select; there is no timestream:Query action.
		"Query": {"Select"},
	}},
	"transfer": {prefix: "transfer"},
	"wafv2":    {prefix: "wafv2"},
}

// s3OperationActions are the S3 operations whose action is not their own name.
//
// The IAM action is usually the operation name, but "usually" is not "always", and a wrong
// action string denies a caller whose policy is correct. Every entry is from the operation's
// own API reference or the Service Authorization Reference:
//
//   - The list operations authorize against the bucket, not the listing:
//     ListObjects/ListObjectsV2 and HeadBucket require s3:ListBucket ("You must have
//     permission to perform the s3:ListBucket action"), ListBuckets requires
//     s3:ListAllMyBuckets, and the versioned and multipart listings have their own
//     bucket-scoped actions.
//   - DeleteObjects is the batch form of DeleteObject. Its entries are decided one at a
//     time against their own objects ([AuthController.decideS3DeleteEntries]); this entry
//     is the request-level decision on the bucket for a body that names no object or does
//     not parse, which deletes nothing.
//   - A bucket subresource's Delete is authorized as its Put, and several subresources'
//     actions are spelled differently from their operations (s3:PutBucketCORS,
//     s3:PutEncryptionConfiguration, s3:PutLifecycleConfiguration).
var s3OperationActions = map[string][]string{
	"ListObjects":          {"ListBucket"},
	"ListObjectsV2":        {"ListBucket"},
	"HeadBucket":           {"ListBucket"},
	"ListBuckets":          {"ListAllMyBuckets"},
	"ListObjectVersions":   {"ListBucketVersions"},
	"ListMultipartUploads": {"ListBucketMultipartUploads"},
	"DeleteObjects":        {"DeleteObject"},
	// "To use this operation, you must have the s3:PutBucketOwnershipControls permission"
	// (API_DeleteBucketOwnershipControls); there is no s3:DeleteBucketOwnershipControls
	// action (#1445).
	"DeleteBucketOwnershipControls": {"PutBucketOwnershipControls"},
	// Each from its operation's page: "you must have permission to perform the
	// s3:PutAccelerateConfiguration action" (and s3:GetAccelerateConfiguration for the Get),
	// "This action requires permissions for the s3:GetReplicationConfiguration action", and
	// PutBucketReplication and DeleteBucketReplication both require
	// s3:PutReplicationConfiguration. GetObjectLockConfiguration and
	// PutObjectLockConfiguration authorize as s3:GetBucketObjectLockConfiguration and
	// s3:PutBucketObjectLockConfiguration (Service Authorization Reference, Amazon S3).
	"GetBucketAccelerateConfiguration": {"GetAccelerateConfiguration"},
	"PutBucketAccelerateConfiguration": {"PutAccelerateConfiguration"},
	"GetBucketReplication":             {"GetReplicationConfiguration"},
	"PutBucketReplication":             {"PutReplicationConfiguration"},
	"DeleteBucketReplication":          {"PutReplicationConfiguration"},
	"GetObjectLockConfiguration":       {"GetBucketObjectLockConfiguration"},
	"PutObjectLockConfiguration":       {"PutBucketObjectLockConfiguration"},
	// CORS, default encryption, lifecycle, notifications, tagging and Block Public Access, from
	// the reference's Operations table: each Get and Put is the subresource's action, spelled
	// as the reference spells it, and each Delete is the Put.
	"GetBucketCors":                      {"GetBucketCORS"},
	"PutBucketCors":                      {"PutBucketCORS"},
	"DeleteBucketCors":                   {"PutBucketCORS"},
	"GetBucketEncryption":                {"GetEncryptionConfiguration"},
	"PutBucketEncryption":                {"PutEncryptionConfiguration"},
	"DeleteBucketEncryption":             {"PutEncryptionConfiguration"},
	"GetBucketLifecycleConfiguration":    {"GetLifecycleConfiguration"},
	"PutBucketLifecycleConfiguration":    {"PutLifecycleConfiguration"},
	"DeleteBucketLifecycle":              {"PutLifecycleConfiguration"},
	"GetBucketNotificationConfiguration": {"GetBucketNotification"},
	"PutBucketNotificationConfiguration": {"PutBucketNotification"},
	"DeleteBucketTagging":                {"PutBucketTagging"},
	"GetPublicAccessBlock":               {"GetBucketPublicAccessBlock"},
	"PutPublicAccessBlock":               {"PutBucketPublicAccessBlock"},
	"DeletePublicAccessBlock":            {"PutBucketPublicAccessBlock"},
	// Querying an object's content is reading it: the Service Authorization Reference
	// authorizes SelectObjectContent as s3:GetObject. HeadObject is the same read, and
	// version-dependent, so it is in [s3VersionedOperations].
	"SelectObjectContent": {"GetObject"},

	// The multipart operations, from the S3 User Guide's "Multipart upload API and
	// permissions" table (mpuoverview.html#mpuAndPermissions): "You must be allowed to
	// perform the s3:PutObject action on an object" to create a multipart upload, upload a
	// part, upload a part by copy, and complete the upload, and "the
	// s3:ListMultipartUploadParts action to list parts". None of s3:CreateMultipartUpload,
	// s3:UploadPart, s3:UploadPartCopy, s3:CompleteMultipartUpload or s3:ListParts is an IAM
	// action (#1489). AbortMultipartUpload's action is its own name ("the
	// s3:AbortMultipartUpload action"), and ListMultipartUploads is mapped above.
	// UploadPartCopy also needs s3:GetObject on its source, which
	// [AuthController.checkS3CopySource] evaluates.
	"CreateMultipartUpload":   {"PutObject"},
	"UploadPart":              {"PutObject"},
	"UploadPartCopy":          {"PutObject"},
	"CompleteMultipartUpload": {"PutObject"},
	"ListParts":               {"ListMultipartUploadParts"},
	// CopyObject is the same case outside multipart: "If the destination bucket is a general
	// purpose bucket, you must have s3:PutObject permission to write the object copy to the
	// destination bucket" (API_CopyObject). There is no s3:CopyObject action.
	"CopyObject": {"PutObject"},
}

// s3VersionedOperations are the S3 object operations whose actions depend on whether the
// request names a version with versionId (#1788). Each pair is from the S3 User Guide's
// "Required permissions for Amazon S3 API operations": s3:DeleteObjectVersion is "Required if
// you want to remove a specific version of an object by specifying versionId in the request",
// and the same sentence is written for GetObject, GetObjectAcl, PutObjectAcl and the three
// tagging operations. HeadObject is from API_HeadObject: "To use HEAD, you must have the
// s3:GetObject permission", and "You need the relevant read object (or version) permission for
// this operation." The Service Authorization Reference publishes s3:GetObjectVersionTorrent
// beside s3:GetObjectTorrent.
//
// GetObjectAttributes needs two actions on the object either way: "If you pass a version ID in
// your request, you need both the s3:GetObjectVersion and s3:GetObjectVersionAttributes
// permissions. If you do not pass a version ID in your request, you need the s3:GetObject and
// s3:GetObjectAttributes permissions" (API_GetObjectAttributes). Both are decided, so a Deny of
// either refuses the request.
//
// Retention and legal hold have no version action, so a version-scoped request for either
// authorizes as its plain action, which is why neither appears here.
var s3VersionedOperations = map[string]func(req *AWSRequest) []string{
	"GetObject":           s3ByVersion([]string{"GetObject"}, []string{"GetObjectVersion"}),
	"HeadObject":          s3ByVersion([]string{"GetObject"}, []string{"GetObjectVersion"}),
	"GetObjectTorrent":    s3ByVersion([]string{"GetObjectTorrent"}, []string{"GetObjectVersionTorrent"}),
	"DeleteObject":        s3ByVersion([]string{"DeleteObject"}, []string{"DeleteObjectVersion"}),
	"GetObjectAcl":        s3ByVersion([]string{"GetObjectAcl"}, []string{"GetObjectVersionAcl"}),
	"PutObjectAcl":        s3ByVersion([]string{"PutObjectAcl"}, []string{"PutObjectVersionAcl"}),
	"GetObjectTagging":    s3ByVersion([]string{"GetObjectTagging"}, []string{"GetObjectVersionTagging"}),
	"PutObjectTagging":    s3ByVersion([]string{"PutObjectTagging"}, []string{"PutObjectVersionTagging"}),
	"DeleteObjectTagging": s3ByVersion([]string{"DeleteObjectTagging"}, []string{"DeleteObjectVersionTagging"}),
	"GetObjectAttributes": s3ByVersion([]string{"GetObjectAttributes", "GetObject"},
		[]string{"GetObjectVersionAttributes", "GetObjectVersion"}),
}

// s3ByVersion returns the reader for an S3 operation decided as plain when the request names
// no version and as versioned when its versionId does. The request carries no versionId when
// it has nothing to read, so an in-process caller with only an operation name is decided as
// plain.
func s3ByVersion(plain, versioned []string) func(req *AWSRequest) []string {
	return func(req *AWSRequest) []string {
		if req.Params["versionId"] != "" {
			return versioned
		}
		return plain
	}
}

// iamActions returns the IAM actions a request must be allowed, in the order they are
// decided. It is never empty, and a denial names the first action refused.
//
// req carries what a verb- or content-named action is read from. A nil req — an in-process
// caller with only a service and an operation — resolves from the operation name alone.
func iamActions(req *AWSRequest, service, operation string) []string {
	svc, ok := iamServices[service]
	if !ok {
		// No registered plugin is absent (TestIAMActions_EveryRegisteredPluginHasAnEntry),
		// so this is a name no plugin serves, and the request is refused when it is routed.
		return []string{service + ":" + operation}
	}
	switch svc.form {
	case iamActionPerVerb:
		if verb := iamRequestVerb(req, operation); verb != "" {
			return []string{svc.prefix + ":" + verb}
		}
	case iamActionOpenSearchData:
		return []string{openSearchDataAction(req, svc.prefix, operation)}
	case iamActionInvoke:
		return []string{svc.prefix + ":Invoke"}
	case iamActionPerOperation:
	}
	if read, ok := svc.fromRequest[operation]; ok {
		if req == nil {
			// Nothing to read, which each reader answers with every action the operation
			// can require, as it does for a body it cannot read.
			req = &AWSRequest{}
		}
		if names := read(req); len(names) > 0 {
			return iamPrefixed(svc.prefix, names)
		}
	}
	if names, ok := svc.actions[operation]; ok {
		return iamPrefixed(svc.prefix, names)
	}
	return []string{svc.prefix + ":" + operation}
}

// iamPrefixed returns names, each qualified by prefix.
func iamPrefixed(prefix string, names []string) []string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = prefix + ":" + n
	}
	return out
}

// iamRequestVerb returns the HTTP method a verb-named action is formed from: the request's
// own, or the operation when it is still a verb because nothing resolved it. It returns ""
// when neither is one.
func iamRequestVerb(req *AWSRequest, operation string) string {
	if req != nil {
		if verb := requestMethod(req); verb != "" {
			return verb
		}
	}
	if httpMethodOperations[operation] {
		return operation
	}
	return ""
}

// openSearchHTTPActions maps an HTTP method to the es: action a domain's data plane
// authorizes it as.
var openSearchHTTPActions = map[string]string{
	http.MethodGet:    "ESHttpGet",
	http.MethodHead:   "ESHttpHead",
	http.MethodPut:    "ESHttpPut",
	http.MethodPost:   "ESHttpPost",
	http.MethodDelete: "ESHttpDelete",
	http.MethodPatch:  "ESHttpPatch",
}

// openSearchServerlessPrefix and openSearchServerlessAction are the prefix and the single
// action an OpenSearch Serverless collection's data plane is authorized as.
const (
	openSearchServerlessPrefix = "aoss"
	openSearchServerlessAction = openSearchServerlessPrefix + ":APIAccessAll"
)

// openSearchDataAction names an OpenSearch data-plane request: aoss:APIAccessAll when it is
// addressed to a Serverless collection, and otherwise the domain's per-verb action under
// domainPrefix. A method the reference names no action for keeps the verb, which no policy
// but a wildcard matches.
func openSearchDataAction(req *AWSRequest, domainPrefix, operation string) string {
	if req != nil && openSearchServerlessRequest(req) {
		return openSearchServerlessAction
	}
	verb := iamRequestVerb(req, operation)
	if name, ok := openSearchHTTPActions[verb]; ok {
		return domainPrefix + ":" + name
	}
	if verb == "" {
		verb = operation
	}
	return domainPrefix + ":" + verb
}

// openSearchServerlessRequest reports whether req is addressed to an OpenSearch Serverless
// collection, `{id}.{region}.aoss.amazonaws.com`. It reads the Host header with
// [openSearchDomainFromHost], the function the handler picks the request's store with, so
// the action decided is the one for the store the request reaches; the signing name does not
// choose it, because a caller could sign for either service at either endpoint.
func openSearchServerlessRequest(req *AWSRequest) bool {
	return strings.HasPrefix(openSearchDomainFromHost(req.Headers["Host"]), openSearchServerlessPrefix+".")
}

// dynamoDBPartiQLActions are the four actions a PartiQL statement can require, in the order
// a request whose statements cannot all be read is decided against them.
//
// "To read items using PartiQL for DynamoDB, you must have dynamodb:PartiQLSelect permission
// on the table or index", and PartiQLInsert, PartiQLUpdate and PartiQLDelete likewise for an
// insert, an update and a delete (DynamoDB developer guide, "IAM security policies with
// PartiQL for DynamoDB").
var dynamoDBPartiQLActions = []string{"PartiQLSelect", "PartiQLInsert", "PartiQLUpdate", "PartiQLDelete"}

// dynamoDBPartiQLVerbActions maps a statement's verb, as [tokenizePartiQL] reads it, to its
// action.
var dynamoDBPartiQLVerbActions = map[string]string{
	"SELECT": "PartiQLSelect",
	"INSERT": "PartiQLInsert",
	"UPDATE": "PartiQLUpdate",
	"DELETE": "PartiQLDelete",
}

// dynamoDBStatementAction returns the action a PartiQL statement requires, and false for a
// statement whose verb cannot be read. It reads the verb with the tokenizer the handler
// executes the statement with, so the action decided is the one the handler performs.
func dynamoDBStatementAction(stmt string) (string, bool) {
	verb, _, _, _ := tokenizePartiQL(stmt)
	action, ok := dynamoDBPartiQLVerbActions[verb]
	return action, ok
}

// dynamoDBExecuteStatementActions returns the action ExecuteStatement's statement requires.
// The body is decoded into the handler's own request type, so the statement read is the one
// executed. A body or a statement that cannot be read requires every PartiQL action, so a
// request substrate cannot classify is decided against each of them rather than against none.
func dynamoDBExecuteStatementActions(req *AWSRequest) []string {
	var in dynamoDBExecuteStatementInput
	if err := json.Unmarshal(req.Body, &in); err != nil {
		return dynamoDBPartiQLActions
	}
	if action, ok := dynamoDBStatementAction(in.Statement); ok {
		return []string{action}
	}
	return dynamoDBPartiQLActions
}

// dynamoDBBatchExecuteStatementActions returns the actions BatchExecuteStatement's
// statements require, each once, in the order the statements first need them, read from the
// handler's own request type. One statement that cannot be read requires every PartiQL
// action, as in [dynamoDBExecuteStatementActions].
func dynamoDBBatchExecuteStatementActions(req *AWSRequest) []string {
	var in dynamoDBBatchExecuteStatementInput
	if err := json.Unmarshal(req.Body, &in); err != nil || len(in.Statements) == 0 {
		return dynamoDBPartiQLActions
	}
	var out []string
	for _, s := range in.Statements {
		action, ok := dynamoDBStatementAction(s.Statement)
		if !ok {
			return dynamoDBPartiQLActions
		}
		out = appendUnique(out, action)
	}
	return out
}

// dynamoDBTransactWriteItemActions maps each TransactWriteItems member, as
// [dynamoDBTransactWriteItem.kind] names it, to the action it requires. "For the
// ConditionCheck action, you can use the dynamodb:ConditionCheckItem permission in IAM
// policies", and Put, Update and Delete are governed by PutItem, UpdateItem and DeleteItem
// (DynamoDB developer guide, "Using IAM with DynamoDB transactions").
var dynamoDBTransactWriteItemActions = map[string]string{
	"Put":            "PutItem",
	"Update":         "UpdateItem",
	"Delete":         "DeleteItem",
	"ConditionCheck": "ConditionCheckItem",
}

// dynamoDBTransactWriteAllActions is every action a TransactWriteItems request can require,
// in the order a request whose items cannot be read is decided against them.
var dynamoDBTransactWriteAllActions = []string{"PutItem", "UpdateItem", "DeleteItem", "ConditionCheckItem"}

// dynamoDBTransactWriteActions returns the actions TransactWriteItems' items require, each
// once, in the order the items first need them.
//
// The body is decoded into the handler's own request type and each item's member is the one
// [dynamoDBTransactWriteItem.kind] says the handler performs, so a member spelled in another
// case, or a second member beside the first, is read here exactly as the handler reads it. An
// entry naming no member is one the handler skips, and requires nothing. A body that cannot be
// decoded, or one whose entries name no member at all, requires all four.
func dynamoDBTransactWriteActions(req *AWSRequest) []string {
	var in dynamoDBTransactWriteItemsInput
	if err := json.Unmarshal(req.Body, &in); err != nil {
		return dynamoDBTransactWriteAllActions
	}
	var out []string
	for _, item := range in.TransactItems {
		if action, ok := dynamoDBTransactWriteItemActions[item.kind()]; ok {
			out = appendUnique(out, action)
		}
	}
	if len(out) == 0 {
		return dynamoDBTransactWriteAllActions
	}
	return out
}
