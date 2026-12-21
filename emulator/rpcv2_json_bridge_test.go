package emulator_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	emulator "github.com/scttfrdmn/substrate/emulator"
)

// The Smithy service names aws-sdk-go-v2 puts in an RPC v2 CBOR path for the six JSON plugins the
// bridge serves (#1733), read off each module's schemas package (rpcv2.NewCBOR(schemas.<Name>)).
var rpcv2ServiceNames = map[string]string{
	"codebuild":        "CodeBuild_20161006",
	"codedeploy":       "CodeDeploy_20141006",
	"codepipeline":     "CodePipeline_20150709",
	"health":           "AWSHealth_20160804",
	"servicediscovery": "Route53AutoNaming_v20170314",
	"tagging":          "ResourceGroupsTaggingAPI_20170126",
}

// kv builds one member of an ordered CBOR map.
func kv(key string, value any) emulator.CBORPairForTest {
	return emulator.CBORPairForTest{Key: key, Value: value}
}

// cmap builds an ordered CBOR map.
func cmap(pairs ...emulator.CBORPairForTest) any { return emulator.CBORMapForTest(pairs...) }

// rpcv2Call posts body the way an aws-sdk-go-v2 RPC v2 CBOR client does — POST
// /service/{Name}/operation/{Op}, Smithy-Protocol: rpc-v2-cbor, no X-Amz-Target — to the
// emulator's own host, so the path is the only routing signal. A nil body sends none, as the SDK
// does for an input with nothing set.
func rpcv2Call(t *testing.T, ts *emulator.TestServer, plugin, op string, body any) (*http.Response, []byte) {
	t.Helper()
	var raw []byte
	if body != nil {
		var err error
		raw, err = emulator.CBOREncodeForTest(body)
		require.NoError(t, err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		ts.URL+"/service/"+rpcv2ServiceNames[plugin]+"/operation/"+op, bytes.NewReader(raw))
	require.NoError(t, err)
	req.Header.Set("Smithy-Protocol", "rpc-v2-cbor")
	req.Header.Set("Accept", "application/cbor")
	if body != nil {
		req.Header.Set("Content-Type", "application/cbor")
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck
	got, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp, got
}

// rpcv2OK asserts a 200 CBOR answer and returns its decoded document.
func rpcv2OK(t *testing.T, ts *emulator.TestServer, plugin, op string, body any) map[string]any {
	t.Helper()
	resp, raw := rpcv2Call(t, ts, plugin, op, body)
	require.Equal(t, http.StatusOK, resp.StatusCode, "%s %s: %x", plugin, op, raw)
	assert.Equal(t, "application/cbor", resp.Header.Get("Content-Type"), "%s %s", plugin, op)
	assert.Equal(t, "rpc-v2-cbor", resp.Header.Get("Smithy-Protocol"), "%s %s", plugin, op)
	decoded, err := emulator.CBORDecodeForTest(raw)
	require.NoError(t, err, "%s %s answered bytes that are not CBOR: %x", plugin, op, raw)
	doc, ok := decoded.(map[string]any)
	require.True(t, ok, "%s %s answered a CBOR %T, not a map", plugin, op, decoded)
	return doc
}

// TestRPCV2Bridge_ServesExactlyTheSixJSONPlugins pins the bridged set, which the generator derives
// from cmd/gen-wire-model/plugins.go, and that every bridged plugin's errors follow the request's
// protocol: a success answered in CBOR beside a refusal answered in JSON would leave the client
// unable to read the refusal.
func TestRPCV2Bridge_ServesExactlyTheSixJSONPlugins(t *testing.T) {
	t.Parallel()
	assert.Equal(t, []string{"codebuild", "codedeploy", "codepipeline", "health", "servicediscovery", "tagging"},
		emulator.RPCV2BridgedServicesForTest())
	multi := emulator.MultiProtocolServicesForTest()
	for _, name := range emulator.RPCV2BridgedServicesForTest() {
		assert.Contains(t, multi, name, "%s is bridged, so its errors must follow the request", name)
	}
}

// TestRPCV2Bridge_ErrorsFollowTheRequest sends each bridged plugin an operation it does not route,
// over CBOR, and expects the refusal in CBOR.
func TestRPCV2Bridge_ErrorsFollowTheRequest(t *testing.T) {
	t.Parallel()
	ts := emulator.StartTestServer(t)
	for _, plugin := range emulator.RPCV2BridgedServicesForTest() {
		resp, raw := rpcv2Call(t, ts, plugin, "NoSuchOperation", cmap())
		assert.GreaterOrEqual(t, resp.StatusCode, 400, plugin)
		assert.Equal(t, "application/cbor", resp.Header.Get("Content-Type"), plugin)
		decoded, err := emulator.CBORDecodeForTest(raw)
		require.NoError(t, err, "%s: %s", plugin, raw)
		doc, ok := decoded.(map[string]any)
		require.True(t, ok, plugin)
		assert.NotEmpty(t, doc["__type"], plugin)
	}
}

// TestRPCV2Bridge_RoutesTheVersionedServiceNames pins the path half of the fix: each Smithy service
// name aws-sdk-go-v2 sends reduces to its plugin, the way the same name does as an X-Amz-Target
// namespace. Cloud Map's "Route53AutoNaming_v20170314" answered 501 ServiceNotAvailable, because the
// path segment was looked up whole.
func TestRPCV2Bridge_RoutesTheVersionedServiceNames(t *testing.T) {
	t.Parallel()
	names := map[string]string{"GraniteServiceVersion20100801": "monitoring"}
	for plugin, name := range rpcv2ServiceNames {
		names[name] = plugin
	}
	for name, want := range names {
		r := httptest.NewRequest(http.MethodPost, "/service/"+name+"/operation/DescribeThing", strings.NewReader("\xa0"))
		r.Header.Set("Smithy-Protocol", "rpc-v2-cbor")
		r.Header.Set("Content-Type", "application/cbor")
		req, _, err := emulator.ParseAWSRequest(r)
		require.NoError(t, err)
		assert.Equal(t, want, req.Service, name)
		assert.Equal(t, "DescribeThing", req.Operation, name)
		assert.Equal(t, emulator.WireRPCV2CBOR, req.Protocol, name)
	}
	// An empty service segment names nothing, rather than a service called "".
	r := httptest.NewRequest(http.MethodPost, "/service//operation/X", strings.NewReader("\xa0"))
	r.Header.Set("Smithy-Protocol", "rpc-v2-cbor")
	req, _, err := emulator.ParseAWSRequest(r)
	require.NoError(t, err)
	assert.Equal(t, "unknown", req.Service)

	// Every JSON plugin's target prefix routes as a CBOR path name too, since the two are one name.
	for plugin, route := range emulator.PluginRoutingCatalog() {
		if route.TargetPrefix == "" || strings.Contains(route.TargetPrefix, ".") {
			continue
		}
		r := httptest.NewRequest(http.MethodPost, "/service/"+route.TargetPrefix+"/operation/X", strings.NewReader("\xa0"))
		r.Header.Set("Smithy-Protocol", "rpc-v2-cbor")
		req, _, err := emulator.ParseAWSRequest(r)
		require.NoError(t, err)
		want := plugin
		if route.RoutesTo != "" {
			want = route.RoutesTo
		}
		assert.Equal(t, want, req.Service, "/service/%s/operation/X", route.TargetPrefix)
	}
}

// TestRPCV2Bridge_ResponseGoldens converts a representative JSON response per bridged service, each
// with a timestamp, and pins the CBOR bytes against a document written out by hand in the model's
// member order. The plugin's JSON lists members in a different order and adds one the model lacks,
// to show the order is the model's and that an unmodeled member is still written, last.
func TestRPCV2Bridge_ResponseGoldens(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 11, 24, 12, 0, 0, 123_000_000, time.UTC)
	tests := []struct {
		service, op, json string
		want              any
	}{
		{
			service: "servicediscovery", op: "GetOperation",
			json: `{"Operation":{"Targets":{"SERVICE":"srv-1","NAMESPACE":"ns-1"},"Status":"SUCCESS","Id":"op-1",` +
				`"UpdateDate":1795521600.123,"CreateDate":1795521600.123,"Type":"CREATE_NAMESPACE","Extra":7}}`,
			want: cmap(kv("Operation", cmap(
				kv("Id", "op-1"), kv("Type", "CREATE_NAMESPACE"), kv("Status", "SUCCESS"),
				kv("CreateDate", at), kv("UpdateDate", at),
				kv("Targets", cmap(kv("NAMESPACE", "ns-1"), kv("SERVICE", "srv-1"))),
				kv("Extra", int64(7)),
			))),
		},
		{
			service: "codepipeline", op: "GetPipeline",
			json: `{"metadata":{"updated":1795521600.123,"created":1795521600.123,"pipelineArn":"arn:p"},` +
				`"pipeline":{"version":3,"stages":[{"name":"Source","actions":[]}],"roleArn":"arn:r","name":"p"}}`,
			want: cmap(
				kv("pipeline", cmap(kv("name", "p"), kv("roleArn", "arn:r"),
					kv("stages", []any{cmap(kv("name", "Source"), kv("actions", []any{}))}),
					kv("version", int64(3)))),
				kv("metadata", cmap(kv("pipelineArn", "arn:p"), kv("created", at), kv("updated", at))),
			),
		},
		{
			service: "codebuild", op: "BatchGetProjects",
			json: `{"projectsNotFound":["gone"],"projects":[{"lastModified":1795521600.123,"created":1795521600.123,` +
				`"timeoutInMinutes":60,"arn":"arn:b","name":"b"}]}`,
			want: cmap(
				kv("projects", []any{cmap(kv("name", "b"), kv("arn", "arn:b"), kv("timeoutInMinutes", int64(60)),
					kv("created", at), kv("lastModified", at))}),
				kv("projectsNotFound", []any{"gone"}),
			),
		},
		{
			service: "codedeploy", op: "GetApplication",
			json: `{"application":{"linkedToGitHub":false,"createTime":1795521600.123,"applicationName":"a",` +
				`"applicationId":"id-1","computePlatform":"Server"}}`,
			want: cmap(kv("application", cmap(kv("applicationId", "id-1"), kv("applicationName", "a"),
				kv("createTime", at), kv("linkedToGitHub", false), kv("computePlatform", "Server")))),
		},
		{
			service: "tagging", op: "GetResources",
			json: `{"ResourceTagMappingList":[{"Tags":[{"Value":"v","Key":"k"}],"ResourceARN":"arn:x"}],"PaginationToken":""}`,
			want: cmap(kv("PaginationToken", ""),
				kv("ResourceTagMappingList", []any{cmap(kv("ResourceARN", "arn:x"),
					kv("Tags", []any{cmap(kv("Key", "k"), kv("Value", "v"))}))})),
		},
		{
			service: "health", op: "DescribeEvents",
			json: `{"nextToken":"n","events":[{"lastUpdatedTime":1795521600.123,"startTime":1795521600.123,` +
				`"statusCode":"open","region":"us-east-1","service":"EC2","arn":"arn:h"}]}`,
			want: cmap(
				kv("events", []any{cmap(kv("arn", "arn:h"), kv("service", "EC2"), kv("region", "us-east-1"),
					kv("startTime", at), kv("lastUpdatedTime", at), kv("statusCode", "open"))}),
				kv("nextToken", "n"),
			),
		},
	}
	for _, tc := range tests {
		t.Run(tc.service+"/"+tc.op, func(t *testing.T) {
			t.Parallel()
			resp, err := emulator.RPCV2CBORResponseForTest(tc.service, tc.op, []byte(tc.json))
			require.NoError(t, err)
			want, err := emulator.CBOREncodeForTest(tc.want)
			require.NoError(t, err)
			assert.Equal(t, hex.EncodeToString(want), hex.EncodeToString(resp.Body))
			assert.Equal(t, http.StatusOK, resp.StatusCode)
			assert.Equal(t, map[string]string{
				"Content-Type": "application/cbor", "Smithy-Protocol": "rpc-v2-cbor", "X-Test": "kept",
			}, resp.Headers, "the Content-Type is CBOR's, and every other header the plugin set is kept")
		})
	}

	// The first golden, as bytes: tag 1 (c1) over a double (fb) for each timestamp, and the map's
	// keys in sorted order.
	resp, err := emulator.RPCV2CBORResponseForTest("servicediscovery", "GetOperation",
		[]byte(`{"Operation":{"Targets":{"SERVICE":"s","NAMESPACE":"n"},"CreateDate":1795521600.123}}`))
	require.NoError(t, err)
	assert.Equal(t, "a1694f7065726174696f6ea26a43726561746544617465c1fb41dac15f1007df3b67546172676574"+
		"73a2694e414d455350414345616e67534552564943456173", hex.EncodeToString(resp.Body))
}

// TestRPCV2Bridge_UnitOutputAndUnmodeledOperations covers the two answers the output table does
// not drive member by member: a smithy.api#Unit output, which carries no body and no Content-Type,
// and an operation the table does not hold, which is converted by JSON type alone.
func TestRPCV2Bridge_UnitOutputAndUnmodeledOperations(t *testing.T) {
	t.Parallel()
	for _, op := range []struct{ service, name string }{
		{"servicediscovery", "UpdateInstanceCustomHealthStatus"},
		{"codedeploy", "DeleteApplication"},
		{"codepipeline", "DeletePipeline"},
	} {
		resp, err := emulator.RPCV2CBORResponseForTest(op.service, op.name, []byte(`{}`))
		require.NoError(t, err)
		assert.Empty(t, resp.Body, op.name)
		assert.Equal(t, map[string]string{"Smithy-Protocol": "rpc-v2-cbor", "X-Test": "kept"}, resp.Headers, op.name)
	}

	resp, err := emulator.RPCV2CBORResponseForTest("servicediscovery", "NotInTheTable",
		[]byte(`{"b":[1,2.5,"x",null,true],"a":{"z":1,"y":null}}`))
	require.NoError(t, err)
	want, err := emulator.CBOREncodeForTest(cmap(
		kv("a", cmap(kv("y", nil), kv("z", int64(1)))),
		kv("b", []any{int64(1), 2.5, "x", nil, true}),
	))
	require.NoError(t, err)
	assert.Equal(t, want, resp.Body)

	empty, err := emulator.RPCV2CBORResponseForTest("servicediscovery", "GetOperation", nil)
	require.NoError(t, err)
	assert.Equal(t, []byte{0xa0}, empty.Body, "an empty JSON body is an empty structure")

	_, err = emulator.RPCV2CBORResponseForTest("servicediscovery", "GetOperation", []byte(`{"Operation":`))
	require.Error(t, err, "a plugin answer that is not JSON is the plugin's failure, not a request error")
}

// TestRPCV2Bridge_ConvertsEveryKind drives the conversion against a table built here, since none
// of the six models' outputs reaches a double or a blob.
func TestRPCV2Bridge_ConvertsEveryKind(t *testing.T) {
	t.Parallel()
	shapes := []emulator.OutputShapeForTest{
		{},
		/* 1 */ {Kind: "structure", Members: []emulator.OutputMemberForTest{
			{Name: "D", Shape: 2}, {Name: "B", Shape: 3}, {Name: "I", Shape: 4}, {Name: "T", Shape: 5},
			{Name: "L", Shape: 6}, {Name: "M", Shape: 7}, {Name: "S", Shape: 8}, {Name: "F", Shape: 9},
		}},
		/* 2 */ {Kind: "float"},
		/* 3 */ {Kind: "blob"},
		/* 4 */ {Kind: "integer"},
		/* 5 */ {Kind: "timestamp"},
		/* 6 */ {Kind: "list", Member: 2},
		/* 7 */ {Kind: "map", Member: 4},
		/* 8 */ {Kind: "string"},
		/* 9 */ {Kind: "boolean"},
	}
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	tests := []struct {
		name, json string
		want       any
	}{
		{"double from an integral number", `{"D":3}`, cmap(kv("D", 3.0))},
		{"double NaN", `{"D":"NaN"}`, cmap(kv("D", math.NaN()))},
		{"double infinities", `{"L":["Infinity","-Infinity",1.5]}`, cmap(kv("L", []any{math.Inf(1), math.Inf(-1), 1.5}))},
		{"double from text that is not one", `{"D":"x"}`, cmap(kv("D", "x"))},
		{"blob from base64", `{"B":"aGk="}`, cmap(kv("B", []byte("hi")))},
		{"blob that is not base64", `{"B":"!!"}`, cmap(kv("B", "!!"))},
		{"integer written as 4.0", `{"I":4.0}`, cmap(kv("I", int64(4)))},
		{"integer with a fraction", `{"I":4.5}`, cmap(kv("I", 4.5))},
		{"negative integer", `{"I":-9007199254740993}`, cmap(kv("I", int64(-9007199254740993)))},
		{"timestamp from RFC 3339", `{"T":"2026-01-02T03:04:05Z"}`, cmap(kv("T", at))},
		{"timestamp from integer seconds", `{"T":1767323045}`, cmap(kv("T", at))},
		{"timestamp from text that is not one", `{"T":"soon"}`, cmap(kv("T", "soon"))},
		{"timestamp of the wrong kind", `{"T":true}`, cmap(kv("T", true))},
		{"timestamp out of range", `{"T":1e400}`, cmap(kv("T", "1e400"))},
		{"map in sorted key order", `{"M":{"b":2,"a":1}}`, cmap(kv("M", cmap(kv("a", int64(1)), kv("b", int64(2)))))},
		{"string and boolean as they are", `{"S":"s","F":true}`, cmap(kv("S", "s"), kv("F", true))},
		{"a null member is absent", `{"S":null,"zz":null,"D":1.25}`, cmap(kv("D", 1.25))},
		{"unmodeled members follow, sorted", `{"z":{"k":[1]},"S":"s","a":"x"}`,
			cmap(kv("S", "s"), kv("a", "x"), kv("z", cmap(kv("k", []any{int64(1)}))))},
		{"a structure of the wrong kind", `{"M":[1]}`, cmap(kv("M", []any{int64(1)}))},
		{"a list of the wrong kind", `{"L":{"a":1}}`, cmap(kv("L", cmap(kv("a", int64(1)))))},
		{"a list element that is null", `{"L":[null]}`, cmap(kv("L", []any{nil}))},
		{"a huge number", `{"z":1e400}`, cmap(kv("z", "1e400"))},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := emulator.RPCV2ConvertForTest(shapes, tc.json, 1)
			require.NoError(t, err)
			want, err := emulator.CBOREncodeForTest(tc.want)
			require.NoError(t, err)
			assert.Equal(t, hex.EncodeToString(want), hex.EncodeToString(got))
		})
	}
	got, err := emulator.RPCV2ConvertForTest(shapes, `[1]`, 1)
	require.NoError(t, err)
	assert.Equal(t, []byte{0x81, 0x01}, got, "a top-level value of the wrong kind is converted by its JSON type")
}

// TestRPCV2Bridge_RequestConversion pins the JSON a bridged plugin reads for a CBOR request, and
// that the request the server records is left as it arrived.
func TestRPCV2Bridge_RequestConversion(t *testing.T) {
	t.Parallel()
	body, err := emulator.CBOREncodeForTest(cmap(
		kv("Name", "n"),
		kv("Count", int64(3)),
		kv("At", time.Date(2026, 1, 2, 3, 4, 5, 250_000_000, time.UTC)),
		kv("Blob", []byte("hi")),
		kv("Ratios", []any{1.5, math.NaN(), math.Inf(1), math.Inf(-1)}),
		kv("Nested", cmap(kv("b", true), kv("a", nil))),
	))
	require.NoError(t, err)
	req := &emulator.AWSRequest{
		Service: "servicediscovery", Operation: "CreateHttpNamespace", Body: body,
		Protocol: emulator.WireRPCV2CBOR,
		Headers: map[string]string{
			"Smithy-Protocol": "rpc-v2-cbor", "Content-Type": "application/cbor", "Accept": "application/cbor",
			"x-amz-target": "Wrong.Target",
		},
	}
	got, err := emulator.RPCV2JSONRequestForTest(req)
	require.NoError(t, err)
	assert.JSONEq(t, `{"At":1767323045.25,"Blob":"aGk=","Count":3,"Name":"n",`+
		`"Nested":{"a":null,"b":true},"Ratios":[1.5,"NaN","Infinity","-Infinity"]}`, string(got.Body))
	assert.Equal(t, `{"At":1767323045.25,"Blob":"aGk=","Count":3,"Name":"n","Nested":{"a":null,"b":true},`+
		`"Ratios":[1.5,"NaN","Infinity","-Infinity"]}`, string(got.Body), "keys are sorted, so the JSON is a function of the CBOR")
	assert.Equal(t, map[string]string{
		"Accept": "application/cbor", "Content-Type": "application/x-amz-json-1.1",
		"X-Amz-Target": "Route53AutoNaming_v20170314.CreateHttpNamespace",
	}, got.Headers)
	assert.Equal(t, emulator.WireJSONRPC, got.Protocol)
	assert.Equal(t, "CreateHttpNamespace", got.Operation)

	assert.Equal(t, body, req.Body, "the recorded request keeps its CBOR body, so a replay bridges it again")
	assert.Equal(t, emulator.WireRPCV2CBOR, req.Protocol)
	assert.Equal(t, "rpc-v2-cbor", req.Headers["Smithy-Protocol"])

	empty, err := emulator.RPCV2JSONRequestForTest(&emulator.AWSRequest{Service: "health", Operation: "DescribeEvents",
		Protocol: emulator.WireRPCV2CBOR})
	require.NoError(t, err)
	assert.Equal(t, "{}", string(empty.Body), "an input the SDK sends no body for is the empty object")

	for name, raw := range map[string]string{
		"malformed":     "\xa1\x69A",
		"not a map":     "\x83\x01\x02\x03",
		"trailing byte": "\xa0\xa0",
	} {
		_, err := emulator.RPCV2JSONRequestForTest(&emulator.AWSRequest{Service: "codebuild", Operation: "ListProjects",
			Protocol: emulator.WireRPCV2CBOR, Body: []byte(raw)})
		var awsErr *emulator.AWSError
		require.ErrorAs(t, err, &awsErr, name)
		assert.Equal(t, "SerializationException", awsErr.Code, name)
		assert.Equal(t, http.StatusBadRequest, awsErr.HTTPStatus, name)
	}
}

// TestRPCV2Bridge_RequestNamesEachKind pins the error message's naming of a top-level item that is
// not a map, for each kind the decoder returns.
func TestRPCV2Bridge_RequestNamesEachKind(t *testing.T) {
	t.Parallel()
	for raw, kind := range map[string]string{
		"\xf6": "null", "\xf5": "boolean", "\x01": "integer", "\xfb\x3f\xf8\x00\x00\x00\x00\x00\x00": "float",
		"\x61a": "text string", "\x41a": "byte string", "\x80": "array", "\xc1\x01": "timestamp",
	} {
		_, err := emulator.RPCV2JSONRequestForTest(&emulator.AWSRequest{Service: "codebuild", Operation: "ListProjects",
			Protocol: emulator.WireRPCV2CBOR, Body: []byte(raw)})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "is a CBOR "+kind+", not a map", "%x", raw)
	}
}

// TestRPCV2Bridge_ErrorEnvelopes provokes one refusal per bridged service over CBOR and checks the
// envelope: CBOR, the Smithy-Protocol header, "__type" naming the shape, and the message under the
// member the model spells — "Message" for Cloud Map and the tagging API, "message" for the rest. A
// CBOR client deserializes a typed error by exact member name, so the wrong case loses the message.
func TestRPCV2Bridge_ErrorEnvelopes(t *testing.T) {
	t.Parallel()
	ts := emulator.StartTestServer(t)
	tests := []struct {
		plugin, op string
		body       any
		code       string
		member     string
		status     int
	}{
		{"servicediscovery", "GetNamespace", cmap(kv("Id", "ns-missing")), "NamespaceNotFound", "Message", http.StatusNotFound},
		{"codebuild", "UpdateProject", cmap(kv("name", "missing")), "ResourceNotFoundException", "message", http.StatusBadRequest},
		{"codedeploy", "GetApplication", cmap(kv("applicationName", "missing")), "ApplicationDoesNotExistException", "message", http.StatusBadRequest},
		{"codepipeline", "GetPipeline", cmap(kv("name", "missing")), "PipelineNotFoundException", "message", http.StatusBadRequest},
		{"tagging", "GetResources", cmap(kv("ResourcesPerPage", int64(0))), "InvalidParameterException", "Message", http.StatusBadRequest},
		{"health", "DescribeEventDetails", cmap(kv("eventArns", int64(1))), "ValidationError", "message", http.StatusBadRequest},
		{"codebuild", "ListProjects", "not a map", "SerializationException", "message", http.StatusBadRequest},
	}
	for _, tc := range tests {
		resp, raw := rpcv2Call(t, ts, tc.plugin, tc.op, tc.body)
		assert.Equal(t, tc.status, resp.StatusCode, "%s %s: %x", tc.plugin, tc.op, raw)
		assert.Equal(t, "application/cbor", resp.Header.Get("Content-Type"), tc.plugin)
		assert.Equal(t, "rpc-v2-cbor", resp.Header.Get("Smithy-Protocol"), tc.plugin)
		decoded, err := emulator.CBORDecodeForTest(raw)
		require.NoError(t, err, "%s: %x", tc.plugin, raw)
		doc, ok := decoded.(map[string]any)
		require.True(t, ok, tc.plugin)
		assert.Equal(t, tc.code, doc["__type"], tc.plugin)
		assert.NotEmpty(t, doc[tc.member], "%s carries its message under %q: %v", tc.plugin, tc.member, doc)
		other := map[string]string{"Message": "message", "message": "Message"}[tc.member]
		assert.NotContains(t, doc, other, "%s spells its message member %q only", tc.plugin, tc.member)
		assert.Len(t, doc, 2, "an RPC v2 CBOR error carries __type and the message, nothing else")
	}

	// The JSON client of the same services still gets the JSON envelope.
	code, doc, _ := sdCall(t, ts, "GetNamespace", map[string]string{"Id": "ns-missing"})
	assert.Equal(t, http.StatusNotFound, code)
	assert.Equal(t, "NamespaceNotFound", sdErrCode(doc))
}

// TestRPCV2Bridge_JourneysReplay drives a create, read and list per Terraform-reached service over
// CBOR, then replays the recorded stream: every recorded request is the CBOR one, so the replay
// passes through the bridge again and must reproduce each response byte for byte.
func TestRPCV2Bridge_JourneysReplay(t *testing.T) {
	t.Parallel()
	ts := emulator.StartTestServer(t, emulator.WithDeterministicRun(time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)))

	// Cloud Map: the namespace is created through an asynchronous operation the provider polls.
	opID := rpcv2OK(t, ts, "servicediscovery", "CreateHttpNamespace",
		cmap(kv("Name", "cbor-ns"), kv("CreatorRequestId", "req-1")))["OperationId"].(string)
	var op map[string]any
	for range 20 {
		op = rpcv2OK(t, ts, "servicediscovery", "GetOperation", cmap(kv("OperationId", opID)))["Operation"].(map[string]any)
		if op["Status"] == "SUCCESS" {
			break
		}
	}
	require.Equal(t, "SUCCESS", op["Status"])
	assert.IsType(t, time.Time{}, op["CreateDate"], "a timestamp is tag 1, which decodes to a time")
	nsID := op["Targets"].(map[string]any)["NAMESPACE"].(string)
	listed := rpcv2OK(t, ts, "servicediscovery", "ListNamespaces", nil)["Namespaces"].([]any)
	require.Len(t, listed, 1)
	ns := listed[0].(map[string]any)
	assert.Equal(t, "cbor-ns", ns["Name"])
	assert.IsType(t, int64(0), ns["ServiceCount"], "an integer member is a CBOR integer")
	assert.IsType(t, time.Time{}, ns["CreateDate"])
	got := rpcv2OK(t, ts, "servicediscovery", "GetNamespace", cmap(kv("Id", nsID)))["Namespace"].(map[string]any)
	arn := got["Arn"].(string)

	// The tagging API reaches the namespace it created.
	tagged := rpcv2OK(t, ts, "tagging", "TagResources",
		cmap(kv("ResourceARNList", []any{arn}), kv("Tags", cmap(kv("team", "cbor")))))
	assert.Empty(t, tagged["FailedResourcesMap"])
	mappings := rpcv2OK(t, ts, "tagging", "GetResources",
		cmap(kv("TagFilters", []any{cmap(kv("Key", "team"))})))["ResourceTagMappingList"].([]any)
	require.Len(t, mappings, 1)
	assert.Equal(t, arn, mappings[0].(map[string]any)["ResourceARN"])

	// CodeBuild.
	rpcv2OK(t, ts, "codebuild", "CreateProject", cmap(
		kv("name", "cbor-build"), kv("serviceRole", "arn:aws:iam::123456789012:role/build"),
		kv("source", cmap(kv("type", "NO_SOURCE"), kv("buildspec", "version: 0.2"))),
		kv("artifacts", cmap(kv("type", "NO_ARTIFACTS"))),
		kv("environment", cmap(kv("type", "LINUX_CONTAINER"), kv("image", "aws/codebuild/standard:7.0"),
			kv("computeType", "BUILD_GENERAL1_SMALL"))),
	))
	projects := rpcv2OK(t, ts, "codebuild", "BatchGetProjects", cmap(kv("names", []any{"cbor-build", "gone"})))
	require.Len(t, projects["projects"], 1)
	project := projects["projects"].([]any)[0].(map[string]any)
	assert.IsType(t, time.Time{}, project["created"])
	assert.Equal(t, []any{"gone"}, projects["projectsNotFound"])
	assert.Contains(t, rpcv2OK(t, ts, "codebuild", "ListProjects", nil)["projects"], "cbor-build")

	// CodeDeploy, whose DeleteApplication output is Unit.
	rpcv2OK(t, ts, "codedeploy", "CreateApplication", cmap(kv("applicationName", "cbor-app")))
	app := rpcv2OK(t, ts, "codedeploy", "GetApplication", cmap(kv("applicationName", "cbor-app")))["application"].(map[string]any)
	assert.IsType(t, time.Time{}, app["createTime"])
	assert.Equal(t, false, app["linkedToGitHub"])
	assert.Equal(t, []any{"cbor-app"}, rpcv2OK(t, ts, "codedeploy", "ListApplications", nil)["applications"])
	resp, raw := rpcv2Call(t, ts, "codedeploy", "DeleteApplication", cmap(kv("applicationName", "cbor-app")))
	assert.Equal(t, http.StatusOK, resp.StatusCode, "%x", raw)
	assert.Empty(t, raw, "a Unit output carries no body")
	assert.Empty(t, resp.Header.Get("Content-Type"), "a Unit output MUST NOT set Content-Type")
	assert.Equal(t, "rpc-v2-cbor", resp.Header.Get("Smithy-Protocol"))

	// CodePipeline.
	rpcv2OK(t, ts, "codepipeline", "CreatePipeline", cmap(kv("pipeline", cmap(
		kv("name", "cbor-pipe"), kv("roleArn", "arn:aws:iam::123456789012:role/pipe"),
		kv("stages", []any{
			cmap(kv("name", "Source"), kv("actions", []any{})),
			cmap(kv("name", "Deploy"), kv("actions", []any{})),
		}),
	))))
	pipe := rpcv2OK(t, ts, "codepipeline", "GetPipeline", cmap(kv("name", "cbor-pipe")))
	assert.Equal(t, int64(1), pipe["pipeline"].(map[string]any)["version"])
	assert.IsType(t, time.Time{}, pipe["metadata"].(map[string]any)["created"])
	pipelines := rpcv2OK(t, ts, "codepipeline", "ListPipelines", nil)["pipelines"].([]any)
	require.Len(t, pipelines, 1)
	assert.IsType(t, time.Time{}, pipelines[0].(map[string]any)["updated"])

	ts.AssertReplay(t)
}

// rpcv2Raw posts body to path on ts with exactly headers, so a test can send a combination no SDK
// sends.
func rpcv2Raw(t *testing.T, ts *emulator.TestServer, path string, headers map[string]string, body []byte) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+path, bytes.NewReader(body))
	require.NoError(t, err)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck
	got, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp, got
}

// TestRPCV2Bridge_RefusesATargetBesideTheCBORPath sends a CBOR body to a Cloud Map RPC v2 path with
// a target naming CodeBuild's DeleteProject. The parser names the operation from the target, so
// honoring the request would delete a CodeBuild project and answer it as Cloud Map's GetNamespace.
// It is refused whether the Smithy-Protocol header or the CBOR body at the RPC v2 path made it a
// CBOR request, and the project survives.
func TestRPCV2Bridge_RefusesATargetBesideTheCBORPath(t *testing.T) {
	t.Parallel()
	ts := emulator.StartTestServer(t)
	rpcv2OK(t, ts, "codebuild", "CreateProject", cmap(
		kv("name", "kept"), kv("serviceRole", "arn:aws:iam::123456789012:role/build"),
		kv("source", cmap(kv("type", "NO_SOURCE"), kv("buildspec", "version: 0.2"))),
		kv("artifacts", cmap(kv("type", "NO_ARTIFACTS"))),
		kv("environment", cmap(kv("type", "LINUX_CONTAINER"), kv("image", "aws/codebuild/standard:7.0"),
			kv("computeType", "BUILD_GENERAL1_SMALL"))),
	))
	body, err := emulator.CBOREncodeForTest(cmap(kv("name", "kept")))
	require.NoError(t, err)

	const target = "CodeBuild_20161006.DeleteProject"
	for name, headers := range map[string]map[string]string{
		"CBOR body at the path, no Smithy-Protocol": {"Content-Type": "application/cbor", "X-Amz-Target": target},
		"Smithy-Protocol header":                    {"Smithy-Protocol": "rpc-v2-cbor", "Content-Type": "application/cbor", "X-Amz-Target": target},
		"X-Amzn-Target":                             {"Content-Type": "application/cbor", "X-Amzn-Target": target},
	} {
		resp, raw := rpcv2Raw(t, ts, "/service/Route53AutoNaming_v20170314/operation/GetNamespace", headers, body)
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "%s: %x", name, raw)
		assert.Equal(t, "application/cbor", resp.Header.Get("Content-Type"), name)
		decoded, err := emulator.CBORDecodeForTest(raw)
		require.NoError(t, err, "%s: %x", name, raw)
		doc, ok := decoded.(map[string]any)
		require.True(t, ok, "%s answered a CBOR %T", name, decoded)
		assert.Equal(t, "SerializationException", doc["__type"], name)
		assert.Equal(t, "a request declaring Smithy-Protocol: rpc-v2-cbor must not carry an X-Amz-Target header",
			doc["message"], name)
	}

	projects := rpcv2OK(t, ts, "codebuild", "BatchGetProjects", cmap(kv("names", []any{"kept"})))
	assert.Len(t, projects["projects"], 1, "the target's DeleteProject must not have run")
}

// rpcv2SpyPlugin stands in for a bridged plugin and counts the requests it is handed.
type rpcv2SpyPlugin struct{ calls int }

func (p *rpcv2SpyPlugin) Name() string                                            { return "codebuild" }
func (p *rpcv2SpyPlugin) Initialize(context.Context, emulator.PluginConfig) error { return nil }
func (p *rpcv2SpyPlugin) Shutdown(context.Context) error                          { return nil }
func (p *rpcv2SpyPlugin) HandleRequest(*emulator.RequestContext, *emulator.AWSRequest) (*emulator.AWSResponse, error) {
	p.calls++
	return &emulator.AWSResponse{StatusCode: http.StatusOK, Body: []byte("{}")}, nil
}

// TestRPCV2Bridge_RouteRequestRefusesATarget covers an in-process caller of RouteRequest, which no
// server gate stands in front of: a bridged CBOR request carrying a target header in any case is
// refused before the plugin sees it, and one without is served.
func TestRPCV2Bridge_RouteRequestRefusesATarget(t *testing.T) {
	t.Parallel()
	spy := &rpcv2SpyPlugin{}
	registry := emulator.NewPluginRegistry()
	registry.Register(spy)

	for _, header := range []string{"X-Amz-Target", "x-amz-target", "X-Amzn-Target"} {
		_, err := registry.RouteRequest(&emulator.RequestContext{}, &emulator.AWSRequest{
			Service: "codebuild", Operation: "DeleteProject", Protocol: emulator.WireRPCV2CBOR,
			Headers: map[string]string{"Smithy-Protocol": "rpc-v2-cbor", header: "CodeBuild_20161006.DeleteProject"},
		})
		var awsErr *emulator.AWSError
		require.ErrorAs(t, err, &awsErr, header)
		assert.Equal(t, "SerializationException", awsErr.Code, header)
		assert.Equal(t, http.StatusBadRequest, awsErr.HTTPStatus, header)
	}
	assert.Zero(t, spy.calls, "a refused request must not reach the plugin")

	resp, err := registry.RouteRequest(&emulator.RequestContext{}, &emulator.AWSRequest{
		Service: "codebuild", Operation: "ListProjects", Protocol: emulator.WireRPCV2CBOR,
		Headers: map[string]string{"Smithy-Protocol": "rpc-v2-cbor", "X-Amz-Target": ""},
	})
	require.NoError(t, err)
	assert.Equal(t, []byte{0xa0}, resp.Body)
	assert.Equal(t, 1, spy.calls)
}

// TestRPCV2Bridge_PathAloneNamesTheOperation sends an Action parameter naming DeleteProject beside a
// ListProjects RPC v2 path. RPC v2 CBOR names its operation in the path and nowhere else, so the
// project is listed, not deleted.
func TestRPCV2Bridge_PathAloneNamesTheOperation(t *testing.T) {
	t.Parallel()
	ts := emulator.StartTestServer(t)
	rpcv2OK(t, ts, "codebuild", "CreateProject", cmap(
		kv("name", "kept"), kv("serviceRole", "arn:aws:iam::123456789012:role/build"),
		kv("source", cmap(kv("type", "NO_SOURCE"), kv("buildspec", "version: 0.2"))),
		kv("artifacts", cmap(kv("type", "NO_ARTIFACTS"))),
		kv("environment", cmap(kv("type", "LINUX_CONTAINER"), kv("image", "aws/codebuild/standard:7.0"),
			kv("computeType", "BUILD_GENERAL1_SMALL"))),
	))
	body, err := emulator.CBOREncodeForTest(cmap(kv("name", "kept")))
	require.NoError(t, err)

	resp, raw := rpcv2Raw(t, ts, "/service/CodeBuild_20161006/operation/ListProjects?Action=DeleteProject",
		map[string]string{"Smithy-Protocol": "rpc-v2-cbor", "Content-Type": "application/cbor"}, body)
	require.Equal(t, http.StatusOK, resp.StatusCode, "%x", raw)
	decoded, err := emulator.CBORDecodeForTest(raw)
	require.NoError(t, err)
	doc, ok := decoded.(map[string]any)
	require.True(t, ok, "got %T", decoded)
	assert.Equal(t, []any{"kept"}, doc["projects"], "the path's ListProjects answers")

	projects := rpcv2OK(t, ts, "codebuild", "BatchGetProjects", cmap(kv("names", []any{"kept"})))
	assert.Len(t, projects["projects"], 1, "the Action parameter's DeleteProject must not have run")
}

// TestRPCV2Bridge_AuthorizesThePathsOperation drives each bridged service over CBOR as a session
// allowed one read per service, under each service's published prefix (tag:, not tagging:). The
// allowed read is served; an operation the policy does not allow is refused in CBOR, including
// one an Action parameter names beside an allowed path, because the action decided is the path's.
func TestRPCV2Bridge_AuthorizesThePathsOperation(t *testing.T) {
	t.Parallel()
	ts := emulator.StartTestServer(t)
	key := tsAdminSession(t, ts, url.Values{"Policy": {`{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":["servicediscovery:ListNamespaces","codebuild:ListProjects",
		"codedeploy:ListApplications","codepipeline:ListPipelines","tag:GetResources",
		"health:DescribeEvents"],"Resource":"*"}]}`}})

	call := func(plugin, path string) (*http.Response, map[string]any) {
		t.Helper()
		resp, raw := rpcv2Raw(t, ts, path, map[string]string{
			"Smithy-Protocol": "rpc-v2-cbor", "Content-Type": "application/cbor",
			"Authorization": trustAuthHeader(key, plugin),
		}, []byte{0xa0})
		decoded, err := emulator.CBORDecodeForTest(raw)
		require.NoError(t, err, "%s: %x", path, raw)
		doc, ok := decoded.(map[string]any)
		require.True(t, ok, "%s answered a CBOR %T", path, decoded)
		return resp, doc
	}
	for _, tc := range []struct{ plugin, allowed, denied string }{
		{"servicediscovery", "ListNamespaces", "ListServices"},
		{"codebuild", "ListProjects", "ListReportGroups"},
		{"codedeploy", "ListApplications", "ListDeploymentConfigs"},
		{"codepipeline", "ListPipelines", "ListWebhooks"},
		{"tagging", "GetResources", "GetTagKeys"},
		{"health", "DescribeEvents", "DescribeEntityAggregates"},
	} {
		prefix := "/service/" + rpcv2ServiceNames[tc.plugin] + "/operation/"
		resp, doc := call(tc.plugin, prefix+tc.allowed)
		assert.Equal(t, http.StatusOK, resp.StatusCode, "%s %s: %v", tc.plugin, tc.allowed, doc)

		for _, path := range []string{prefix + tc.denied, prefix + tc.denied + "?Action=" + tc.allowed} {
			resp, doc = call(tc.plugin, path)
			assert.Equal(t, http.StatusForbidden, resp.StatusCode, "%s: %v", path, doc)
			assert.Equal(t, "application/cbor", resp.Header.Get("Content-Type"), path)
			assert.Contains(t, doc["__type"], "AccessDenied", path)
		}
	}
}
