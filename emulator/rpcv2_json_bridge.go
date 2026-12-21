package emulator

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

// The Smithy RPC v2 CBOR bridge for JSON plugins (#1733).
//
// Six service models declare protocols ["smithy-rpc-v2-cbor", "json"]: Cloud Map, CodeBuild,
// CodeDeploy, CodePipeline, the Resource Groups Tagging API and Health. botocore takes json, and
// aws-sdk-go-v2 takes CBOR from servicediscovery v1.50.0, codebuild v1.79.0, codedeploy v1.47.0,
// codepipeline v1.57.0, resourcegroupstaggingapi v1.42.0 and health v1.50.0 on, which puts the
// Terraform AWS provider on CBOR for every resource of the first five. The six plugins speak
// awsJson1_1 only, and stay that way: [PluginRegistry.RouteRequest] hands such a plugin the JSON
// request a botocore client would have sent and turns its JSON answer back into CBOR, so one
// handler serves both clients.
//
// # The request
//
// The CBOR body is decoded and re-encoded as JSON, a timestamp (tag 1) as epoch seconds and a
// blob (major 2) as base64, which is how awsJson1_1 writes both. json.Marshal orders a map's keys,
// so the JSON is a function of the CBOR. The plugin sees X-Amz-Target and an
// application/x-amz-json-1.1 Content-Type, as from a JSON client. The request the server records
// is the CBOR one, untouched, so a replay of it passes through the bridge again.
//
// # The response
//
// JSON writes a timestamp, an integer and a double alike as a number and a blob as a string, and
// CBOR gives each its own type, which a typed client checks. So the answer is converted against
// the operation's output shape, generated from the vendored model into [wireOutputShapes]: a
// timestamp becomes tag 1, an integer or long a CBOR integer, a float or double a 0xfb double, a
// blob a byte string. A structure's members are written in the model's order and a map's keys in
// sorted order, so the bytes are a function of the plugin's JSON. A member the model does not
// declare is still written, after the modeled ones, by its JSON type. A smithy.api#Unit output
// answers no body and no Content-Type, as the rpcv2Cbor `no_output` protocol test requires.
//
// Errors never pass through here: the plugin returns them as [*AWSError], and the server
// serializes them in the caller's protocol because each bridged service is in
// multiProtocolServices, with the message member [wireErrorMessageMembers] spells.

// bridgedJSONContentType is the Content-Type the bridge gives a plugin's request. All six bridged
// models declare jsonVersion 1.1, and no bridged plugin reads the version.
const bridgedJSONContentType = "application/x-amz-json-1.1"

// rpcv2Bridged reports whether req is an RPC v2 CBOR request to a plugin that speaks JSON only,
// which [PluginRegistry.RouteRequest] answers through the bridge. A plugin is bridged when the
// generated [wireOutputOperations] holds its output shapes.
func rpcv2Bridged(req *AWSRequest) bool {
	if req == nil || req.Protocol != WireRPCV2CBOR {
		return false
	}
	_, ok := wireOutputOperations[req.Service]
	return ok
}

// routeRPCV2Bridged serves a bridged request: it hands p the JSON form of req and answers p's
// JSON response in CBOR. An error from p is returned as it is, for the server to serialize.
//
// A request carrying a target header is refused as the server refuses it
// ([rpcV2CBORTargetConflict]), because the parser names the operation from the target and the
// bridge would then run what the target named rather than what the path did. The server never
// routes one here; an in-process caller of [PluginRegistry.RouteRequest] can.
func routeRPCV2Bridged(p Plugin, ctx *RequestContext, req *AWSRequest) (*AWSResponse, error) {
	if rpcv2CarriesTarget(req.Headers) {
		return nil, rpcV2CBORTargetConflictError()
	}
	jsonReq, err := rpcv2JSONRequest(req)
	if err != nil {
		return nil, err
	}
	resp, err := p.HandleRequest(ctx, jsonReq)
	if err != nil || resp == nil {
		return resp, err
	}
	return rpcv2CBORResponse(req.Service, req.Operation, resp)
}

// rpcv2CarriesTarget reports whether headers hold a non-empty X-Amz-Target or X-Amzn-Target,
// in any case.
func rpcv2CarriesTarget(headers map[string]string) bool {
	for k, v := range headers {
		if v != "" && (strings.EqualFold(k, "X-Amz-Target") || strings.EqualFold(k, "X-Amzn-Target")) {
			return true
		}
	}
	return false
}

// rpcv2JSONRequest returns the JSON request a bridged plugin reads for the CBOR request req,
// which it leaves unchanged.
//
// A body that is not one well-formed CBOR map is refused with SerializationException at 400,
// the code CloudWatch's CBOR path answers too (see cwSerializationError); the specification
// names no code for it, and the message is substrate's own.
func rpcv2JSONRequest(req *AWSRequest) (*AWSRequest, error) {
	body := []byte("{}")
	if len(req.Body) > 0 {
		doc, err := cborDecode(req.Body)
		if err != nil {
			return nil, rpcv2SerializationError("the request body is not well-formed CBOR: " + err.Error())
		}
		m, ok := doc.(map[string]any)
		if !ok {
			return nil, rpcv2SerializationError(fmt.Sprintf("the request body is a CBOR %s, not a map", cborTypeName(doc)))
		}
		encoded, err := json.Marshal(rpcv2JSONValue(m))
		if err != nil {
			return nil, fmt.Errorf("rpcv2 bridge: %s %s: encode the request as JSON: %w", req.Service, req.Operation, err)
		}
		body = encoded
	}

	out := *req
	out.Body = body
	out.Protocol = WireJSONRPC
	out.Headers = make(map[string]string, len(req.Headers)+2)
	for k, v := range req.Headers {
		switch {
		case strings.EqualFold(k, headerSmithyProtocol), strings.EqualFold(k, "Content-Type"),
			strings.EqualFold(k, "X-Amz-Target"):
		default:
			out.Headers[k] = v
		}
	}
	out.Headers["Content-Type"] = bridgedJSONContentType
	if prefix := pluginRouting[req.Service].TargetPrefix; prefix != "" {
		out.Headers["X-Amz-Target"] = prefix + "." + req.Operation
	}
	return &out, nil
}

// rpcv2SerializationError is the refusal for a request body the bridge cannot read.
func rpcv2SerializationError(message string) *AWSError {
	return &AWSError{Code: "SerializationException", Message: message, HTTPStatus: http.StatusBadRequest}
}

// cborTypeName names the kind of a decoded CBOR item, for an error message.
func cborTypeName(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case int64:
		return "integer"
	case float64:
		return "float"
	case string:
		return "text string"
	case []byte:
		return "byte string"
	case []any:
		return "array"
	case time.Time:
		return "timestamp"
	default:
		return fmt.Sprintf("%T", v)
	}
}

// rpcv2JSONValue converts a decoded CBOR item to the value json.Marshal writes as awsJson1_1
// would: a timestamp as epoch seconds, a blob as base64, and a non-finite double as the string
// awsJson1_1 spells it with, since JSON has no literal for one.
func rpcv2JSONValue(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = rpcv2JSONValue(e)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = rpcv2JSONValue(e)
		}
		return out
	case time.Time:
		return json.Number(strconv.FormatFloat(float64(t.UnixMilli())/1e3, 'f', -1, 64))
	case []byte:
		return base64.StdEncoding.EncodeToString(t)
	case float64:
		switch {
		case math.IsNaN(t):
			return "NaN"
		case math.IsInf(t, 1):
			return "Infinity"
		case math.IsInf(t, -1):
			return "-Infinity"
		}
		return t
	default:
		return v
	}
}

// rpcv2CBORResponse converts a bridged plugin's JSON response for service's operation into the
// RPC v2 CBOR response its caller asked for.
func rpcv2CBORResponse(service, operation string, resp *AWSResponse) (*AWSResponse, error) {
	headers := make(map[string]string, len(resp.Headers)+2)
	for k, v := range resp.Headers {
		if !strings.EqualFold(k, "Content-Type") {
			headers[k] = v
		}
	}
	headers[headerSmithyProtocol] = smithyProtocolRPCV2CBOR

	shape, modeled := wireOutputOperations[service][operation]
	if modeled && shape == 0 {
		// smithy.api#Unit: no body, and no Content-Type (the `no_output` protocol test lists it in
		// forbidHeaders). The plugin's "{}" is the awsJson1_1 rendering of the same nothing.
		return &AWSResponse{StatusCode: resp.StatusCode, Headers: headers}, nil
	}

	var doc any = map[string]any{}
	if len(bytes.TrimSpace(resp.Body)) > 0 {
		dec := json.NewDecoder(bytes.NewReader(resp.Body))
		// Numbers are kept as their text, so a long is not rounded through a float64 on its way
		// to a CBOR integer.
		dec.UseNumber()
		if err := dec.Decode(&doc); err != nil {
			return nil, fmt.Errorf("rpcv2 bridge: %s %s: decode the plugin's JSON response: %w", service, operation, err)
		}
	}
	body, err := cborEncode(rpcv2OutputTable(wireOutputShapes).value(doc, shape))
	if err != nil {
		return nil, fmt.Errorf("rpcv2 bridge: %s %s: encode the response as CBOR: %w", service, operation, err)
	}
	headers["Content-Type"] = contentTypeCBOR
	return &AWSResponse{StatusCode: resp.StatusCode, Headers: headers, Body: body}, nil
}

// rpcv2OutputTable is a table of output shapes indexed as [wireOutputShapes] is, which is the
// one the bridge converts against.
type rpcv2OutputTable []wireOutputShape

// value converts a decoded JSON value to the CBOR item its output shape calls for. A value of a
// kind its shape does not expect, and any value under shape 0, which is no shape, is converted
// by its JSON type alone ([rpcv2CBORGeneric]).
func (table rpcv2OutputTable) value(v any, shape int) any {
	if v == nil || shape == 0 {
		return rpcv2CBORGeneric(v)
	}
	sh := &table[shape]
	switch sh.Kind {
	case wireStructure:
		obj, ok := v.(map[string]any)
		if !ok {
			break
		}
		out := make(cborMap, 0, len(obj))
		modeled := make(map[string]bool, len(sh.Members))
		for _, m := range sh.Members {
			modeled[m.Name] = true
			// A JSON null is an absent member, which CBOR omits too.
			if val, present := obj[m.Name]; present && val != nil {
				out = append(out, cborEntry{Key: m.Name, Value: table.value(val, m.Shape)})
			}
		}
		for _, k := range sortedMapKeys(obj) {
			if !modeled[k] && obj[k] != nil {
				out = append(out, cborEntry{Key: k, Value: rpcv2CBORGeneric(obj[k])})
			}
		}
		return out
	case wireList:
		arr, ok := v.([]any)
		if !ok {
			break
		}
		out := make([]any, len(arr))
		for i, e := range arr {
			out[i] = table.value(e, sh.Member)
		}
		return out
	case wireMap:
		obj, ok := v.(map[string]any)
		if !ok {
			break
		}
		out := make(cborMap, 0, len(obj))
		for _, k := range sortedMapKeys(obj) {
			out = append(out, cborEntry{Key: k, Value: table.value(obj[k], sh.Member)})
		}
		return out
	case wireTimestamp:
		if t, ok := rpcv2Timestamp(v); ok {
			return t
		}
	case wireInteger:
		if n, ok := v.(json.Number); ok {
			if i, err := n.Int64(); err == nil {
				return i
			}
			if f, err := n.Float64(); err == nil && f == math.Trunc(f) && math.Abs(f) < 1<<63 {
				return int64(f)
			}
		}
	case wireFloat:
		if f, ok := rpcv2Double(v); ok {
			return f
		}
	case wireBlob:
		if s, ok := v.(string); ok {
			if b, err := base64.StdEncoding.DecodeString(s); err == nil {
				return b
			}
		}
	case wireString, wireBoolean:
	}
	return rpcv2CBORGeneric(v)
}

// rpcv2Timestamp reads a timestamp a plugin wrote as epoch seconds, which is what awsJson1_1
// specifies, or as an RFC 3339 string. It is rounded to the millisecond, the resolution the
// rpcv2Cbor protocol carries.
func rpcv2Timestamp(v any) (time.Time, bool) {
	switch t := v.(type) {
	case json.Number:
		f, err := t.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return time.Time{}, false
		}
		return time.UnixMilli(int64(math.Round(f * 1e3))).UTC(), true
	case string:
		parsed, err := time.Parse(time.RFC3339Nano, t)
		if err != nil {
			return time.Time{}, false
		}
		return parsed.UTC(), true
	}
	return time.Time{}, false
}

// rpcv2Double reads a double a plugin wrote as a JSON number, or as the string awsJson1_1 uses
// for a non-finite value.
func rpcv2Double(v any) (float64, bool) {
	switch t := v.(type) {
	case json.Number:
		f, err := t.Float64()
		return f, err == nil
	case string:
		switch t {
		case "NaN":
			return math.NaN(), true
		case "Infinity":
			return math.Inf(1), true
		case "-Infinity":
			return math.Inf(-1), true
		}
	}
	return 0, false
}

// rpcv2CBORGeneric converts a decoded JSON value by its JSON type alone: a number that parses as
// an integer becomes a CBOR integer and any other a double, and an object becomes a map in sorted
// key order. It is how a member the model does not declare is written.
func rpcv2CBORGeneric(v any) any {
	switch t := v.(type) {
	case json.Number:
		if i, err := t.Int64(); err == nil {
			return i
		}
		if f, err := t.Float64(); err == nil {
			return f
		}
		return t.String()
	case map[string]any:
		out := make(cborMap, 0, len(t))
		for _, k := range sortedMapKeys(t) {
			out = append(out, cborEntry{Key: k, Value: rpcv2CBORGeneric(t[k])})
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = rpcv2CBORGeneric(e)
		}
		return out
	default:
		return v
	}
}

// sortedMapKeys returns m's keys in sorted order.
func sortedMapKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
