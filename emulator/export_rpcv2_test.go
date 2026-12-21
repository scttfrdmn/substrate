package emulator

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
)

// RPCV2BridgedServicesForTest returns the plugins the RPC v2 CBOR bridge serves, sorted.
func RPCV2BridgedServicesForTest() []string {
	out := make([]string, 0, len(wireOutputOperations))
	for name := range wireOutputOperations {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// RPCV2JSONRequestForTest wraps rpcv2JSONRequest, the CBOR request's JSON form.
func RPCV2JSONRequestForTest(req *AWSRequest) (*AWSRequest, error) { return rpcv2JSONRequest(req) }

// RPCV2CBORResponseForTest wraps rpcv2CBORResponse for a 200 JSON 1.1 response carrying body, as
// a bridged plugin would return it.
func RPCV2CBORResponseForTest(service, operation string, body []byte) (*AWSResponse, error) {
	return rpcv2CBORResponse(service, operation, &AWSResponse{
		StatusCode: http.StatusOK,
		Headers:    map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Test": "kept"},
		Body:       body,
	})
}

// OutputShapeForTest is a [wireOutputShape] a test builds, with its kind spelled as botocore
// spells a type.
type OutputShapeForTest struct {
	// Kind is "structure", "list", "map", "string", "blob", "integer", "float", "boolean" or
	// "timestamp".
	Kind string
	// Members are a structure's members.
	Members []OutputMemberForTest
	// Member is a list's element or a map's value.
	Member int
}

// OutputMemberForTest is a [wireOutputMember] a test builds.
type OutputMemberForTest struct {
	// Name is the member's name.
	Name string
	// Shape indexes the test's table.
	Shape int
}

// RPCV2ConvertForTest converts jsonBody against shape in a table the test builds, as the bridge
// converts a plugin's response, and returns the CBOR bytes. Index 0 of shapes is no shape.
func RPCV2ConvertForTest(shapes []OutputShapeForTest, jsonBody string, shape int) ([]byte, error) {
	kinds := map[string]wireKind{
		"structure": wireStructure, "list": wireList, "map": wireMap, "string": wireString,
		"blob": wireBlob, "integer": wireInteger, "float": wireFloat, "boolean": wireBoolean,
		"timestamp": wireTimestamp,
	}
	table := make(rpcv2OutputTable, len(shapes))
	for i, s := range shapes {
		if i == 0 {
			continue
		}
		kind, ok := kinds[s.Kind]
		if !ok {
			return nil, fmt.Errorf("unknown kind %q", s.Kind)
		}
		table[i] = wireOutputShape{Kind: kind, Member: s.Member}
		for _, m := range s.Members {
			table[i].Members = append(table[i].Members, wireOutputMember(m))
		}
	}
	dec := json.NewDecoder(bytes.NewReader([]byte(jsonBody)))
	dec.UseNumber()
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	return cborEncode(table.value(doc, shape))
}
