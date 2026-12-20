package main

import (
	"bytes"
	"strings"
	"testing"
)

// fakeBridgedService is a model whose routed operations reach every output kind, a recursive
// structure, a Unit output, and errors spelling their message member both ways and not at all.
const fakeBridgedService = `{
  "metadata": {"protocol": "smithy-rpc-v2-cbor", "protocols": ["smithy-rpc-v2-cbor", "json"]},
  "operations": {
    "Describe": {"output": {"shape": "Out"}, "errors": [{"shape": "Upper"}, {"shape": "Lower"}, {"shape": "Bare"}]},
    "Delete": {}
  },
  "shapes": {
    "Out": {"type": "structure", "members": {
      "Zed": {"shape": "Str"}, "When": {"shape": "Time"}, "Count": {"shape": "Long"}, "Ratio": {"shape": "Dbl"},
      "Data": {"shape": "Bin"}, "On": {"shape": "Bool"}, "Items": {"shape": "List"}, "Tags": {"shape": "Map"},
      "Next": {"shape": "Out"}, "Other": {"shape": "Str2"}
    }},
    "Str": {"type": "string"}, "Str2": {"type": "string"}, "Time": {"type": "timestamp"}, "Long": {"type": "long"},
    "Dbl": {"type": "double"}, "Bin": {"type": "blob"}, "Bool": {"type": "boolean"},
    "List": {"type": "list", "member": {"shape": "Out"}},
    "Map": {"type": "map", "key": {"shape": "Str"}, "value": {"shape": "Long"}},
    "Upper": {"type": "structure", "members": {"Message": {"shape": "Str"}}, "exception": true},
    "Lower": {"type": "structure", "members": {"message": {"shape": "Str"}}, "exception": true},
    "Bare": {"type": "structure", "members": {}, "exception": true}
  }
}`

func fakeModel(t *testing.T, name, service string) *model {
	t.Helper()
	svc, err := decodeValue([]byte(service))
	if err != nil {
		t.Fatal(err)
	}
	return &model{name: name, service: svc}
}

func newBridgeRenderer() *renderer {
	return &renderer{outShapes: []string{"{}"}, outIndex: map[string]int{}, outScalar: map[string]int{}}
}

// TestBridge_RendersOutputShapesAndErrorMembers pins the bridge tables for a fake model.
func TestBridge_RendersOutputShapesAndErrorMembers(t *testing.T) {
	m := fakeModel(t, "fake", fakeBridgedService)
	r := newBridgeRenderer()
	outputs := map[string]map[string]int{}
	errs := map[string]map[string]string{}
	for _, op := range []string{"Describe", "Delete"} {
		if err := r.bridge(m, m.service.get("operations").get(op), "fake", op, outputs, errs); err != nil {
			t.Fatal(err)
		}
	}
	if got := outputs["fake"]; got["Describe"] != 1 || got["Delete"] != 0 {
		t.Errorf("outputs %v: Describe is shape 1 and Delete, with no output, is Unit", got)
	}
	if got := errs["fake"]; len(got) != 2 || got["Upper"] != "Message" || got["Lower"] != "message" {
		t.Errorf("error members %v: a shape with no message member is left to the default", got)
	}
	var b bytes.Buffer
	renderBridge(&b, r.outShapes, outputs, errs)
	gen := strings.Join(strings.Fields(b.String()), " ")
	for _, want := range []string{
		`"fake": { "Delete": 0, "Describe": 1, },`,
		`/* 1 */ {Kind: wireStructure, Members: []wireOutputMember{{Name: "Zed", Shape: 2}, {Name: "When", Shape: 3}, ` +
			`{Name: "Count", Shape: 4}, {Name: "Ratio", Shape: 5}, {Name: "Data", Shape: 6}, {Name: "On", Shape: 7}, ` +
			`{Name: "Items", Shape: 8}, {Name: "Tags", Shape: 9}, {Name: "Next", Shape: 1}, {Name: "Other", Shape: 2}}}`,
		`/* 2 */ {Kind: wireString}`,
		`/* 3 */ {Kind: wireTimestamp}`,
		`/* 4 */ {Kind: wireInteger}`,
		`/* 5 */ {Kind: wireFloat}`,
		`/* 6 */ {Kind: wireBlob}`,
		`/* 7 */ {Kind: wireBoolean}`,
		`/* 8 */ {Kind: wireList, Member: 1}`,
		`/* 9 */ {Kind: wireMap, Member: 4}`,
		`"Lower": "message", "Upper": "Message",`,
	} {
		if !strings.Contains(gen, want) {
			t.Errorf("bridge tables lack %s:\n%s", want, b.String())
		}
	}
	if strings.Contains(gen, "/* 10 */") {
		t.Error("two string shapes rendered two entries; a scalar is its kind alone")
	}
}

// TestBridge_Refusals covers the shapes and pairings render will not bridge.
func TestBridge_Refusals(t *testing.T) {
	for name, svc := range map[string]string{
		"a serialized name": `{"operations": {"Op": {"output": {"shape": "Out"}}}, "shapes": {
			"Out": {"type": "structure", "members": {"A": {"shape": "S", "locationName": "a"}}}, "S": {"type": "string"}}}`,
		"a header binding": `{"operations": {"Op": {"output": {"shape": "Out"}}}, "shapes": {
			"Out": {"type": "structure", "members": {"A": {"shape": "S", "location": "header"}}}, "S": {"type": "string"}}}`,
		"an unknown type": `{"operations": {"Op": {"output": {"shape": "Out"}}}, "shapes": {"Out": {"type": "document"}}}`,
		"a missing shape": `{"operations": {"Op": {"output": {"shape": "Out"}}}, "shapes": {}}`,
		"a missing member shape": `{"operations": {"Op": {"output": {"shape": "Out"}}}, "shapes": {
			"Out": {"type": "structure", "members": {"A": {"shape": "Gone"}}}}}`,
		"a missing list element": `{"operations": {"Op": {"output": {"shape": "Out"}}}, "shapes": {
			"Out": {"type": "list", "member": {"shape": "Gone"}}}}`,
	} {
		m := fakeModel(t, "fake", svc)
		err := newBridgeRenderer().bridge(m, m.service.get("operations").get("Op"), "fake", "Op",
			map[string]map[string]int{}, map[string]map[string]string{})
		if err == nil {
			t.Errorf("%s was bridged", name)
		}
	}

	cbor := fakeModel(t, "codebuild", `{"metadata": {"protocols": ["smithy-rpc-v2-cbor", "json"]}}`)
	json := fakeModel(t, "acm", `{"metadata": {"protocol": "json"}}`)
	saved := pluginModels
	defer func() { pluginModels = saved }()
	for name, tc := range map[string]struct {
		pm   pluginModel
		m    *model
		fail bool
	}{
		"a CBOR model with no mode": {pluginModel{plugin: "p", models: []string{"codebuild"}}, cbor, true},
		"a mode with no CBOR model": {pluginModel{plugin: "p", models: []string{"acm"}, rpcv2: rpcv2Bridged}, json, true},
		"an unknown mode":           {pluginModel{plugin: "p", models: []string{"codebuild"}, rpcv2: "sideways"}, cbor, true},
		"a bridged CBOR model":      {pluginModel{plugin: "p", models: []string{"codebuild"}, rpcv2: rpcv2Bridged}, cbor, false},
		"a JSON model":              {pluginModel{plugin: "p", models: []string{"acm"}}, json, false},
		"a model not vendored":      {pluginModel{plugin: "p", models: []string{"absent"}, rpcv2: rpcv2Native}, json, false},
	} {
		pluginModels = []pluginModel{tc.pm}
		snap := &snapshot{models: map[string]*model{tc.m.name: tc.m}}
		if err := checkRPCv2(snap); (err != nil) != tc.fail {
			t.Errorf("%s: checkRPCv2 = %v, want failure %v", name, err, tc.fail)
		}
	}
}
