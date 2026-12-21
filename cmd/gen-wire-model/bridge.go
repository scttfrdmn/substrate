package main

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
)

// The tables the emulator's RPC v2 CBOR bridge reads (#1733).
//
// A bridged plugin speaks awsJson1_1 only. The bridge turns a CBOR request into the JSON one the
// plugin reads, and the plugin's JSON answer back into CBOR. The second direction needs the model:
// JSON writes a timestamp, an integer and a double alike as a number and a blob as a string, while
// CBOR gives each its own major type and a typed client refuses the wrong one. So for each bridged
// operation render emits the output shape's members in model order with their kinds, recursively,
// and for each modeled error the member its message travels in, which the models spell both
// "Message" and "message".

// checkRPCv2 refuses a plugin whose rpcv2 mode disagrees with its vendored models: a model that
// declares smithy-rpc-v2-cbor needs a mode, and a mode needs a model that declares it.
func checkRPCv2(snap *snapshot) error {
	for _, pm := range pluginModels {
		switch pm.rpcv2 {
		case "", rpcv2Bridged, rpcv2Native:
		default:
			return fmt.Errorf("%s: rpcv2 mode %q is neither %q nor %q", pm.plugin, pm.rpcv2, rpcv2Bridged, rpcv2Native)
		}
		for _, name := range pm.models {
			m := snap.models[name]
			if m == nil {
				continue
			}
			declares := slices.Contains(m.service.get("metadata").get("protocols").strings(), smithyRPCv2CBOR)
			switch {
			case declares && pm.rpcv2 == "":
				return fmt.Errorf("%s: model %s declares %s, which aws-sdk-go-v2 prefers; set rpcv2 in "+
					"cmd/gen-wire-model/plugins.go to %q (the plugin speaks JSON) or %q (it renders CBOR itself)",
					pm.plugin, name, smithyRPCv2CBOR, rpcv2Bridged, rpcv2Native)
			case !declares && pm.rpcv2 != "":
				return fmt.Errorf("%s: rpcv2 is %q, but model %s does not declare %s", pm.plugin, pm.rpcv2, name, smithyRPCv2CBOR)
			}
		}
	}
	return nil
}

// bridge records a bridged operation's output shape and the message members of its errors.
func (r *renderer) bridge(m *model, def *value, plugin, op string, outputs map[string]map[string]int,
	errorMembers map[string]map[string]string) error {
	out := 0
	if name := def.get("output").get("shape").str(); name != "" {
		idx, err := r.outputShape(m, name)
		if err != nil {
			return err
		}
		out = idx
	}
	if outputs[plugin] == nil {
		outputs[plugin] = map[string]int{}
	}
	outputs[plugin][op] = out
	for _, e := range def.get("errors").elems() {
		name := e.get("shape").str()
		members := m.service.get("shapes").get(name).get("members")
		for _, spelling := range []string{"Message", "message"} {
			if members.get(spelling) != nil {
				if errorMembers[plugin] == nil {
					errorMembers[plugin] = map[string]string{}
				}
				errorMembers[plugin][name] = spelling
				break
			}
		}
	}
	return nil
}

// outputShape returns the bridge-table index of a model's output shape, rendering it on first use.
// A scalar's literal is its kind alone, so scalars of one kind share an entry.
func (r *renderer) outputShape(m *model, name string) (int, error) {
	key := m.name + "#" + name
	if idx, ok := r.outIndex[key]; ok {
		return idx, nil
	}
	sh := m.service.get("shapes").get(name)
	if sh == nil {
		return 0, fmt.Errorf("%s: shape %s is not in the snapshot", m.name, name)
	}
	typ := sh.get("type").str()
	kind, ok := kindConst[typ]
	if !ok {
		return 0, fmt.Errorf("%s: shape %s has type %q; add it to kindConst and to emulator/wire_model.go", m.name, name, typ)
	}
	switch typ {
	case "structure", "list", "map":
	default:
		lit := "{Kind: " + kind + "}"
		idx, ok := r.outScalar[lit]
		if !ok {
			idx = len(r.outShapes)
			r.outShapes = append(r.outShapes, lit)
			r.outScalar[lit] = idx
		}
		r.outIndex[key] = idx
		return idx, nil
	}

	idx := len(r.outShapes)
	r.outIndex[key] = idx
	r.outShapes = append(r.outShapes, "") // reserved, so a recursive reference finds the index
	parts := []string{"Kind: " + kind}
	if typ == "structure" {
		var members []string
		for _, mem := range sh.get("members").members() {
			// The bridge reads the plugin's JSON, and writes CBOR, by member name: awsJson1_1
			// and rpcv2Cbor both key a structure's members that way. A serialized name of its
			// own would need the bridge to learn it.
			if ln := mem.val.get("locationName").str(); ln != "" {
				return 0, fmt.Errorf("%s: %s.%s has locationName %q, which the RPC v2 CBOR bridge does not read",
					m.name, name, mem.key, ln)
			}
			if loc := mem.val.get("location").str(); loc != "" {
				return 0, fmt.Errorf("%s: %s.%s is bound to %q, which the RPC v2 CBOR bridge does not read",
					m.name, name, mem.key, loc)
			}
			t, err := r.outputShape(m, mem.val.get("shape").str())
			if err != nil {
				return 0, err
			}
			members = append(members, fmt.Sprintf("{Name: %q, Shape: %d}", mem.key, t))
		}
		if len(members) > 0 {
			parts = append(parts, "Members: []wireOutputMember{"+strings.Join(members, ", ")+"}")
		}
	} else {
		// A list's element, or a map's value; a map's key is always a string.
		ref := "member"
		if typ == "map" {
			ref = "value"
		}
		t, err := r.outputShape(m, sh.get(ref).get("shape").str())
		if err != nil {
			return 0, err
		}
		parts = append(parts, fmt.Sprintf("Member: %d", t))
	}
	r.outShapes[idx] = "{" + strings.Join(parts, ", ") + "}"
	return idx, nil
}

// renderBridge writes the bridge's three tables.
func renderBridge(b *bytes.Buffer, shapes []string, outputs map[string]map[string]int, errorMembers map[string]map[string]string) {
	b.WriteString("// wireOutputOperations maps each plugin served through the RPC v2 CBOR bridge, and each of its\n" +
		"// routed operations, to the operation's output shape in [wireOutputShapes]. Zero is a\n" +
		"// smithy.api#Unit output. A plugin is bridged exactly when it is a key here.\n")
	b.WriteString("var wireOutputOperations = map[string]map[string]int{ //nolint:gochecknoglobals // generated immutable table\n")
	for _, plugin := range sortedKeys(outputs) {
		fmt.Fprintf(b, "\t%q: {\n", plugin)
		for _, op := range sortedKeys(outputs[plugin]) {
			fmt.Fprintf(b, "\t\t%q: %d,\n", op, outputs[plugin][op])
		}
		b.WriteString("\t},\n")
	}
	b.WriteString("}\n\n")

	b.WriteString("// wireOutputShapes holds every shape a bridged operation's output reaches, indexed by\n" +
		"// [wireOutputMember.Shape]. Index 0 is no shape.\n")
	b.WriteString("var wireOutputShapes = []wireOutputShape{ //nolint:gochecknoglobals // generated immutable table\n")
	for i, s := range shapes {
		fmt.Fprintf(b, "\t/* %d */ %s,\n", i, s)
	}
	b.WriteString("}\n\n")

	b.WriteString("// wireErrorMessageMembers maps a bridged plugin's modeled error shape to the member its\n" +
		"// message travels in. A shape the table does not name uses \"message\".\n")
	b.WriteString("var wireErrorMessageMembers = map[string]map[string]string{ //nolint:gochecknoglobals // generated immutable table\n")
	for _, plugin := range sortedKeys(errorMembers) {
		fmt.Fprintf(b, "\t%q: {\n", plugin)
		for _, shape := range sortedKeys(errorMembers[plugin]) {
			fmt.Fprintf(b, "\t\t%q: %q,\n", shape, errorMembers[plugin][shape])
		}
		b.WriteString("\t},\n")
	}
	b.WriteString("}\n")
}
