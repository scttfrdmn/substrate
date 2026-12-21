package emulator_test

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"encoding/xml"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Output-side conformance against the vendored botocore models (#1776).
//
// The generated tables in wire_model_gen.go hold request shapes only, so nothing there says what
// an SDK expects a response element to be called. These helpers read the vendored snapshot under
// emulator/wiremodel directly and check an XML response (the EC2 and Query protocols) against an
// operation's output shape, the way botocore's parser walks it: each element is named by its
// member's locationName, else the member's own name, and a list's entries by its member's
// locationName. An element no member is serialized as is one an SDK drops without a word: the
// Instance shape serializes PublicIpAddress as ipAddress, and an instance's address rendered under
// any other name reaches no caller.

// wireTB is the part of [testing.TB] the checks report through, so a test can run one against a
// [wireProbe] to prove it refuses what it should.
type wireTB interface {
	Helper()
	Errorf(format string, args ...any)
	FailNow()
}

// wireProbe is a [wireTB] that records whether a check failed instead of failing the test.
type wireProbe struct{ failed bool }

// Helper implements [wireTB].
func (p *wireProbe) Helper() {}

// Errorf implements [wireTB].
func (p *wireProbe) Errorf(string, ...any) { p.failed = true }

// FailNow implements [wireTB].
func (p *wireProbe) FailNow() { p.failed = true }

// wireOutputModel is the part of one vendored botocore model the output checks read.
type wireOutputModel struct {
	Operations map[string]struct {
		Output *struct {
			Shape string `json:"shape"`
		} `json:"output"`
	} `json:"operations"`
	Shapes map[string]wireOutputShape `json:"shapes"`
}

// wireOutputShape is one botocore shape.
type wireOutputShape struct {
	Type      string                   `json:"type"`
	Members   map[string]wireOutputRef `json:"members"`
	Member    *wireOutputRef           `json:"member"`
	Flattened bool                     `json:"flattened"`
}

// wireOutputRef is a member, or a list's element.
type wireOutputRef struct {
	Shape        string `json:"shape"`
	LocationName string `json:"locationName"`
}

// loadWireOutputModel reads the vendored model named file ("ec2" for wiremodel/ec2.json.gz).
func loadWireOutputModel(t *testing.T, file string) *wireOutputModel {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("wiremodel", file+".json.gz"))
	require.NoError(t, err)
	zr, err := gzip.NewReader(bytes.NewReader(raw))
	require.NoError(t, err)
	data, err := io.ReadAll(zr)
	require.NoError(t, err)
	var doc struct {
		Service wireOutputModel `json:"service"`
	}
	require.NoError(t, json.Unmarshal(data, &doc))
	require.NotEmpty(t, doc.Service.Shapes, "the vendored %s model holds no shapes", file)
	return &doc.Service
}

// member returns the name and reference of shape's member serialized as element, reporting
// whether there is one.
func (m *wireOutputModel) member(shape, element string) (string, wireOutputRef, bool) {
	for name, ref := range m.Shapes[shape].Members {
		wire := ref.LocationName
		if wire == "" {
			wire = name
		}
		if wire == element {
			return name, ref, true
		}
	}
	return "", wireOutputRef{}, false
}

// listEntry returns the element name a list shape serializes each entry as.
func (m *wireOutputModel) listEntry(shape string) string {
	if ref := m.Shapes[shape].Member; ref != nil && ref.LocationName != "" {
		return ref.LocationName
	}
	return "member"
}

// xmlTreeNode is one element of a parsed response.
type xmlTreeNode struct {
	name     string
	text     string
	children []*xmlTreeNode
}

// parseXMLTreeForTest parses body into its root element.
func parseXMLTreeForTest(t wireTB, body []byte) *xmlTreeNode {
	t.Helper()
	dec := xml.NewDecoder(bytes.NewReader(body))
	var stack []*xmlTreeNode
	var root *xmlTreeNode
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		switch tok := tok.(type) {
		case xml.StartElement:
			n := &xmlTreeNode{name: tok.Name.Local}
			if len(stack) > 0 {
				parent := stack[len(stack)-1]
				parent.children = append(parent.children, n)
			} else {
				root = n
			}
			stack = append(stack, n)
		case xml.EndElement:
			stack = stack[:len(stack)-1]
		case xml.CharData:
			if len(stack) > 0 {
				stack[len(stack)-1].text += string(tok)
			}
		}
	}
	require.NotNil(t, root, "the response has no root element")
	return root
}

// assertXMLConformsToOutput walks an EC2 or Query response body against operation's output shape
// and fails the test for every element the shape does not serialize, every list entry under the
// wrong name, and every scalar an SDK could not decode as its type. It returns the members it
// saw, as "Shape.Member", so a caller can assert that the members it populated were rendered.
//
// The root's requestId is allowed beside the output members: botocore reads it as response
// metadata rather than as a member.
func assertXMLConformsToOutput(t wireTB, m *wireOutputModel, operation string, body []byte) map[string]bool {
	t.Helper()
	op, ok := m.Operations[operation]
	require.True(t, ok, "the model has no operation %s", operation)
	require.NotNil(t, op.Output, "%s has no output shape", operation)
	root := parseXMLTreeForTest(t, body)
	seen := map[string]bool{}
	w := xmlShapeWalker{t: t, m: m, seen: seen}
	for _, child := range root.children {
		if child.name == "requestId" {
			continue
		}
		w.member(op.Output.Shape, child, operation)
	}
	return seen
}

// xmlShapeWalker walks a parsed response against the model.
type xmlShapeWalker struct {
	t    wireTB
	m    *wireOutputModel
	seen map[string]bool
}

// member checks one element under a structure.
func (w xmlShapeWalker) member(shape string, n *xmlTreeNode, path string) {
	w.t.Helper()
	path += "/" + n.name
	name, ref, ok := w.m.member(shape, n.name)
	if !ok {
		w.t.Errorf("%s: <%s> is not a member of %s, so an SDK drops it", path, n.name, shape)
		return
	}
	w.seen[shape+"."+name] = true
	w.value(ref.Shape, n, path)
}

// value checks an element against the shape it is serialized as.
func (w xmlShapeWalker) value(shape string, n *xmlTreeNode, path string) {
	w.t.Helper()
	sh, ok := w.m.Shapes[shape]
	if !ok {
		w.t.Errorf("%s: the model has no shape %s", path, shape)
		return
	}
	if sh.Type == "structure" || sh.Type == "list" {
		if text := strings.TrimSpace(n.text); text != "" {
			w.t.Errorf("%s: %s is a %s, but the element carries the text %q", path, shape, sh.Type, text)
		}
	}
	switch sh.Type {
	case "structure":
		for _, child := range n.children {
			w.member(shape, child, path)
		}
	case "list":
		entry := w.m.listEntry(shape)
		for _, child := range n.children {
			if child.name != entry {
				w.t.Errorf("%s: a %s entry must be <%s>, not <%s>", path, shape, entry, child.name)
				continue
			}
			w.value(sh.Member.Shape, child, path+"/"+entry)
		}
	default:
		if len(n.children) > 0 {
			w.t.Errorf("%s: %s is a %s, but the element has children", path, shape, sh.Type)
			return
		}
		w.scalar(sh.Type, strings.TrimSpace(n.text), path)
	}
}

// scalar checks that text decodes as a scalar of type typ, as botocore's parser decodes it.
func (w xmlShapeWalker) scalar(typ, text, path string) {
	w.t.Helper()
	var err error
	switch typ {
	case "boolean":
		if text != "true" && text != "false" {
			w.t.Errorf("%s: boolean %q is neither true nor false", path, text)
		}
	case "integer", "long":
		_, err = strconv.ParseInt(text, 10, 64)
	case "double", "float":
		_, err = strconv.ParseFloat(text, 64)
	case "timestamp":
		if _, err = time.Parse(time.RFC3339Nano, text); err != nil {
			_, err = time.Parse("2006-01-02T15:04:05.000Z", text)
		}
	}
	if err != nil {
		w.t.Errorf("%s: %q does not decode as a %s: %v", path, text, typ, err)
	}
}

// assertGoTypeConformsToShape checks, field by field, that every XML element a response type can
// render is a member of shape, recursing into the members' own shapes. It covers what one
// rendering leaves unpopulated: a field that is empty in every fixture still has its element name
// checked.
//
// sharedAbsent names, per shape, the elements a type shared with another shape renders only for
// the other one, which the dynamic walk then proves absent: one interface type renders both
// NetworkInterface and InstanceNetworkInterface, for instance. A type with its own MarshalXML is
// skipped, since its tags do not say what it renders; the dynamic walk covers it.
func assertGoTypeConformsToShape(t wireTB, m *wireOutputModel, shape string, typ reflect.Type, sharedAbsent map[string][]string) {
	t.Helper()
	c := goShapeChecker{t: t, m: m, sharedAbsent: sharedAbsent}
	c.check(shape, typ, typ.Name())
}

// goShapeChecker walks a Go response type against the model.
type goShapeChecker struct {
	t            wireTB
	m            *wireOutputModel
	sharedAbsent map[string][]string
}

// check checks typ, rendered as shape.
func (c goShapeChecker) check(shape string, typ reflect.Type, path string) {
	c.t.Helper()
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	marshaler := reflect.TypeFor[xml.Marshaler]()
	if typ.Implements(marshaler) || reflect.PointerTo(typ).Implements(marshaler) {
		return
	}
	sh := c.m.Shapes[shape]
	switch sh.Type {
	case "structure":
		if typ.Kind() != reflect.Struct {
			c.t.Errorf("%s: %s is a structure, rendered from a %s", path, shape, typ.Kind())
			return
		}
		c.structure(shape, typ, path)
	case "list":
		// A list member reached without a "parent>item" tag path is a wrapper struct whose one
		// field holds the entries.
		if typ.Kind() != reflect.Struct || typ.NumField() != 1 {
			c.t.Errorf("%s: %s is a list, rendered from a %s with no entry element", path, shape, typ)
			return
		}
		f := typ.Field(0)
		name, _ := xmlTagName(f)
		if entry := c.m.listEntry(shape); name != entry {
			c.t.Errorf("%s: a %s entry must be <%s>, not <%s>", path, shape, entry, name)
			return
		}
		if f.Type.Kind() != reflect.Slice {
			c.t.Errorf("%s.%s: the entries of %s are a %s, not a slice", path, f.Name, shape, f.Type.Kind())
			return
		}
		c.check(sh.Member.Shape, f.Type.Elem(), path+"."+f.Name)
	default:
		switch typ.Kind() {
		case reflect.Struct, reflect.Slice, reflect.Map:
			c.t.Errorf("%s: %s is a %s, rendered from a %s", path, shape, sh.Type, typ.Kind())
		}
	}
}

// structure checks each field of a struct rendered as a structure shape.
func (c goShapeChecker) structure(shape string, typ reflect.Type, path string) {
	c.t.Helper()
	for i := range typ.NumField() {
		f := typ.Field(i)
		name, ok := xmlTagName(f)
		if !ok {
			continue
		}
		fieldPath := path + "." + f.Name
		segments := strings.Split(name, ">")
		member, ref, found := c.m.member(shape, segments[0])
		if !found {
			if !c.absentShared(shape, segments[0]) {
				c.t.Errorf("%s: <%s> is not a member of %s, so an SDK drops it", fieldPath, segments[0], shape)
			}
			continue
		}
		switch len(segments) {
		case 1:
			c.check(ref.Shape, f.Type, fieldPath)
		case 2:
			list := c.m.Shapes[ref.Shape]
			if list.Type != "list" {
				c.t.Errorf("%s: %s.%s is a %s, rendered as a list of <%s>", fieldPath, shape, member, list.Type, segments[1])
				continue
			}
			if entry := c.m.listEntry(ref.Shape); segments[1] != entry {
				c.t.Errorf("%s: a %s entry must be <%s>, not <%s>", fieldPath, ref.Shape, entry, segments[1])
				continue
			}
			elem := f.Type
			if elem.Kind() != reflect.Slice {
				c.t.Errorf("%s: a %q path renders a %s, not a slice", fieldPath, name, elem.Kind())
				continue
			}
			c.check(list.Member.Shape, elem.Elem(), fieldPath)
		default:
			c.t.Errorf("%s: the tag path %q is deeper than any shape here", fieldPath, name)
		}
	}
}

// absentShared reports whether sharedAbsent lists element for shape.
func (c goShapeChecker) absentShared(shape, element string) bool {
	for _, name := range c.sharedAbsent[shape] {
		if name == element {
			return true
		}
	}
	return false
}

// xmlTagName returns the element name a struct field renders as, reporting false for a field that
// renders no element of its own: an XMLName, an attribute, character data, or one tagged "-".
func xmlTagName(f reflect.StructField) (string, bool) {
	if f.Name == "XMLName" || !f.IsExported() {
		return "", false
	}
	tag, hasTag := f.Tag.Lookup("xml")
	if !hasTag {
		return f.Name, true
	}
	name, opts, _ := strings.Cut(tag, ",")
	if name == "-" {
		return "", false
	}
	for _, opt := range strings.Split(opts, ",") {
		switch opt {
		case "attr", "chardata", "innerxml", "comment", "any":
			return "", false
		}
	}
	if name == "" {
		return f.Name, true
	}
	return name, true
}
