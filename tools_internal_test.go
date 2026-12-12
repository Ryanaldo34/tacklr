package tacklr

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"
)

// schema is a JSON schema as a model gets it.
type schema struct {
	Type                 any               `json:"type"`
	Description          string            `json:"description"`
	Enum                 []any             `json:"enum"`
	Properties           map[string]schema `json:"properties"`
	Required             []string          `json:"required"`
	Items                *schema           `json:"items"`
	AdditionalProperties any               `json:"additionalProperties"`
	ContentEncoding      string            `json:"contentEncoding"`
}

// TestNewTool_describesItsArgumentsAsASchema: a tool is offered by its
// qualified name with the names of its accesses, and its arguments' schema names each field with its
// type, description and enum, lists every field as required, makes an
// optional field nullable, its enum too, flattens an embedded struct,
// treats a time as a string and bytes as base64, and stops a recursive
// type at a fixed depth. A schema with a map or an interface is not
// strict; one without is, and so is a tool without arguments, which
// takes an empty object.
func TestNewTool_describesItsArgumentsAsASchema(t *testing.T) {
	t.Parallel()
	type Inner struct {
		Value string `json:"value"`
	}
	type node struct {
		Weight   float64 `json:"weight"`
		Children []node  `json:"children"`
	}
	type args struct {
		Inner
		Field    string  `json:"field_name" desc:"A field" enum:"a,b,c"`
		Optional *string `json:"optional,omitempty" enum:"x"`
		Skipped  string  `json:"-"`
		private  string  //nolint:unused
		Plain    bool
		Items    []string       `json:"items"`
		Lookup   map[string]int `json:"lookup"`
		When     time.Time      `json:"when"`
		Data     []byte         `json:"data"`
		Tree     node           `json:"tree"`
		Anything any            `json:"anything"`
	}
	get := NewTool(ToolConfig{Name: "get", Description: "Get it", Access: ToolReadAccess | ToolExecuteAccess, Handler: func(context.Context, args) (string, error) { return "", nil }}).def
	greet := NewTool(ToolConfig{Name: "greet", Namespace: "ado", Handler: func(context.Context) (string, error) { return "", nil }}).def
	tree := NewTool(ToolConfig{Name: "tree", Handler: func(context.Context, node) (string, error) { return "", nil }}).def
	asSchema := func(params map[string]any) schema {
		raw, _ := json.Marshal(params)
		var s schema
		if err := json.Unmarshal(raw, &s); err != nil {
			t.Fatal(err)
		}
		return s
	}

	p, empty := asSchema(get.Schema), asSchema(greet.Schema)

	if get.Name != "get" || get.Description != "Get it" || !slices.Equal(get.Access, []string{"read", "execute"}) || get.Strict || greet.Name != "greet" || greet.Namespace != "ado" || !greet.Strict || !tree.Strict {
		t.Fatalf("tools %+v, %+v and %+v, want get reading and executing, not strict, greet of ado and tree strict", get, greet, tree)
	}
	want := []string{"Plain", "anything", "data", "field_name", "items", "lookup", "optional", "tree", "value", "when"}
	if got := slices.Sorted(maps.Keys(p.Properties)); !slices.Equal(got, want) || !slices.Equal(slices.Sorted(slices.Values(p.Required)), want) || p.AdditionalProperties != false {
		t.Fatalf("properties %v, required %v, want %v for both", got, p.Required, want)
	}
	props := p.Properties
	if f := props["field_name"]; f.Type != "string" || f.Description != "A field" || fmt.Sprint(f.Enum) != "[a b c]" ||
		fmt.Sprint(props["optional"].Type) != "[string null]" || fmt.Sprint(props["optional"].Enum) != "[x <nil>]" || props["anything"].Type != nil || props["Plain"].Type != "boolean" || props["when"].Type != "string" ||
		props["data"].Type != "string" || props["data"].ContentEncoding != "base64" ||
		props["items"].Items.Type != "string" || props["lookup"].AdditionalProperties.(map[string]any)["type"] != "integer" ||
		props["tree"].Properties["weight"].Type != "number" {
		t.Fatalf("properties = %+v", props)
	}
	depth := 0
	for n := props["tree"]; n.Properties["children"].Items != nil && n.Properties["children"].Items.Type == "object"; n = *n.Properties["children"].Items {
		depth++
	}
	if depth == 0 || depth > 10 {
		t.Fatalf("recursive depth = %d, want nested objects that stop", depth)
	}
	if empty.Type != "object" || len(empty.Properties) != 0 {
		t.Fatalf("no arguments = %+v, want an empty object", empty)
	}
}
