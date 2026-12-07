package tacklr

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/model"
)

type ToolPermission uint8

const (
	ReadPermission ToolPermission = 1 << iota
	WritePermission
	ExecutePermission
)

// ToolAccess is an immutable permission bitmask. Zero allows nothing.
type ToolAccess uint8

const (
	ToolReadAccess        ToolAccess = ToolAccess(ReadPermission)
	ToolWriteAccess       ToolAccess = ToolAccess(WritePermission)
	ToolReadWriteAccess   ToolAccess = ToolAccess(ReadPermission | WritePermission)
	ToolExecuteAccess     ToolAccess = ToolAccess(ExecutePermission)
	ToolReadExecuteAccess ToolAccess = ToolAccess(ReadPermission | ExecutePermission)
	ToolFullAccess        ToolAccess = ToolAccess(ReadPermission | WritePermission | ExecutePermission)
)

// Allows reports whether a includes p.
func (a ToolAccess) Allows(p ToolPermission) bool { return a&ToolAccess(p) != 0 }

// Tool is a registered harness tool. Construct with NewTool.
type Tool struct {
	displayName string
	name        string
	description string
	namespace   string
	category    message.ToolCategory
	access      ToolAccess
	timeout     time.Duration
	// alone is true for a tool whose calls run alone in their reply's
	// round (ToolConfig.AllowParallel false).
	alone      bool
	middleware []Middleware
	handler    func(ctx context.Context, args json.RawMessage, cc *CallContext) (string, error)
	parameters map[string]any
	// strict is whether parameters is a strict schema (schemaOf), which a
	// provider may enforce.
	strict bool
	// builtin is the built-in group of a built-in tool; empty for any
	// other.
	builtin string
}

// Name is the tool's name, without its namespace.
func (t *Tool) Name() string { return t.name }

// With is a copy of t whose calls also run m, after its own middleware:
// a host attaches middleware to a tool another package built. t is not
// changed.
func (t *Tool) With(m ...Middleware) *Tool {
	c := *t
	c.middleware = slices.Concat(t.middleware, m)
	return &c
}

// qualifiedName is the name the model calls the tool by: namespace__name
// for a namespaced tool, else its name.
func (t *Tool) qualifiedName() string {
	return message.QualifiedName(t.namespace, t.name)
}

// def is the tool as a model request offers it: strict when NewTool made
// it a strict schema (schemaOf); an MCP server's schema is its own, and
// never strict.
func (t *Tool) def() model.ToolDef {
	return model.ToolDef{Name: t.qualifiedName(), Description: t.description, Parameters: t.parameters, Strict: t.strict}
}

type ToolConfig struct {
	Name        string
	Description string
	// DisplayName is the call's title for clients: {param} takes the
	// call's top-level string argument param. Empty is Name.
	DisplayName string
	Namespace   string
	Category    message.ToolCategory
	Access      ToolAccess
	// Timeout bounds each call (zero: none): the handler's context ends at
	// it, and once the handler returned, the call fails for the model to
	// retry with a smaller request.
	Timeout time.Duration
	// AllowParallel is whether the tool's calls may run with other calls
	// of the same reply. Nil means true. A call to a tool that does not
	// allow it, in a reply with more than one call, fails without running,
	// for the model to make it alone.
	AllowParallel *bool
	// Middleware decides what the harness does with each call: run it,
	// ask its user first, or deny it, and what its result is (see
	// Middleware). None: each call runs its handler.
	Middleware []Middleware

	// Handler is a Go function. Close over clients in the constructor that
	// calls NewTool. It takes, in order and each optional, a
	// context.Context, an args struct (or a pointer to one) and a
	// *CallContext, and returns (T, error): a string result as it is, any
	// other as JSON.
	Handler any
}

var (
	timeType        = reflect.TypeFor[time.Time]()
	callContextType = reflect.TypeFor[*CallContext]()
	ctxType         = reflect.TypeFor[context.Context]()
)

// NewTool builds the tool cfg configures. A config without a name, or
// whose Handler is not a function of the shape ToolConfig.Handler names,
// panics: it is a programming error.
func NewTool(cfg ToolConfig) *Tool {
	if cfg.Name == "" {
		panic("tool name is required")
	}
	fnType := reflect.TypeOf(cfg.Handler)
	if fnType == nil || fnType.Kind() != reflect.Func {
		panic(fmt.Sprintf("tool %q: handler must be a function", cfg.Name))
	}
	if fnType.NumOut() != 2 || !fnType.Out(1).Implements(reflect.TypeFor[error]()) {
		panic(fmt.Sprintf("tool %q: handler must return (T, error)", cfg.Name))
	}
	in := make([]reflect.Type, fnType.NumIn())
	for i := range in {
		in[i] = fnType.In(i)
	}
	hasCtx := len(in) > 0 && in[0].Implements(ctxType)
	if hasCtx {
		in = in[1:]
	}
	var argsType reflect.Type
	argsIsPtr := false
	if len(in) > 0 && in[0] != callContextType {
		argsType, argsIsPtr = in[0], in[0].Kind() == reflect.Pointer
		if argsIsPtr {
			argsType = argsType.Elem()
		}
		if argsType.Kind() != reflect.Struct {
			panic(fmt.Sprintf("tool %q: handler parameter must be a struct or *CallContext, got %v", cfg.Name, in[0]))
		}
		in = in[1:]
	}
	hasCC := len(in) > 0
	switch {
	case len(in) > 1:
		panic(fmt.Sprintf("tool %q: handler has too many parameters (%d)", cfg.Name, fnType.NumIn()))
	case hasCC && in[0] != callContextType:
		panic(fmt.Sprintf("tool %q: unexpected parameter type %v (want *CallContext)", cfg.Name, in[0]))
	}

	t := &Tool{
		name:        cfg.Name,
		displayName: cfg.DisplayName,
		description: cfg.Description,
		namespace:   cfg.Namespace,
		category:    cfg.Category,
		access:      cfg.Access,
		timeout:     cfg.Timeout,
		alone:       cfg.AllowParallel != nil && !*cfg.AllowParallel,
		middleware:  slices.Clone(cfg.Middleware),
		parameters:  map[string]any{"type": "object", "properties": map[string]any{}, "additionalProperties": false, "required": []string{}},
		strict:      true,
	}
	if argsType != nil {
		t.parameters, t.strict = schemaOf(argsType, 0)
	}
	handler := reflect.ValueOf(cfg.Handler)
	t.handler = func(ctx context.Context, args json.RawMessage, cc *CallContext) (string, error) {
		var callArgs []reflect.Value
		if hasCtx {
			callArgs = append(callArgs, reflect.ValueOf(ctx))
		}
		if argsType != nil {
			arg := reflect.New(argsType)
			if len(args) > 0 {
				if err := json.Unmarshal(args, arg.Interface()); err != nil {
					return "", badArguments(err)
				}
			}
			if !argsIsPtr {
				arg = arg.Elem()
			}
			callArgs = append(callArgs, arg)
		}
		if hasCC {
			callArgs = append(callArgs, reflect.ValueOf(cc))
		}
		results := handler.Call(callArgs)
		if err, _ := results[1].Interface().(error); err != nil {
			return "", err
		}
		if results[0].Kind() == reflect.String {
			return results[0].String(), nil
		}
		b, err := json.Marshal(results[0].Interface())
		if err != nil {
			return "", fmt.Errorf("the result cannot be encoded as JSON: %w", err)
		}
		return string(b), nil
	}
	return t
}

// badArguments is the correction of arguments that do not decode as the
// tool's.
func badArguments(err error) error {
	return Correctionf(ErrInvalid, "the arguments do not fit the tool's schema (%v). Check the schema and retry with a JSON object", err)
}

// titleParam matches a {param} placeholder of a DisplayName.
var titleParam = regexp.MustCompile(`\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// title is the title of a call of t with args, for clients: its
// DisplayName with each {param} filled from args' top-level string
// arguments (empty when there is none), else its qualified name.
func (t *Tool) title(args string) string {
	if t.displayName == "" {
		return t.qualifiedName()
	}
	var values map[string]any
	_ = json.Unmarshal([]byte(args), &values)
	return titleParam.ReplaceAllStringFunc(t.displayName, func(m string) string {
		s, _ := values[m[1:len(m)-1]].(string)
		return s
	})
}

// schemaOf is the JSON Schema of rt, as encoding/json gives it, and
// whether it is strict: every object's properties all required and no
// other property allowed, which a provider's strict mode enforces. A
// struct's fields are all required, a pointer or omitempty one nullable
// (T|null); an embedded struct is flattened, a time is a string and a
// []byte a base64 string. A field's desc and enum tags give its
// description and its choices (enum); json:"-" leaves it out. A map, an
// object of its values, and an interface, any value, have no strict
// schema. A type nested past depth 10 is a string.
func schemaOf(rt reflect.Type, depth int) (map[string]any, bool) {
	for rt.Kind() == reflect.Pointer {
		rt = rt.Elem()
	}
	switch {
	case depth > 10 || rt == timeType:
		return map[string]any{"type": "string"}, true
	case rt.Kind() == reflect.Slice && rt.Elem().Kind() == reflect.Uint8:
		return map[string]any{"type": "string", "contentEncoding": "base64"}, true
	case rt.Kind() == reflect.Slice || rt.Kind() == reflect.Array:
		items, strict := schemaOf(rt.Elem(), depth+1)
		return map[string]any{"type": "array", "items": items}, strict
	case rt.Kind() == reflect.Map:
		values, _ := schemaOf(rt.Elem(), depth+1)
		return map[string]any{"type": "object", "additionalProperties": values}, false
	case rt.Kind() == reflect.Interface:
		return map[string]any{}, false
	case rt.Kind() != reflect.Struct:
		return map[string]any{"type": jsonType(rt.Kind())}, true
	}
	properties, required, strict := map[string]any{}, []string{}, true
	for _, f := range reflect.VisibleFields(rt) {
		tag := f.Tag.Get("json")
		name, opts, _ := strings.Cut(tag, ",")
		if !f.IsExported() || tag == "-" || f.Anonymous && name == "" && f.Type.Kind() == reflect.Struct {
			continue
		}
		if name == "" {
			name = f.Name
		}
		schema, ok := schemaOf(f.Type, depth+1)
		strict = strict && ok
		if desc := f.Tag.Get("desc"); desc != "" {
			schema["description"] = desc
		}
		if typ, ok := schema["type"]; ok && (f.Type.Kind() == reflect.Pointer || slices.Contains(strings.Split(opts, ","), "omitempty")) {
			schema["type"] = []any{typ, "null"}
		}
		if values := f.Tag.Get("enum"); values != "" {
			enum(schema, strings.Split(values, ","))
		}
		properties[name] = schema
		required = append(required, name)
	}
	return map[string]any{"type": "object", "properties": properties, "additionalProperties": false, "required": required}, strict
}

// enum makes schema one of values, and of null too when schema is
// nullable, so the choices fit its type.
func enum(schema map[string]any, values []string) {
	choices := make([]any, 0, len(values)+1)
	for _, v := range values {
		choices = append(choices, v)
	}
	if types, ok := schema["type"].([]any); ok && slices.Contains(types, any("null")) {
		choices = append(choices, nil)
	}
	schema["enum"] = choices
}

// jsonType is the JSON type of a Go kind; any kind JSON has no number or
// boolean for is a string.
func jsonType(k reflect.Kind) string {
	switch k {
	case reflect.Bool:
		return "boolean"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return "integer"
	case reflect.Float32, reflect.Float64:
		return "number"
	}
	return "string"
}
