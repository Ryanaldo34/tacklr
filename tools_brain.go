package tacklr

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/ryanaldo34/tacklr/message"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/brain"
)

// brainTools closes over the engine and the host's scope (the namespace
// ceiling and the principals). Each tool's ranked rest for more is the
// call's committed state.
type brainTools struct {
	engine    *brain.Engine
	host      brain.Scope
	sessionID string
}

type namespaceArg struct {
	Namespace []brain.Attr `json:"namespace,omitempty" desc:"Isolation attributes for this call. Extra attrs narrow the host SearchNamespace; host values cannot be changed."`
}

func (b brainTools) scope(call []brain.Attr) (brain.Scope, error) {
	for _, attr := range call {
		if strings.TrimSpace(attr.Name) == brain.SessionTailName {
			return brain.Scope{}, fmt.Errorf("%w: namespace attr %q is reserved", brain.ErrInvalid, brain.SessionTailName)
		}
	}
	scope := brain.Scope{Namespace: b.host.Namespace.Clone(), Principals: b.host.Principals}
	ns, err := scope.Namespace.Bind(call)
	if err != nil {
		return brain.Scope{}, err
	}
	scope.Namespace, scope.SessionID = ns, b.sessionID
	return scope, nil
}

// ref names an object by UUID or by an indexed file's virtual path.
func (b brainTools) ref(ctx context.Context, scope brain.Scope, idOrPath, field string) (uuid.UUID, error) {
	s := strings.TrimSpace(idOrPath)
	if s == "" {
		return uuid.Nil, fmt.Errorf("%s is required (a UUID or an indexed file path)", field)
	}
	if id, err := uuid.Parse(s); err == nil {
		return id, nil
	}
	if !path.IsAbs(s) {
		return uuid.Nil, fmt.Errorf("%s is neither a UUID nor a path: %q", field, s)
	}
	return b.engine.Resolve(ctx, scope, brain.Ref{Path: path.Clean(s)})
}

// page returns the next page of the tool's previous call when more is set,
// else runs call, and keeps the page's rest for the next more.
func (b brainTools) page(ctx context.Context, cc *CallContext, tool string, scope brain.Scope, more bool, limit int, call func() (brain.Page, error)) (string, error) {
	var page brain.Page
	var err error
	if more {
		rest := cc.rest(tool)
		if rest.Empty() {
			return "", fmt.Errorf("no more results; call %s again without more", tool)
		}
		page, err = b.engine.Next(ctx, scope, rest, limit)
	} else {
		page, err = call()
	}
	if err != nil {
		return "", err
	}
	cc.setRest(tool, page.Rest)
	return formatBrainJSON(page)
}

type searchArgs struct {
	namespaceArg
	Query   string         `json:"query,omitempty" desc:"What to find, in plain words. Put text in double quotes to match it exactly; a UUID returns that object. Omit it, with a kind or filters, to list those records newest first."`
	Kind    string         `json:"kind,omitempty" desc:"Optional kind of record to find."`
	Within  string         `json:"within,omitempty" desc:"Optional: UUID or indexed file path of one record (or one of its parts). Searches only that record's parts, for where in it the query matches."`
	Filters map[string]any `json:"filters,omitempty" desc:"Optional filters on the records: title, created_after, created_before, updated_after, updated_before, or a kind's fields. The facets of a result and open show the fields and values that exist."`
	Near    *nearArg       `json:"near,omitempty" desc:"Optional: search only the records linked to one record, up to depth links away."`
	Limit   int            `json:"limit,omitempty" desc:"Max results (default 10, max 50)."`
	More    bool           `json:"more,omitempty" desc:"Return the next page of the previous search instead of searching again."`
}

type nearArg struct {
	Ref       string   `json:"ref" desc:"UUID or indexed file path of the record to search around."`
	Relations []string `json:"relations,omitempty" desc:"Optional: follow only these relations. Omit for every relation."`
	Depth     int      `json:"depth,omitempty" desc:"Links to follow (default 1)."`
}

func (b brainTools) newSearchTool() *Tool {
	t := NewTool(ToolConfig{
		Name:        "search",
		DisplayName: "Search knowledge: {query}",
		Description: `Search saved records, indexed files, links between records, and earlier messages of this session. Call when you need facts for the task.

Returns one ranked list. Each result is an object (with evidence snippets when its parts matched, and vfs_path for a file) or a link whose note matched (with both ends). With within, each result is a part of that record with the snippet that matched. With near, the results are only records linked to that record: use it instead of a broad search to ask what a record's neighborhood says about something. Without a query, a kind or filters list the matching records, newest first. facets count the kinds and field values among the results: narrow a second search with them. more is true when another page exists. Fails on an unknown kind or filter, with the valid choices.`,
		Category: message.ToolCategorySearch,
		Access:   ToolReadAccess,
		Timeout:  30 * time.Second,
		Handler: func(ctx context.Context, args searchArgs, cc *CallContext) (string, error) {
			cc.EmitUpdate("Searching knowledge…")
			scope, err := b.scope(args.Namespace)
			if err != nil {
				return "", fmt.Errorf("search: %w", err)
			}
			filters, err := brain.DecodeFilter(args.Filters)
			if err != nil {
				return "", fmt.Errorf("search: %w", err)
			}
			out, err := b.page(ctx, cc, "search", scope, args.More, args.Limit, func() (brain.Page, error) {
				req := brain.SearchRequest{Query: args.Query, Kind: args.Kind, Filters: filters, Limit: args.Limit}
				if strings.TrimSpace(args.Within) != "" {
					if req.Within, err = b.ref(ctx, scope, args.Within, "within"); err != nil {
						return brain.Page{}, err
					}
				}
				if args.Near != nil {
					id, err := b.ref(ctx, scope, args.Near.Ref, "near.ref")
					if err != nil {
						return brain.Page{}, err
					}
					req.Near = &brain.Near{ID: id, Relations: args.Near.Relations, Depth: args.Near.Depth}
				}
				return b.engine.Search(ctx, scope, req)
			})
			if err != nil {
				return "", fmt.Errorf("search: %w", err)
			}
			return out, nil
		},
	})
	setEnum(t, "kind", b.engine.Catalog().RecordKinds())
	return t
}

type openArgs struct {
	namespaceArg
	Ref string `json:"ref" desc:"UUID of a record, part or earlier message, or the virtual path of an indexed file."`
}

func (b brainTools) newOpenTool() *Tool {
	return NewTool(ToolConfig{
		Name:        "open",
		DisplayName: "Open {ref}",
		Description: `Open one record, part, indexed file or earlier message of this session in full. Call when a search or related result needs its whole content, or to learn its kind's fields before filtering.

Returns the object with its content, its kind (with the fields a search can filter on), and its first children. Fails if ref is not visible in this session.`,
		Category: message.ToolCategoryRead,
		Access:   ToolReadAccess,
		Timeout:  30 * time.Second,
		Handler: func(ctx context.Context, args openArgs, cc *CallContext) (string, error) {
			cc.EmitUpdate("Opening knowledge…")
			scope, err := b.scope(args.Namespace)
			if err != nil {
				return "", fmt.Errorf("open: %w", err)
			}
			id, err := b.ref(ctx, scope, args.Ref, "ref")
			if err != nil {
				return "", fmt.Errorf("open: %w", err)
			}
			opened, err := b.engine.Open(ctx, scope, id)
			if err != nil {
				return "", fmt.Errorf("open: %s: %w", id, err)
			}
			return formatBrainJSON(opened)
		},
	})
}

type relatedArgs struct {
	namespaceArg
	Ref       string   `json:"ref" desc:"UUID of a record or part, or the virtual path of an indexed file."`
	Relations []string `json:"relations,omitempty" desc:"Optional: only these relations (\"contains\" for children). Omit for children and every relation."`
	Direction string   `json:"direction,omitempty" desc:"Optional: out for links from this record, in for links to it. Omit for both." enum:"out,in,both"`
	Depth     int      `json:"depth,omitempty" desc:"Relation hops to follow (default 1)."`
	Kind      string   `json:"kind,omitempty" desc:"Optional: only records of this kind."`
	Status    string   `json:"status,omitempty" desc:"Optional: follow only links with this status, e.g. active."`
	Limit     int      `json:"limit,omitempty" desc:"Max results (default 10, max 50)."`
	More      bool     `json:"more,omitempty" desc:"Return the next page of the previous related call."`
}

func (b brainTools) newRelatedTool() *Tool {
	t := NewTool(ToolConfig{
		Name:        "related",
		DisplayName: "Related to {ref}",
		Description: `List what is related to one record: its children (or a part's parent and nearby parts) and the records its links reach. Call when you have a record and need its context.

Returns one list, newest links first within each depth; each result's relation says how it is related (child, parent, sibling, or a link's relation, direction, depth and note). counts give the total and the number per relation, so you know how much a page leaves out; more is true when another page exists, and more pages reach every result. truncated means a hop reached too many records to follow them all: narrow with relations, kind or status. Fails if ref is not visible in this session.`,
		Category: message.ToolCategoryFetch,
		Access:   ToolReadAccess,
		Timeout:  30 * time.Second,
		Handler: func(ctx context.Context, args relatedArgs, cc *CallContext) (string, error) {
			cc.EmitUpdate("Listing related knowledge…")
			scope, err := b.scope(args.Namespace)
			if err != nil {
				return "", fmt.Errorf("related: %w", err)
			}
			out, err := b.page(ctx, cc, "related", scope, args.More, args.Limit, func() (brain.Page, error) {
				id, err := b.ref(ctx, scope, args.Ref, "ref")
				if err != nil {
					return brain.Page{}, err
				}
				req := brain.RelatedRequest{
					ID: id, Relations: args.Relations, Direction: args.Direction, Depth: args.Depth,
					Edges: brain.EdgeFilter{Status: strings.TrimSpace(args.Status)}, Limit: args.Limit, Count: true,
				}
				if kind := strings.TrimSpace(args.Kind); kind != "" {
					req.Filters.Kind = brain.StringMatch{Eq: kind}
				}
				return b.engine.Related(ctx, scope, req)
			})
			if err != nil {
				return "", fmt.Errorf("related: %w", err)
			}
			return out, nil
		},
	})
	setEnum(t, "kind", b.engine.Catalog().RecordKinds())
	return t
}

type saveArgs struct {
	namespaceArg
	Kind       string         `json:"kind" desc:"Kind of record to save."`
	Title      string         `json:"title" desc:"Short title; search matches it."`
	Summary    string         `json:"summary,omitempty" desc:"Optional one-line abstract; search matches it."`
	Content    string         `json:"content,omitempty" desc:"Optional full body."`
	Properties map[string]any `json:"properties,omitempty" desc:"Optional fields of the kind (open a record of the kind to see them)."`
	ID         string         `json:"id,omitempty" desc:"UUID of a record to update; omit to create one."`
}

func (b brainTools) newSaveTool(kinds []string) *Tool {
	t := NewTool(ToolConfig{
		Name:        "save",
		DisplayName: "Save {kind}: {title}",
		Description: `Save a record that later steps and sessions can search. Call when something you learned should survive this step. Pass id to update a record you saved before.

Returns the saved record. Fails if title is empty, kind is not one of the kinds you may save, or a field is invalid (the error names the valid choices).` + kindGuide(b.engine.Catalog(), kinds),
		Category: message.ToolCategoryEdit,
		Access:   ToolWriteAccess,
		Timeout:  30 * time.Second,
		Handler: func(ctx context.Context, args saveArgs, cc *CallContext) (string, error) {
			cc.EmitUpdate("Saving knowledge…")
			kind := strings.TrimSpace(args.Kind)
			if !slices.Contains(kinds, kind) {
				return "", fmt.Errorf("save: kind %q cannot be saved; kinds: %s", kind, strings.Join(kinds, ", "))
			}
			if strings.TrimSpace(args.Title) == "" {
				return "", fmt.Errorf("save: title is required")
			}
			scope, err := b.scope(args.Namespace)
			if err != nil {
				return "", fmt.Errorf("save: %w", err)
			}
			obj := brain.Object{
				Kind:       kind,
				Title:      strings.TrimSpace(args.Title),
				Summary:    strings.TrimSpace(args.Summary),
				Content:    args.Content,
				Properties: args.Properties,
			}
			if s := strings.TrimSpace(args.ID); s != "" {
				if obj.ID, err = uuid.Parse(s); err != nil {
					return "", fmt.Errorf("save: id must be a UUID: %w", err)
				}
			}
			saved, err := b.engine.Save(ctx, scope, obj)
			if err != nil {
				return "", fmt.Errorf("save: %w", err)
			}
			return formatBrainJSON(saved.Rich(true))
		},
	})
	setEnum(t, "kind", kinds)
	return t
}

type linkArgs struct {
	namespaceArg
	From     string `json:"from" desc:"UUID or indexed file path of the source record."`
	To       string `json:"to" desc:"UUID or indexed file path of the target record."`
	Relation string `json:"relation" desc:"Relation label, e.g. references, about."`
	Note     string `json:"note,omitempty" desc:"Why they are related; search finds links by this note."`
	Role     string `json:"role,omitempty" desc:"Optional: the part the target plays on this link, e.g. champion or cc."`
	Remove   bool   `json:"remove,omitempty" desc:"Remove the link instead of creating it."`
}

// linkResult is the link tool's payload.
type linkResult struct {
	From     string `json:"from"`
	To       string `json:"to"`
	Relation string `json:"relation"`
	Linked   bool   `json:"linked"`
	Note     string `json:"note,omitempty"`
	Role     string `json:"role,omitempty"`
}

func (b brainTools) newLinkTool(relations []brain.RelationSpec) *Tool {
	t := NewTool(ToolConfig{
		Name:        "link",
		DisplayName: "Link {from} → {to}",
		Description: `Create, update or remove a relationship between two records. Call to record how they relate, so related and search can follow it.

Linking the same pair again updates the note and role. Removing a link that is absent succeeds. Fails if an end is missing or is a part rather than a record, or if the relation does not join records of those kinds.` + relationGuide(relations),
		Category: message.ToolCategoryEdit,
		Access:   ToolWriteAccess,
		Timeout:  30 * time.Second,
		Handler: func(ctx context.Context, args linkArgs, cc *CallContext) (string, error) {
			cc.EmitUpdate("Linking knowledge…")
			scope, err := b.scope(args.Namespace)
			if err != nil {
				return "", fmt.Errorf("link: %w", err)
			}
			from, err := b.ref(ctx, scope, args.From, "from")
			if err != nil {
				return "", fmt.Errorf("link: %w", err)
			}
			to, err := b.ref(ctx, scope, args.To, "to")
			if err != nil {
				return "", fmt.Errorf("link: %w", err)
			}
			relation := strings.TrimSpace(args.Relation)
			if !args.Remove {
				if err := b.checkEnds(ctx, scope, relations, relation, from, to); err != nil {
					return "", fmt.Errorf("link: %w", err)
				}
			}
			meta := brain.EdgeMeta{Note: strings.TrimSpace(args.Note), Role: strings.TrimSpace(args.Role)}
			req := brain.LinkRequest{From: from, To: to, Relation: relation, Meta: meta, Remove: args.Remove}
			if err := b.engine.Link(ctx, scope, req); err != nil {
				return "", fmt.Errorf("link: %w", err)
			}
			return formatBrainJSON(linkResult{From: from.String(), To: to.String(), Relation: relation, Linked: !args.Remove, Note: meta.Note, Role: meta.Role})
		},
	})
	names := make([]string, 0, len(relations))
	for _, r := range relations {
		names = append(names, r.Relation)
	}
	setEnum(t, "relation", names)
	return t
}

// checkEnds checks that relation may join from and to: with no relations
// any link goes; otherwise relation must be one of them, between records of
// the kinds it names.
func (b brainTools) checkEnds(ctx context.Context, scope brain.Scope, relations []brain.RelationSpec, relation string, from, to uuid.UUID) error {
	if len(relations) == 0 {
		return nil
	}
	i := slices.IndexFunc(relations, func(r brain.RelationSpec) bool { return r.Relation == relation })
	if i < 0 {
		names := make([]string, 0, len(relations))
		for _, r := range relations {
			names = append(names, r.Relation)
		}
		return fmt.Errorf("%w: relation %q; relations: %s", brain.ErrInvalid, relation, strings.Join(names, ", "))
	}
	spec := relations[i]
	if len(spec.From) == 0 && len(spec.To) == 0 {
		return nil
	}
	fromObj, err := b.engine.Get(ctx, scope, from)
	if err != nil {
		return fmt.Errorf("from %s: %w", from, err)
	}
	toObj, err := b.engine.Get(ctx, scope, to)
	if err != nil {
		return fmt.Errorf("to %s: %w", to, err)
	}
	return spec.Ends(fromObj.Kind, toObj.Kind)
}

// kindGuide describes each kind the save tool writes: what a record of it
// holds and its fields. A kind the catalog does not have is listed by name.
func kindGuide(catalog *brain.KindCatalog, kinds []string) string {
	var sb strings.Builder
	sb.WriteString("\n\nKinds you may save:")
	for _, kind := range kinds {
		sb.WriteString("\n- " + kind)
		spec, ok := catalog.Get(kind)
		if !ok {
			continue
		}
		if d := strings.TrimSpace(spec.Description); d != "" {
			sb.WriteString(": " + d)
		}
		var fields []string
		for _, f := range spec.Fields {
			field := f.Name + " (" + string(f.Type)
			if f.Required {
				field += ", required"
			}
			if len(f.Enum) > 0 {
				field += ", one of " + strings.Join(f.Enum, "|")
			}
			field += ")"
			if d := strings.TrimSpace(f.Description); d != "" {
				field += " " + d
			}
			fields = append(fields, field)
		}
		if len(fields) > 0 {
			sb.WriteString(" Fields: " + strings.Join(fields, "; ") + ".")
		}
	}
	return sb.String()
}

// relationGuide describes each relation the link tool writes, with the
// kinds at each end. No relations: any label goes.
func relationGuide(relations []brain.RelationSpec) string {
	if len(relations) == 0 {
		return ""
	}
	var sb strings.Builder
	sb.WriteString("\n\nRelations (from → to):")
	for _, r := range relations {
		sb.WriteString("\n- " + r.Relation + " (" + ends(r.From) + " → " + ends(r.To) + ")")
		if d := strings.TrimSpace(r.Description); d != "" {
			sb.WriteString(": " + d)
		}
	}
	return sb.String()
}

func ends(kinds []string) string {
	if len(kinds) == 0 {
		return "any"
	}
	return strings.Join(kinds, " or ")
}

// setEnum makes the tool's string property prop one of values; no values
// leaves it free. An optional (nullable) property also takes null.
func setEnum(t *Tool, prop string, values []string) {
	if len(values) == 0 {
		return
	}
	props, _ := t.parameters["properties"].(map[string]any)
	schema, _ := props[prop].(map[string]any) // every caller names a property the tool has
	enum := make([]any, 0, len(values)+1)
	for _, v := range values {
		enum = append(enum, v)
	}
	if types, ok := schema["type"].([]any); ok && slices.Contains(types, any("null")) {
		enum = append(enum, nil)
	}
	schema["enum"] = enum
}

func formatBrainJSON(v any) (string, error) {
	// Every result is brain data or a plain struct: it always encodes.
	b, _ := json.MarshalIndent(v, "", "  ")
	return string(b), nil
}

// newBrainTools builds the knowledge tools: search, open and related; save
// when writeKinds is not empty; link when the engine has a graph. Caller
// must pass a non-nil engine.
func newBrainTools(engine *brain.Engine, host brain.Scope, sessionID string, writeKinds []string, relations []brain.RelationSpec) []*Tool {
	b := brainTools{engine: engine, host: host, sessionID: sessionID}
	tools := []*Tool{b.newSearchTool(), b.newOpenTool(), b.newRelatedTool()}
	var kinds []string
	for _, k := range writeKinds {
		if k = strings.TrimSpace(k); k != "" && !slices.Contains(kinds, k) {
			kinds = append(kinds, k)
		}
	}
	if len(kinds) > 0 {
		tools = append(tools, b.newSaveTool(kinds))
	}
	if engine.HasGraph() {
		tools = append(tools, b.newLinkTool(relations))
	}
	return tools
}
