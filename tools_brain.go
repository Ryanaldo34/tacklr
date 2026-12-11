package tacklr

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/ryanaldo34/tacklr/internal/builtins"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// searchTool is search over the knowledge hooks, its kind one of k's
// record kinds.
func searchTool(d builtins.Data, k *Knowledge) *Tool {
	t := builtin(d, "search", func(ctx context.Context, args KnowledgeSearch, cc *CallContext) (string, error) {
		cc.EmitUpdate("Searching knowledge…")
		page, err := cc.SearchKnowledge(ctx, args)
		return indented(page), err
	})
	setEnum(t, "kind", k.Kinds.RecordKinds())
	return t
}

// openTool is open over the knowledge hooks.
func openTool(d builtins.Data) *Tool {
	return builtin(d, "open", func(ctx context.Context, args KnowledgeOpen, cc *CallContext) (string, error) {
		cc.EmitUpdate("Opening knowledge…")
		opened, err := cc.OpenKnowledge(ctx, args)
		return indented(opened), err
	})
}

// relatedTool is related over the knowledge hooks, its kind one of k's
// record kinds.
func relatedTool(d builtins.Data, k *Knowledge) *Tool {
	t := builtin(d, "related", func(ctx context.Context, args KnowledgeRelated, cc *CallContext) (string, error) {
		cc.EmitUpdate("Listing related knowledge…")
		page, err := cc.RelatedKnowledge(ctx, args)
		return indented(page), err
	})
	setEnum(t, "kind", k.Kinds.RecordKinds())
	return t
}

type saveArgs struct {
	Namespace  knowledge.Namespace `json:"namespace"`
	Kind       string              `json:"kind"`
	Title      string              `json:"title"`
	Summary    string              `json:"summary"`
	Content    string              `json:"content"`
	Properties map[string]any      `json:"properties"`
	ID         string              `json:"id"`
}

// saveTool is save over the knowledge hooks, one side effect, so a call
// that runs again after a crash does not save twice; its kind one of k's
// write kinds, which its description guides.
func saveTool(d builtins.Data, k *Knowledge) *Tool {
	t := builtin(d, "save", func(ctx context.Context, args saveArgs, cc *CallContext) (string, error) {
		cc.EmitUpdate("Saving knowledge…")
		title := strings.TrimSpace(args.Title)
		if title == "" {
			return "", errors.New("title is required")
		}
		save := KnowledgeSave{Namespace: args.Namespace, Object: KnowledgeObject{
			ID: strings.TrimSpace(args.ID), Kind: strings.TrimSpace(args.Kind), Title: title,
			Summary: strings.TrimSpace(args.Summary), Content: args.Content, Properties: args.Properties,
		}}
		saved, err := SideEffect(cc, "save", Retry{}, func(ctx context.Context, _ Attempt) (knowledge.RichObject, error) {
			return cc.SaveKnowledge(ctx, save)
		})
		return indented(saved), err
	})
	t.description += kindGuide(k.Kinds, k.WriteKinds)
	setEnum(t, "kind", k.WriteKinds)
	return t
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

// linkTool is link over the knowledge hooks, one side effect, so a call
// that runs again after a crash does not link twice; its relation one of
// k's, which its description guides.
func linkTool(d builtins.Data, k *Knowledge) *Tool {
	t := builtin(d, "link", func(ctx context.Context, args KnowledgeLink, cc *CallContext) (string, error) {
		cc.EmitUpdate("Linking knowledge…")
		args.Relation, args.Note, args.Role = strings.TrimSpace(args.Relation), strings.TrimSpace(args.Note), strings.TrimSpace(args.Role)
		linked, err := SideEffect(cc, "link", Retry{}, func(ctx context.Context, _ Attempt) (linkResult, error) {
			from, to, err := cc.LinkKnowledge(ctx, args)
			return linkResult{From: from, To: to, Relation: args.Relation, Linked: !args.Remove, Note: args.Note, Role: args.Role}, err
		})
		return indented(linked), err
	})
	names := make([]string, 0, len(k.Relations))
	for _, r := range k.Relations {
		names = append(names, r.Relation)
	}
	t.description += relationGuide(k.Relations)
	setEnum(t, "relation", names)
	return t
}

// kindGuide describes each kind the save tool writes, each one of
// catalog's: what a record of it holds and its fields.
func kindGuide(catalog knowledge.KindCatalog, kinds []string) string {
	var sb strings.Builder
	sb.WriteString("\n\nKinds you may save:")
	for _, kind := range kinds {
		sb.WriteString("\n- " + kind)
		spec := catalog[kind]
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
func relationGuide(relations []knowledge.RelationSpec) string {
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

// setEnum makes the tool's string property prop one of values (enum);
// no values leaves it free.
func setEnum(t *Tool, prop string, values []string) {
	if len(values) == 0 {
		return
	}
	props, _ := t.parameters["properties"].(map[string]any)
	schema, _ := props[prop].(map[string]any)
	enum(schema, values)
}

// indented is v as indented JSON.
func indented(v any) string {
	b, _ := json.MarshalIndent(v, "", "  ")
	return string(b)
}
