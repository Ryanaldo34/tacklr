package tacklr

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// brainSession is the brain tools of session "s" on eng under ns, which
// may save writeKinds, as a specialist runs them: outside the plan lock.
// Its call runs one tool call on a State and is the call's outcome.
func brainSession(t *testing.T, eng *brain.Engine, ns brain.Namespace, writeKinds ...string) func(st State, tool, args string) CallOut {
	t.Helper()
	r := NewToolRunner(Turn{ID: "s", Specialist: "worker"}, "", newBrainTools(eng, brain.Scope{Namespace: ns}, "s", writeKinds))
	return func(st State, tool, args string) CallOut {
		out, _, err := r.RunCall(t.Context(), st, nil, CallIn{Tool: message.ToolCall{ID: "c", Name: tool, Arguments: args}}, Effects{}, func(session.Event) {})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
}

// resultText is the result text of a done call.
func resultText(out CallOut) string {
	if out.Result == nil {
		return ""
	}
	return out.Result.Content
}

// TestBrainTools_mapEachToolsArgumentsToTheBrain: each tool maps its
// arguments onto the brain under the host's scope, by id or by a file's
// vfs_path, and hands the model what the brain returns or refuses.
func TestBrainTools_mapEachToolsArgumentsToTheBrain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithGraph(brain.NewMemoryGraph(brain.MemoryGraphOptions{})), brain.WithKinds(
		brain.KindSpec{Kind: "Fact", IsParent: true, Fields: []brain.FieldSpec{{Name: "status", Type: brain.FieldTypeString, Enum: []string{"open"}}}},
		brain.KindSpec{Kind: "Document", IsParent: true},
		brain.KindSpec{Kind: "Chunk"},
	))
	if err != nil {
		t.Fatal(err)
	}
	ns, _ := brain.ParseNamespace("org", uuid.NewString())
	host := brain.Scope{Namespace: ns}
	doc, err := eng.Save(ctx, host, brain.Object{Kind: "Document", Title: "Runbook", Properties: map[string]any{brain.PropVFSPath: "/workspace/runbook.md"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Save(ctx, host, brain.Object{Kind: "Chunk", ParentID: &doc.ID, Content: "restart the pump"}); err != nil {
		t.Fatal(err)
	}
	fact, err := eng.Save(ctx, host, brain.Object{Kind: "Fact", Title: "knowledge", Content: "body"})
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.Link(ctx, host, brain.LinkRequest{From: doc.ID, To: fact.ID, Relation: "about"}); err != nil {
		t.Fatal(err)
	}
	call := brainSession(t, eng, ns, "Fact")
	outside := `"namespace":[{"name":"org","value":"other"}]`
	missing := uuid.NewString()

	tests := []struct {
		tool, args, want string
	}{
		{"save", `{"kind":"Fact","title":"saved fact"}`, `"title": "saved fact"`},
		{"save", `{"kind":"Fact","title":"knowledge","id":"` + fact.ID.String() + `"}`, fact.ID.String()},
		{"save", `{"kind":"Memory","title":"x"}`, `save: kind "Memory" cannot be saved; kinds: Fact`},
		{"save", `{"kind":"Fact","title":" "}`, "save: title is required"},
		{"save", `{"kind":"Fact","title":"x","id":"nope"}`, "save: id must be a UUID"},
		{"save", `{"kind":"Fact","title":"x","properties":{"status":"shut"}}`, `save: brain: property "status"`},
		{"save", `{"kind":"Fact","title":"x",` + outside + `}`, "outside host scope"},
		{"search", `{"query":"knowledge"}`, fact.ID.String()},
		{"search", `{"query":"pump","within":"/workspace/runbook.md"}`, "pump"},
		{"search", `{"query":"knowledge","near":{"ref":"` + doc.ID.String() + `"}}`, fact.ID.String()},
		{"search", `{"query":"x","within":"nope"}`, "search: within: "},
		{"search", `{"query":"x","near":{"ref":"nope"}}`, "search: near.ref: "},
		{"search", `{"filters":{"created_after":1}}`, `filter "created_after"`},
		{"search", `{"kind":"Nope"}`, `search: brain: invalid: unknown kind "Nope"`},
		{"search", `{"query":"x",` + outside + `}`, "outside host scope"},
		{"open", `{"ref":"/workspace/runbook.md"}`, `"title": "Runbook"`},
		{"open", `{"ref":"nope"}`, "open: ref: "},
		{"open", `{"ref":"` + missing + `"}`, "open: " + missing + ": "},
		{"open", `{"ref":"x",` + outside + `}`, "outside host scope"},
		{"related", `{"ref":"` + doc.ID.String() + `","kind":"Fact"}`, fact.ID.String()},
		{"related", `{"ref":"nope"}`, "related: ref: "},
		{"related", `{"ref":"x",` + outside + `}`, "outside host scope"},
		{"link", `{"from":"/workspace/runbook.md","to":"` + fact.ID.String() + `","relation":"cites"}`, `"linked": true`},
		{"link", `{"from":"nope","to":"x","relation":"cites"}`, "link: from: "},
		{"link", `{"from":"` + doc.ID.String() + `","to":"nope","relation":"cites"}`, "link: to: "},
		{"link", `{"from":"` + doc.ID.String() + `","to":"` + missing + `","relation":"cites"}`, missing},
		{"link", `{"from":"x","to":"x","relation":"cites",` + outside + `}`, "outside host scope"},
	}
	for _, tt := range tests {
		t.Run(tt.tool+tt.args, func(t *testing.T) {
			got := resultText(call(State{}, tt.tool, tt.args))

			if !strings.Contains(got, tt.want) {
				t.Errorf("result = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestBrainTools_moreContinuesTheCursorTheSessionsStateKeeps: a search
// keeps the rest of its results in the session's State, which the next
// call's more continues; more without a rest is the model's to correct.
func TestBrainTools_moreContinuesTheCursorTheSessionsStateKeeps(t *testing.T) {
	t.Parallel()
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithConfig(brain.EngineConfig{DefaultLimit: 1}))
	if err != nil {
		t.Fatal(err)
	}
	ns, _ := brain.ParseNamespace("org", uuid.NewString())
	for _, title := range []string{"cursor one", "cursor two"} {
		if _, err := eng.Save(t.Context(), brain.Scope{Namespace: ns}, brain.Object{Kind: "Fact", Title: title, Content: "cursor"}); err != nil {
			t.Fatal(err)
		}
	}
	call := brainSession(t, eng, ns)

	first := call(State{}, "search", `{"query":"cursor"}`)
	more := resultText(call(State{}.apply(first.Writes), "search", `{"more":true}`))
	none := resultText(call(State{}, "search", `{"more":true}`))

	if !strings.Contains(more, "cursor") || strings.Contains(more, "no more results") {
		t.Errorf("more = %q after %q, want the second result", more, resultText(first))
	}
	if none != "search: no more results; call search again without more" {
		t.Errorf("more without a rest = %q", none)
	}
}

// TestNewBrainTools_saveAndLinkDescribeTheHostSchema: save describes each
// kind it writes with its fields; link offers only the host's relations
// and says which kinds each joins.
func TestNewBrainTools_saveAndLinkDescribeTheHostSchema(t *testing.T) {
	t.Parallel()
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithGraph(brain.NewMemoryGraph(brain.MemoryGraphOptions{})), brain.WithKinds(
		brain.KindSpec{Kind: "Deal", Description: "An open opportunity.", IsParent: true, Fields: []brain.FieldSpec{
			{Name: "status", Type: brain.FieldTypeString, Required: true, Enum: []string{"open", "closed"}, Description: "Where it stands."},
		}},
		brain.KindSpec{Kind: "Person", IsParent: true},
	), brain.WithRelations(
		brain.RelationSpec{Relation: "stakeholder", Description: "a person on the deal", From: []string{"Deal"}, To: []string{"Person"}},
		brain.RelationSpec{Relation: "mentions"},
	))
	if err != nil {
		t.Fatal(err)
	}

	tools := map[string]*Tool{}
	for _, tool := range newBrainTools(eng, brain.Scope{}, "s", []string{"Deal", "Person", "Memory"}) {
		tools[tool.Name()] = tool
	}

	save, link := tools["save"].description, tools["link"].description
	for _, want := range []string{"Kinds you may save:", "- Deal: An open opportunity.", "status (string, required, one of open|closed) Where it stands.", "- Person", "- Memory"} {
		if !strings.Contains(save, want) {
			t.Errorf("save description = %q, want %q", save, want)
		}
	}
	for _, want := range []string{"Relations (from → to):", "- stakeholder (Deal → Person): a person on the deal", "- mentions (any → any)"} {
		if !strings.Contains(link, want) {
			t.Errorf("link description = %q, want %q", link, want)
		}
	}
	if raw, _ := json.Marshal(tools["link"].parameters); !strings.Contains(string(raw), `"enum":["stakeholder","mentions"]`) {
		t.Errorf("link parameters = %s, want relation to be one of the host's relations", raw)
	}
}
