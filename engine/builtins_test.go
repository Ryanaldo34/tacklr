package engine_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/testtls"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
	"github.com/ryanaldo34/tacklr/sandbox"
	"github.com/ryanaldo34/tacklr/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/sandbox/supervisor"
	"github.com/ryanaldo34/tacklr/session"
)

// idOf is the id of the record a save result holds.
func idOf(t *testing.T, result string) string {
	var saved struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(result), &saved); err != nil || saved.ID == "" {
		t.Errorf("save result %q holds no record: %v", result, err)
	}
	return saved.ID
}

// TestAgentHost_theKnowledgeToolsWorkTheSessionsScope: an agent host with
// knowledge gives its agents save, link, search, related and open over the
// engine's brain, within the session's scope: a save's namespace narrows
// the scope, search finds the agent's records and none of another tenant's,
// near a record or within it, more pages a search on, related follows a
// link, open reads a record in full, and a namespace outside the scope is
// refused.
func TestAgentHost_theKnowledgeToolsWorkTheSessionsScope(t *testing.T) {
	t.Parallel()
	// Arrange
	knowledge, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithGraph(brain.NewMemoryGraph(brain.MemoryGraphOptions{})),
		brain.WithKinds(brain.KindSpec{Kind: "note", Description: "A note."}))
	if err != nil {
		t.Fatal(err)
	}
	acme := brain.Namespace{{Name: "org", Value: "acme"}}
	if _, err := knowledge.Save(t.Context(), brain.Scope{Namespace: brain.Namespace{{Name: "org", Value: "beta"}}}, brain.Object{Kind: "note", Title: "Charlie", Content: "charlie launch"}); err != nil {
		t.Fatal(err)
	}
	m := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		results := openaitest.ToolResults(msgs)
		switch len(results) {
		case 0:
			return openaitest.Calls(
				openaitest.Call("s1", "save", `{"kind":"note","title":"Alpha","content":"alpha launch"}`),
				openaitest.Call("s2", "save", `{"kind":"note","title":"Bravo","content":"bravo launch","namespace":[{"name":"team","value":"red"}]}`))
		case 2:
			return openaitest.Calls(openaitest.Call("l1", "link", fmt.Sprintf(`{"from":%q,"to":%q,"relation":"about"}`, idOf(t, results[0]), idOf(t, results[1]))))
		case 3:
			alpha := idOf(t, results[0])
			return openaitest.Calls(
				openaitest.Call("q1", "search", `{"query":"launch","limit":1}`),
				openaitest.Call("r1", "related", fmt.Sprintf(`{"ref":%q,"kind":"note"}`, alpha)),
				openaitest.Call("o1", "open", fmt.Sprintf(`{"ref":%q}`, alpha)),
				openaitest.Call("q2", "search", `{"query":"launch","namespace":[{"name":"org","value":"beta"}]}`))
		case 7:
			alpha := idOf(t, results[0])
			return openaitest.Calls(openaitest.Call("q3", "search", `{"query":"launch","limit":1,"more":true}`),
				openaitest.Call("q4", "search", fmt.Sprintf(`{"query":"launch","near":{"ref":%q}}`, alpha)),
				openaitest.Call("q5", "search", fmt.Sprintf(`{"query":"launch","within":%q}`, alpha)))
		}
		return openaitest.Text("done")
	})
	a := agent(m)
	a.Brain, a.SearchNamespace = knowledge, acme
	e, _ := hostedWith(t, engine.Config{Agent: a}, tacklr.AgentHost{Agents: []tacklr.HostedAgent{{Name: "support", Default: true, Model: "main", BuiltinsDisabled: []string{"plan"}}}, Knowledge: &tacklr.Knowledge{
		Store: tacklr.KnowledgeBackend{Kind: "postgres", DSN: "postgres://brain"}, Graph: &tacklr.KnowledgeBackend{Kind: "helixgraph", DSN: "http://graph"},
		Namespace: acme, Kinds: brain.KindCatalog{"note": {Kind: "note"}}, WriteKinds: []string{"note"},
	}})
	id := create(t, e, engine.CreateSession{})

	// Act
	evs := prompt(t, e, id, "go")

	// Assert
	got := map[string]string{}
	for _, ev := range evs {
		if ev.Type == session.EventToolResult {
			got[ev.MessageID] = ev.Content
		}
	}
	if !strings.Contains(got["l1"], `"linked": true`) || !strings.Contains(got["r1"], "Bravo") || !strings.Contains(got["o1"], "alpha launch") {
		t.Fatalf("link %q, related %q, open %q; want the link, Bravo related and Alpha in full", got["l1"], got["r1"], got["o1"])
	}
	pages := got["q1"] + got["q3"]
	if !strings.Contains(pages, "Alpha") || !strings.Contains(pages, "Bravo") || strings.Contains(pages, "Charlie") || strings.Contains(got["q1"], "Alpha") == strings.Contains(got["q1"], "Bravo") {
		t.Fatalf("search %q, then more %q; want Alpha and Bravo a page each, and no other tenant's", got["q1"], got["q3"])
	}
	if !strings.Contains(got["q4"], "Bravo") || !strings.HasPrefix(got["q5"], "{") {
		t.Fatalf("search near Alpha %q, within it %q; want Bravo near it, and a page within it", got["q4"], got["q5"])
	}
	if !strings.Contains(got["q2"], "outside host scope") || last(evs).Type != session.EventComplete {
		t.Fatalf("search outside the scope %q, ended %+v; want it refused", got["q2"], last(evs))
	}
}

// TestAgentHost_runCommandRunsOnTheSessionsWorkerAndARerunReturnsItsRecord:
// an agent host's run_command runs the model's script on the session's
// sandbox worker, and a call whose first outcome the ledger refused runs
// again with the script's record, without running it again.
func TestAgentHost_runCommandRunsOnTheSessionsWorkerAndARerunReturnsItsRecord(t *testing.T) {
	t.Parallel()
	// Arrange
	runs := filepath.Join(t.TempDir(), "runs")
	script := fmt.Sprintf("echo ran >> %s; printf hello; echo oops >&2; exit 3", runs)
	m := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("c1", "run_command", fmt.Sprintf(`{"command":%q}`, script)))
		}
		return openaitest.Text("done")
	})
	store, pool, schema := pgLedger(t)
	exec(t, pool, "CREATE SEQUENCE "+schema+".outcomes")
	refuse(t, pool, schema, "outcome", "CASE WHEN kind = 'call' THEN nextval('"+schema+".outcomes') = 1 ELSE false END")
	ca := testtls.NewAuthority(t)
	a := agent(m)
	a.Sandbox = sandbox.NewClient(sandboxtest.Start(t, ca, supervisor.Config{}), testtls.ClientConfig(t, ca, ca))
	e, _ := hostedWith(t, engine.Config{Agent: a, Ledger: store}, tacklr.AgentHost{Sandbox: &tacklr.Sandbox{Supervisors: []tacklr.SandboxSupervisor{{Address: "supervisor:7443"}}}})
	id := create(t, e, engine.CreateSession{})

	// Act
	evs := prompt(t, e, id, "go")

	// Assert
	var outcomes int
	if err := pool.QueryRow(t.Context(), "SELECT last_value FROM "+schema+".outcomes").Scan(&outcomes); err != nil {
		t.Fatal(err)
	}
	ran, err := os.ReadFile(runs)
	if err != nil {
		t.Fatal(err)
	}
	want := "exit=3 truncated=false\n--- stdout ---\nhello\n--- stderr ---\noops\n"
	if got := results(evs); !slices.Contains(got, want) || last(evs).Type != session.EventComplete {
		t.Fatalf("results %q, ended %+v; want the script's output", got, last(evs))
	}
	if outcomes < 2 || string(ran) != "ran\n" {
		t.Fatalf("%d outcomes written, the script ran %q; want the call run again and the script once", outcomes, ran)
	}
}

// TestAgentHost_writeToolsRunOnceThePlanExists: before the agent's plan, a
// tool with write access is locked and list_plan has nothing to list;
// after create_plan both run, and a second create_plan is the model's to
// correct.
func TestAgentHost_writeToolsRunOnceThePlanExists(t *testing.T) {
	t.Parallel()
	// Arrange
	mutate := tacklr.NewTool(tacklr.ToolConfig{Name: "mutate", Access: tacklr.ToolWriteAccess, Handler: func(context.Context) (string, error) { return "mutated", nil }})
	m := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		last := openaitest.LastMessage(msgs)
		planned := slices.ContainsFunc(msgs, func(m *message.Message) bool { return strings.HasPrefix(m.Content, "PROJECT PLAN") })
		switch {
		case last.Content == "go":
			return openaitest.Calls(openaitest.Call("w0", "mutate", `{}`), openaitest.Call("l0", "list_plan", `{}`))
		case !planned:
			return openaitest.Calls(openaitest.Call("p1", "create_plan", `{"plan":"doc","todos":[{"title":"a"}]}`))
		case strings.HasPrefix(last.Content, "PROJECT PLAN"):
			return openaitest.Calls(openaitest.Call("w1", "mutate", `{}`), openaitest.Call("l1", "list_plan", `{}`))
		case len(openaitest.ToolResults(msgs)) == 2:
			return openaitest.Calls(openaitest.Call("p2", "create_plan", `{"plan":"doc","todos":[{"title":"b"}]}`))
		}
		return openaitest.Text("done")
	})
	e, _ := hosted(t, m, tacklr.AgentHost{Tools: []*tacklr.Tool{mutate}})
	id := create(t, e, engine.CreateSession{})

	// Act
	evs := prompt(t, e, id, "go")

	// Assert
	got := map[string]string{}
	for _, ev := range evs {
		if ev.Type == session.EventToolResult {
			got[ev.MessageID] = ev.Content
		}
	}
	if !strings.Contains(got["w0"], "write tools are locked until create_plan") || !strings.Contains(got["l0"], "no plan exists") {
		t.Fatalf("before a plan = %q, %q; want the lock and nothing to list", got["w0"], got["l0"])
	}
	if got["w1"] != "mutated" || !strings.HasPrefix(got["l1"], "Active plan (1 todos):") || !strings.Contains(got["p2"], "active plan already exists") {
		t.Fatalf("after the plan: %q, list %q, again %q; want write tools unlocked, the plan listed and a second plan refused", got["w1"], got["l1"], got["p2"])
	}
}

// probe is a tool of the agent host that sends the knowledge request
// body of its op as the model gives it.
var probe = tacklr.NewTool(tacklr.ToolConfig{Name: "probe", Access: tacklr.ToolReadAccess, Handler: func(ctx context.Context, args struct {
	Op   string          `json:"op"`
	Body json.RawMessage `json:"body"`
}, cc *tacklr.CallContext) (string, error) {
	var err error
	switch args.Op {
	case "search":
		var q tacklr.KnowledgeSearch
		_ = json.Unmarshal(args.Body, &q)
		_, err = cc.SearchKnowledge(ctx, q)
	case "open":
		var q tacklr.KnowledgeOpen
		_ = json.Unmarshal(args.Body, &q)
		_, err = cc.OpenKnowledge(ctx, q)
	case "related":
		var q tacklr.KnowledgeRelated
		_ = json.Unmarshal(args.Body, &q)
		_, err = cc.RelatedKnowledge(ctx, q)
	case "save":
		var q tacklr.KnowledgeSave
		_ = json.Unmarshal(args.Body, &q)
		_, err = cc.SaveKnowledge(ctx, q)
	default:
		var q tacklr.KnowledgeLink
		_ = json.Unmarshal(args.Body, &q)
		_, _, err = cc.LinkKnowledge(ctx, q)
	}
	return "served", err
}})

// TestAgentHost_aKnowledgeRequestTheBrainCannotServeFailsItsCall: a
// knowledge request outside the session's scope, of a record, file or
// filter the brain cannot resolve, for more of no page, of a kind the
// agent host may not save, or a link without a graph fails its call with
// what is wrong.
func TestAgentHost_aKnowledgeRequestTheBrainCannotServeFailsItsCall(t *testing.T) {
	t.Parallel()
	// Arrange
	graph, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithGraph(brain.NewMemoryGraph(brain.MemoryGraphOptions{})), brain.WithKinds(brain.KindSpec{Kind: "note"}))
	if err != nil {
		t.Fatal(err)
	}
	flat, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithKinds(brain.KindSpec{Kind: "note"}))
	if err != nil {
		t.Fatal(err)
	}
	acme := brain.Namespace{{Name: "org", Value: "acme"}}
	known, err := graph.Save(t.Context(), brain.Scope{Namespace: acme}, brain.Object{Kind: "note", Title: "Known"})
	if err != nil {
		t.Fatal(err)
	}
	type request struct {
		brain    *brain.Engine
		op, body string
		want     string
	}
	cases := map[string]request{
		"a namespace outside the scope":   {graph, "search", `{"query":"x","namespace":[{"name":"org","value":"beta"}]}`, "outside host scope"},
		"a filter that does not decode":   {graph, "search", `{"query":"x","filters":{"title":{"nope":1}}}`, `filter "title" must be a string or list of strings`},
		"an unknown within":               {graph, "search", `{"query":"x","within":"nope"}`, "within: "},
		"an unknown near":                 {graph, "search", `{"query":"x","near":{"ref":"nope"}}`, "near.ref: "},
		"more of no page":                 {graph, "search", `{"query":"x","more":true}`, "no more results; call probe again without more"},
		"an unknown ref to open":          {graph, "open", `{"ref":"nope"}`, "ref: "},
		"a record that does not exist":    {graph, "open", fmt.Sprintf(`{"ref":%q}`, uuid.NewString()), "object not found"},
		"an unknown ref to relate":        {graph, "related", `{"ref":"nope"}`, "ref: "},
		"a kind the agent may not save":   {graph, "save", `{"object":{"kind":"memo","title":"t"}}`, `kind "memo" cannot be saved; kinds: note`},
		"an id that is no UUID":           {graph, "save", `{"object":{"kind":"note","title":"t","id":"x"}}`, "id must be a UUID"},
		"an unknown from":                 {graph, "link", fmt.Sprintf(`{"from":"nope","to":%q,"relation":"about"}`, known.ID), "from: "},
		"an unknown to":                   {graph, "link", fmt.Sprintf(`{"from":%q,"to":"nope","relation":"about"}`, known.ID), "to: "},
		"a link in a brain with no graph": {flat, "link", fmt.Sprintf(`{"from":%q,"to":%q,"relation":"about"}`, known.ID, known.ID), "the engine's brain has no graph to link in"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			args, _ := json.Marshal(map[string]any{"op": c.op, "body": json.RawMessage(c.body)})
			m := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
				if openaitest.LastMessage(msgs).Content == "go" {
					return openaitest.Calls(openaitest.Call("p1", "probe", string(args)))
				}
				return openaitest.Text("done")
			})
			a := agent(m)
			a.Brain, a.SearchNamespace = c.brain, acme
			e, _ := hostedWith(t, engine.Config{Agent: a}, tacklr.AgentHost{Tools: []*tacklr.Tool{probe}, Knowledge: &tacklr.Knowledge{
				Store: tacklr.KnowledgeBackend{Kind: "postgres", DSN: "postgres://brain"}, Namespace: acme, Kinds: brain.KindCatalog{"note": {Kind: "note"}}, WriteKinds: []string{"note"},
			}})
			id := create(t, e, engine.CreateSession{})

			// Act
			got := results(prompt(t, e, id, "go"))

			// Assert
			if len(got) != 1 || !strings.Contains(got[0], c.want) {
				t.Fatalf("result %q, want the call failed with %q", got, c.want)
			}
		})
	}
}

// TestAgentHost_anAgentHostWhoseEngineCannotServeItsBuiltinsFailsItsTurns:
// a session of an agent host with knowledge on an engine with no brain,
// or with run_command on one with no sandbox, fails its turn.
func TestAgentHost_anAgentHostWhoseEngineCannotServeItsBuiltinsFailsItsTurns(t *testing.T) {
	t.Parallel()
	for want, b := range map[string]tacklr.AgentHost{
		"AgentOptions.Brain is nil":   {Knowledge: &tacklr.Knowledge{Store: tacklr.KnowledgeBackend{Kind: "postgres", DSN: "postgres://brain"}, Namespace: brain.Namespace{{Name: "org", Value: "acme"}}}},
		"AgentOptions.Sandbox is nil": {Sandbox: &tacklr.Sandbox{Supervisors: []tacklr.SandboxSupervisor{{Address: "supervisor:7443"}}}},
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()
			e, _ := hosted(t, openaitest.ScriptedModel(t, openaitest.CallThenAnswer("ask_user", `{}`)), b)
			id := create(t, e, engine.CreateSession{})

			end := last(prompt(t, e, id, "go"))

			if end.Type != session.EventError || !strings.Contains(end.Content, want) {
				t.Fatalf("end %+v, want the turn failed naming %q", end, want)
			}
		})
	}
}
