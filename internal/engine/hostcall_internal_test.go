package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/testtls"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// hostedIn is the harness of session s of an agent host of b, linked to
// an engine whose brain is mind (nil: none).
func hostedIn(t *testing.T, b tacklr.AgentHost, mind *brain.Engine) *harness {
	t.Helper()
	return linkedHarness(t, b, linking{brain: mind, turn: turn{ID: "s"}})
}

// committed is st once h committed the round of the call in, which ended
// with out.
func committed(t *testing.T, h *harness, st state, in callIn, out callOut) state {
	t.Helper()
	r := &round{Messages: []*message.Message{{Role: message.RoleAssistant, ToolCalls: []message.ToolCall{in.Tool}}}, Calls: []roundCall{{In: in, Out: out}}}
	next, _, err := h.commit(t.Context(), st, commitIn{Round: r}, func(session.Event) {})
	if err != nil {
		t.Fatal(err)
	}
	return next
}

// runIn runs the call in on r with st on session s, which keeps the
// records of its side effects, until the test ends, and is its outcome,
// the events it emitted, and its result's content.
func runIn(t *testing.T, r *harness, st state, in callIn, s *sess) (callOut, []session.Event, string, error) {
	t.Helper()
	var mu sync.Mutex
	var evs []session.Event
	out, _, err := ranOn(t.Context(), r, s, st, in, func(ev session.Event) {
		mu.Lock()
		defer mu.Unlock()
		evs = append(evs, ev)
	})
	content := ""
	if out.Result != nil {
		content = out.Result.Content
	}
	mu.Lock()
	defer mu.Unlock()
	return out, slices.Clone(evs), content, err
}

// tc is the call id of tool with args.
func tc(id, tool, args string) callIn {
	return callIn{Tool: message.ToolCall{ID: id, Name: tool, Arguments: args}}
}

// acme is the knowledge scope of the tests' sessions.
var acme = knowledge.Namespace{{Name: "org", Value: "acme"}}

// notesMind is a brain of notes in memory, with a graph when graph is set.
func notesMind(t *testing.T, graph bool) *brain.Engine {
	t.Helper()
	opts := []brain.EngineOption{brain.WithKinds(knowledge.KindSpec{Kind: "note", Description: "A note."})}
	if graph {
		opts = append(opts, brain.WithGraph(brain.NewMemoryGraph(brain.MemoryGraphOptions{})))
	}
	b, err := brain.NewEngine(brain.NewMemoryStore(), opts...)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// noting is an agent host whose agent support saves notes without a plan,
// and calls tools.
func noting(tools ...*tacklr.Tool) tacklr.AgentHost {
	agent := tacklr.HostedAgent{Name: "support", Default: true, Model: "main", BuiltinsDisabled: []string{"plan"}}
	for _, tool := range tools {
		agent.Tools = append(agent.Tools, tool.Name())
	}
	return tacklr.AgentHost{Tools: tools, Agents: []tacklr.HostedAgent{agent}, Knowledge: &tacklr.Knowledge{
		Store: tacklr.KnowledgeBackend{Kind: "memory"}, Graph: &tacklr.KnowledgeBackend{Kind: "memory"}, Namespace: acme, Kinds: knowledge.KindCatalog{"note": {Kind: "note", Description: "A note."}}, WriteKinds: []string{"note"},
	}}
}

// idOf is the id of the record a save result holds.
func idOf(t *testing.T, result string) string {
	t.Helper()
	var saved struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(result), &saved); err != nil || saved.ID == "" {
		t.Fatalf("save result %q holds no record: %v", result, err)
	}
	return saved.ID
}

// TestHostedTools_theKnowledgeToolsWorkTheSessionsScope: an agent host
// with knowledge gives its agents save, link, search, related and open
// over the engine's brain, within the session's scope: a save's
// namespace narrows the scope, search finds the agent's records, near a
// record or within it, more pages a search on, related follows a link,
// open reads a record in full, and a namespace outside the scope is
// refused.
func TestHostedTools_theKnowledgeToolsWorkTheSessionsScope(t *testing.T) {
	t.Parallel()
	// Arrange
	r := hostedIn(t, noting(), notesMind(t, true))
	st := state{Scope: brain.Scope{Namespace: acme}}
	results := map[string]string{}
	run := func(id, tool, args string) {
		in := tc(id, tool, args)
		out, _, content, err := runIn(t, r, st, in, recording(t))
		if err != nil {
			t.Fatal(err)
		}
		results[id], st = content, committed(t, r, st, in, out)
	}

	// Act
	run("s1", "save", `{"kind":"note","title":"Alpha","content":"alpha launch"}`)
	run("s2", "save", `{"kind":"note","title":"Bravo","content":"bravo launch","namespace":[{"name":"team","value":"red"}]}`)
	alpha := idOf(t, results["s1"])
	run("l1", "link", fmt.Sprintf(`{"from":%q,"to":%q,"relation":"about"}`, alpha, idOf(t, results["s2"])))
	run("q1", "search", `{"query":"launch","limit":1}`)
	run("q3", "search", `{"query":"launch","limit":1,"more":true}`)
	run("r1", "related", fmt.Sprintf(`{"ref":%q,"kind":"note"}`, alpha))
	run("o1", "open", fmt.Sprintf(`{"ref":%q}`, alpha))
	run("q2", "search", `{"query":"launch","namespace":[{"name":"org","value":"beta"}]}`)
	run("q4", "search", fmt.Sprintf(`{"query":"launch","near":{"ref":%q}}`, alpha))
	run("q5", "search", fmt.Sprintf(`{"query":"launch","within":%q}`, alpha))

	// Assert
	if !strings.Contains(results["l1"], `"linked": true`) || !strings.Contains(results["r1"], "Bravo") || !strings.Contains(results["o1"], "alpha launch") {
		t.Fatalf("link %q, related %q, open %q; want the link, Bravo related and Alpha in full", results["l1"], results["r1"], results["o1"])
	}
	pages := results["q1"] + results["q3"]
	if !strings.Contains(pages, "Alpha") || !strings.Contains(pages, "Bravo") || strings.Contains(results["q1"], "Alpha") == strings.Contains(results["q1"], "Bravo") {
		t.Fatalf("search %q, then more %q; want Alpha and Bravo a page each", results["q1"], results["q3"])
	}
	if !strings.Contains(results["q4"], "Bravo") || !strings.HasPrefix(results["q5"], "{") || !strings.Contains(results["q2"], "outside host scope") {
		t.Fatalf("near Alpha %q, within it %q, outside the scope %q; want Bravo near it, a page within it, and the outside refused", results["q4"], results["q5"], results["q2"])
	}
}

// knowledgeProbe is a tool of the agent host that sends the knowledge request
// body of its op as the model gives it.
var knowledgeProbe = tacklr.NewTool(tacklr.ToolConfig{Name: "probe", Access: tacklr.ToolReadAccess, Handler: func(ctx context.Context, args struct {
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

// TestHostedTools_aKnowledgeRequestTheBrainCannotServeFailsItsCall: a
// knowledge request outside the session's scope, of a record, file or
// filter the brain cannot resolve, for more of no page, of a kind the
// agent host may not save, or a link without a graph fails its call with
// what is wrong.
func TestHostedTools_aKnowledgeRequestTheBrainCannotServeFailsItsCall(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		graph    bool
		op, body string
		want     string
	}{
		"a namespace outside the scope":   {true, "search", `{"query":"x","namespace":[{"name":"org","value":"beta"}]}`, "outside host scope"},
		"a filter that does not decode":   {true, "search", `{"query":"x","filters":{"title":{"nope":1}}}`, `filter "title" must be a string or list of strings`},
		"an unknown within":               {true, "search", `{"query":"x","within":"nope"}`, "within: "},
		"an unknown near":                 {true, "search", `{"query":"x","near":{"ref":"nope"}}`, "near.ref: "},
		"more of no page":                 {true, "search", `{"query":"x","more":true}`, "no more results; call probe again without more"},
		"an unknown ref to open":          {true, "open", `{"ref":"nope"}`, "ref: "},
		"a record that does not exist":    {true, "open", fmt.Sprintf(`{"ref":%q}`, uuid.NewString()), "object not found"},
		"an unknown ref to relate":        {true, "related", `{"ref":"nope"}`, "ref: "},
		"a kind the agent may not save":   {true, "save", `{"object":{"kind":"memo","title":"t"}}`, `kind "memo" cannot be saved; kinds: note`},
		"an id that is no UUID":           {true, "save", `{"object":{"kind":"note","title":"t","id":"x"}}`, "id must be a UUID"},
		"an unknown from":                 {true, "link", `{"from":"nope","to":"KNOWN","relation":"about"}`, "from: "},
		"an unknown to":                   {true, "link", `{"from":"KNOWN","to":"nope","relation":"about"}`, "to: "},
		"a link in a brain with no graph": {false, "link", `{"from":"KNOWN","to":"KNOWN","relation":"about"}`, "the engine's brain has no graph to link in"},
	}
	for name, c := range cases {
		// Arrange
		r := hostedIn(t, noting(knowledgeProbe), notesMind(t, c.graph))
		st := state{Scope: brain.Scope{Namespace: acme}}
		_, _, saved, err := runIn(t, r, st, tc("s1", "save", `{"kind":"note","title":"Known"}`), recording(t))
		if err != nil {
			t.Fatal(err)
		}
		args, _ := json.Marshal(map[string]any{"op": c.op, "body": json.RawMessage(strings.ReplaceAll(c.body, "KNOWN", idOf(t, saved)))})

		// Act
		_, _, got, err := runIn(t, r, st, tc("p1", "probe", string(args)), recording(t))

		// Assert
		if err != nil || !strings.Contains(got, c.want) {
			t.Errorf("%s: %q %v; want the probe failed with %q", name, got, err, c.want)
		}
	}
}

// TestHostedTools_onlyAToolThatUsesTheSandboxRunsScripts: on an agent
// host with a sandbox, a script run of a tool that does not use the
// sandbox is a protocol violation that fails its call.
func TestHostedTools_onlyAToolThatUsesTheSandboxRunsScripts(t *testing.T) {
	t.Parallel()
	// Arrange
	ca := testtls.NewAuthority(t)
	cert, key := ca.ClientPEM(t)
	peek := tacklr.NewTool(tacklr.ToolConfig{Name: "peek", Handler: func(ctx context.Context, cc *tacklr.CallContext) (string, error) {
		_, err := cc.RunScript(ctx, "ls")
		return "", err
	}})
	r := hostedIn(t, tacklr.AgentHost{Tools: []*tacklr.Tool{peek}, Sandbox: &tacklr.Sandbox{Supervisors: []tacklr.SandboxSupervisor{{Address: "sbx-1:7443", CA: ca.PEM(), Cert: cert, Key: key}}}}, nil)

	// Act
	_, _, got, err := runIn(t, r, state{}, tc("p1", "peek", "{}"), recording(t))

	// Assert
	if err != nil || !strings.Contains(got, `protocol violation: a call cannot send "sandbox.run"`) {
		t.Fatalf("peek = %q %v; want the call failed with the violation", got, err)
	}
}

// TestHostedTools_anAskParksTheCallWhichRunsAgainWithTheAnswer: an agent
// host tool that asks its user parks its call on the question, and the
// user's answer runs it again from the top, where its side effect
// returns its record and Ask the answer.
func TestHostedTools_anAskParksTheCallWhichRunsAgainWithTheAnswer(t *testing.T) {
	t.Parallel()
	// Arrange
	var looked, runs atomic.Int32
	pick := tacklr.NewTool(tacklr.ToolConfig{Name: "pick", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		runs.Add(1)
		n, err := tacklr.SideEffect(cc, "look", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int32, error) { return looked.Add(1), nil })
		if err != nil {
			return "", err
		}
		choices := []string{"Ops", "Sales"}
		ans, err := cc.Ask(session.QuestionAsk{Text: "Which account?", Choices: choices})
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("picked %s after look %d", choices[*ans.Choice], n), nil
	}})
	r := hostedIn(t, noting(pick), nil)
	log := recording(t)
	asked, _, _, askErr := runIn(t, r, state{}, tc("p1", "pick", "{}"), log)
	answer := tc("p1", "pick", "{}")
	answer.Answer = &session.Answer{Choice: new(1)}

	// Act
	_, _, got, err := runIn(t, r, state{}, answer, log)

	// Assert
	if askErr != nil || asked.Ask == nil || asked.Ask.Question == nil || asked.Ask.Question.Text != "Which account?" || !slices.Equal(asked.Ask.Question.Choices, []string{"Ops", "Sales"}) {
		t.Fatalf("the call ended %+v %v; want the question asked", asked, askErr)
	}
	if err != nil || got != "picked Sales after look 1" || runs.Load() != 2 || looked.Load() != 1 {
		t.Fatalf("result %q %v after %d runs, %d looks; want the call run again with the answer and the look's record", got, err, runs.Load(), looked.Load())
	}
}

// TestHostedTools_aToolSetsAndReadsThePlan: an agent host tool's plan is
// the call's plan write, with its effect, and the next call reads the
// committed plan and advances it.
func TestHostedTools_aToolSetsAndReadsThePlan(t *testing.T) {
	t.Parallel()
	// Arrange
	plan := tacklr.NewTool(tacklr.ToolConfig{Name: "plan", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		todos := []tacklr.Todo{{Title: "a", Status: tacklr.TodoStatusInProgress}, {Title: "b", Status: tacklr.TodoStatusPending}}
		return "planned", cc.SetPlan(tacklr.Plan{Todos: todos, Document: "the plan"}, tacklr.PlanEffectInstall)
	}})
	advance := tacklr.NewTool(tacklr.ToolConfig{Name: "advance", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		p := cc.Plan()
		p.Todos[0].Status, p.Todos[1].Status = tacklr.TodoStatusCompleted, tacklr.TodoStatusInProgress
		return fmt.Sprintf("advanced %q", p.Document), cc.SetPlan(p, tacklr.PlanEffectHandoff)
	}})
	r := hostedIn(t, noting(plan, advance), nil)
	planned, _, _, err := runIn(t, r, state{}, tc("p1", "plan", "{}"), recording(t))
	if err != nil {
		t.Fatal(err)
	}
	st := state{Todos: planned.Writes.Plan.Todos, Document: planned.Writes.Plan.Document}

	// Act
	advanced, _, got, err := runIn(t, r, st, tc("a1", "advance", "{}"), recording(t))

	// Assert
	want := []agenthost.Todo{{Title: "a", Status: agenthost.TodoCompleted}, {Title: "b", Status: agenthost.TodoInProgress}}
	if p := planned.Writes.Plan; p.Effect != planEffectInstall || len(p.Todos) != 2 {
		t.Fatalf("the plan call wrote %+v; want the plan installed", p)
	}
	if p := advanced.Writes.Plan; err != nil || got != `advanced "the plan"` || p == nil || !reflect.DeepEqual(p.Todos, want) || p.Document != "the plan" || p.Effect != planEffectHandoff {
		t.Fatalf("result %q %v, plan %+v; want the plan read and handed off as %+v", got, err, advanced.Writes.Plan, want)
	}
}

// TestHostedTools_aToolStartsListsAndCancelsChildren: an agent host tool
// that spawns a specialist and blocks starts it and waits on it; one
// that lists the session's children and cancels them stops each; a
// specialist the session may not start is the model's to correct.
func TestHostedTools_aToolStartsListsAndCancelsChildren(t *testing.T) {
	t.Parallel()
	// Arrange
	delegate := tacklr.NewTool(tacklr.ToolConfig{Name: "delegate", Handler: func(args struct {
		Specialist string `json:"specialist"`
	}, cc *tacklr.CallContext) (string, error) {
		job, err := cc.Spawn(tacklr.Spawn{Specialist: args.Specialist, Task: "dig deep", Block: true})
		return "started " + job.Name, err
	}})
	kids := tacklr.NewTool(tacklr.ToolConfig{Name: "kids", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		var names []string
		for _, j := range cc.Children() {
			if err := cc.CancelChild(j.ID); err != nil {
				return "", err
			}
			names = append(names, j.Name)
		}
		return fmt.Sprintf("cancelled %v", names), nil
	}})
	b := noting(delegate, kids)
	b.Agents[0].Specialists = []string{"researcher"}
	b.Specialists = []tacklr.HostedSpecialist{{Name: "researcher", Model: "main"}}
	r := hostedIn(t, b, nil)
	running := tc("k1", "kids", "{}")
	running.Running = []Job{{ID: "s/j/researcher/1", Name: "researcher"}}

	// Act
	spawned, _, _, spawnErr := runIn(t, r, state{}, tc("d1", "delegate", `{"specialist":"researcher"}`), recording(t))
	_, _, unknown, unknownErr := runIn(t, r, state{}, tc("d2", "delegate", `{"specialist":"auditor"}`), recording(t))
	cancelled, _, listed, cancelErr := runIn(t, r, state{}, running, recording(t))

	// Assert
	if err := errors.Join(spawnErr, unknownErr, cancelErr); err != nil {
		t.Fatal(err)
	}
	if len(spawned.Starts) != 1 || spawned.Starts[0].Name != "researcher" || spawned.Starts[0].Task != "dig deep" || spawned.Await != spawned.Starts[0].ID {
		t.Fatalf("the spawn's outcome %+v; want the researcher started and awaited", spawned)
	}
	if !strings.Contains(unknown, `"auditor" is not a registered specialist`) || listed != "cancelled [researcher]" || !slices.Equal(cancelled.Cancels, []string{"s/j/researcher/1"}) {
		t.Fatalf("an unknown specialist %q, then %q cancelling %v; want the auditor refused and the researcher cancelled", unknown, listed, cancelled.Cancels)
	}
}

// TestHostedTools_theEngineDecidesWhatFollowsAFailedAttempt: an attempt
// that fails with a kind its Retry runs again runs again after the
// backoff, which subscribers see; one of any other kind ends the side
// effect with its error for the tool; one of a kind in FailOn fails the
// call whatever the tool returns; one whose credentials lapsed fails the
// call, for the session to wait for them; and a side effect key used
// twice in a run fails the call.
func TestHostedTools_theEngineDecidesWhatFollowsAFailedAttempt(t *testing.T) {
	t.Parallel()
	// Arrange
	failures := map[string]error{
		"flaky":   fmt.Errorf("gateway: %w", tacklr.ErrNetwork),
		"invalid": fmt.Errorf("bad card: %w", tacklr.ErrInvalid),
		"broken":  fmt.Errorf("ledger down: %w", tacklr.ErrFailed),
		"lapsed":  fmt.Errorf("crm refused the token: %w", credential.ErrExpired),
	}
	var mu sync.Mutex
	attempts := map[string]int{}
	charge := tacklr.NewTool(tacklr.ToolConfig{Name: "charge", Handler: func(_ context.Context, args struct {
		Card string `json:"card"`
	}, cc *tacklr.CallContext) (string, error) {
		retry := tacklr.Retry{Attempts: 2, Backoff: time.Millisecond, RetryOn: []tacklr.ErrorKind{tacklr.KindNetwork}, FailOn: []tacklr.ErrorKind{tacklr.KindFailed}}
		_, err := tacklr.SideEffect(cc, "charge", retry, func(context.Context, tacklr.Attempt) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			if attempts[args.Card]++; attempts[args.Card] == 1 {
				return "", failures[args.Card]
			}
			return "ok", nil
		})
		if err != nil && args.Card != "broken" {
			return "", err
		}
		if args.Card == "twice" {
			_, err = tacklr.SideEffect(cc, "charge", retry, func(context.Context, tacklr.Attempt) (string, error) { return "again", nil })
		}
		return "charged " + args.Card, err
	}})
	r := hostedIn(t, noting(charge), nil)
	charged := func(card string) ([]session.Event, string, error) {
		_, evs, got, err := runIn(t, r, state{}, tc("c-"+card, "charge", fmt.Sprintf(`{"card":%q}`, card)), recording(t))
		return evs, got, err
	}

	// Act
	flakyEvents, flaky, flakyErr := charged("flaky")
	_, invalid, invalidErr := charged("invalid")
	_, broken, brokenErr := charged("broken")
	_, _, lapsed := charged("lapsed")
	_, twice, twiceErr := charged("twice")

	// Assert
	retried := slices.ContainsFunc(flakyEvents, func(ev session.Event) bool {
		return ev.Type == session.EventRetrying && ev.Retrying != nil && ev.Retrying.Key == "charge" && ev.Retrying.Attempt == 1
	})
	if err := errors.Join(flakyErr, invalidErr, brokenErr, twiceErr); err != nil || flaky != "charged flaky" || !retried || attempts["flaky"] != 2 {
		t.Fatalf("flaky %q after %d attempts, retrying seen %v, %v; want it run again after its backoff", flaky, attempts["flaky"], retried, err)
	}
	if invalid != "charge: bad card: invalid" || broken != "charge: ledger down: failed" || attempts["invalid"] != 1 || attempts["broken"] != 1 {
		t.Fatalf("invalid %q, broken %q; want the side effect's error, and the call failed whatever the tool returned", invalid, broken)
	}
	if !errors.Is(lapsed, credential.ErrExpired) || !strings.Contains(twice, `side effect "charge" ran twice`) {
		t.Fatalf("a lapsed credential %v, a key used twice %q; want the call to fail expired, then invalid", lapsed, twice)
	}
}

// TestHostedTools_anInterruptDuringABackoffEndsTheCall: an interrupt
// while the engine waits the backoff of a side effect's failed attempt
// cancels the handler, whose side effect runs no further attempt, and
// the call ends interrupted.
func TestHostedTools_anInterruptDuringABackoffEndsTheCall(t *testing.T) {
	t.Parallel()
	// Arrange
	var attempts atomic.Int32
	cancelled := make(chan error, 1)
	block := tacklr.NewTool(tacklr.ToolConfig{Name: "block", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		_, err := tacklr.SideEffect(cc, "fetch", tacklr.Retry{Attempts: 2, Backoff: time.Hour}, func(context.Context, tacklr.Attempt) (string, error) {
			attempts.Add(1)
			return "", fmt.Errorf("gateway: %w", tacklr.ErrNetwork)
		})
		cancelled <- err
		return "", err
	}})
	r := hostedIn(t, noting(block), nil)
	ctx, interrupt := context.WithCancelCause(t.Context())
	defer interrupt(nil)

	// Act
	out, _, err := ranOn(ctx, r, recording(t), state{}, tc("b1", "block", "{}"), func(ev session.Event) {
		if ev.Type == session.EventRetrying {
			interrupt(errInterrupted)
		}
	})

	// Assert
	if err != nil || out.Result == nil || out.Result.Content != "block: interrupted by the user" || <-cancelled == nil || attempts.Load() != 1 {
		t.Fatalf("the call ended %+v %v after %d attempts; want one attempt, then the call interrupted", out.Result, err, attempts.Load())
	}
}
