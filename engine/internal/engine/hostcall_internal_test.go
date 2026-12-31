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

	"github.com/ryanaldo34/tacklr/engine/internal/brain"
	"github.com/ryanaldo34/tacklr/engine/internal/brain/storetest"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/frame"
	"github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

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
	cfg := brain.Config{Kinds: []knowledge.KindSpec{{Kind: "note", Description: "A note."}}}
	if graph {
		cfg.Graph = brain.NewMemoryGraph(brain.MemoryGraphOptions{})
	}
	b, err := brain.NewEngine(brain.NewMemoryStore(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// noting is the harness of session s of an agent host with knowledge of
// notes, whose agent support calls probe (relay), linked to an engine whose brain
// is mind, which has a graph when graph is set.
func noting(t *testing.T, mind *brain.Engine, graph bool) *harness {
	t.Helper()
	m := registrytest.Manifest("probe")
	m.Knowledge = &agenthost.Knowledge{Store: agenthost.Backend{Kind: "memory"}, Namespace: acme, Kinds: knowledge.KindCatalog{"note": {Kind: "note", Description: "A note."}}, WriteKinds: []string{"note"}}
	secrets := agenthost.Secrets{Brain: &agenthost.BrainSecrets{}}
	if graph {
		m.Knowledge.Graph = &agenthost.Backend{Kind: "memory"}
		secrets.Brain.Graph = &agenthost.DSN{}
	}
	return linked(t, agent{brain: mind, manifest: m, secrets: secrets, host: registrytest.Tools{Tools: map[string]func(registrytest.Call){"probe": relay}}}, turn{ID: "s"})
}

// relay is a tool of the agent host that sends the hook request its
// arguments name, {"type": ..., "body": ...}, and ends its call with the
// engine's result, or its error.
func relay(c registrytest.Call) {
	var req struct {
		Type string          `json:"type"`
		Body json.RawMessage `json:"body"`
	}
	_ = json.Unmarshal([]byte(c.Call.Arguments), &req)
	var got json.RawMessage
	if _, err := c.Ask("", req.Type, req.Body, &got); err != nil {
		_, _ = c.End(agenthost.End{Error: agenthost.ErrorOf(err)})
		return
	}
	_, _ = c.End(agenthost.End{Output: string(got)})
}

// probing is the call id of probe, the relay tool, sending the hook request typ with body.
func probing(id, typ, body string) callIn {
	args, _ := json.Marshal(map[string]any{"type": typ, "body": json.RawMessage(body)})
	return tc(id, "probe", string(args))
}

// idOf is the id of the record a knowledge.save result holds.
func idOf(t *testing.T, result string) string {
	t.Helper()
	var saved agenthost.Saved
	if err := json.Unmarshal([]byte(result), &saved); err != nil || saved.Object.ID.String() == "" {
		t.Fatalf("save result %q holds no record: %v", result, err)
	}
	return saved.Object.ID.String()
}

// TestHostedTools_theKnowledgeHooksWorkTheSessionsScope: an agent host
// with knowledge saves, links, searches, relates and opens records in
// the engine's brain within the session's scope: a save's namespace
// narrows the scope, search finds the agent's records, near a record or
// within it, more pages a search on, related follows a link, open reads
// a record in full, and a namespace outside the scope is refused.
func TestHostedTools_theKnowledgeHooksWorkTheSessionsScope(t *testing.T) {
	t.Parallel()
	// Arrange
	r := noting(t, notesMind(t, true), true)
	st := state{Scope: storetest.Scope(t, acme)}
	results := map[string]string{}
	run := func(id, typ, body string) {
		in := probing(id, typ, body)
		out, _, content, err := runIn(t, r, st, in, recording(t))
		if err != nil {
			t.Fatal(err)
		}
		results[id], st = content, committed(t, r, st, in, out)
	}

	// Act
	run("s1", agenthost.TypeKnowledgeSave, `{"object":{"kind":"note","title":"Alpha","content":"alpha launch"}}`)
	run("s2", agenthost.TypeKnowledgeSave, `{"object":{"kind":"note","title":"Bravo","content":"bravo launch"},"namespace":[{"name":"team","value":"red"}]}`)
	alpha := idOf(t, results["s1"])
	run("l1", agenthost.TypeKnowledgeLink, fmt.Sprintf(`{"from":%q,"to":%q,"relation":"about"}`, alpha, idOf(t, results["s2"])))
	run("q1", agenthost.TypeKnowledgeSearch, `{"query":"launch","limit":1}`)
	run("q3", agenthost.TypeKnowledgeSearch, `{"query":"launch","limit":1,"more":true}`)
	run("r1", agenthost.TypeKnowledgeRelated, fmt.Sprintf(`{"ref":%q,"kind":"note"}`, alpha))
	run("o1", agenthost.TypeKnowledgeOpen, fmt.Sprintf(`{"ref":%q}`, alpha))
	run("q2", agenthost.TypeKnowledgeSearch, `{"query":"launch","namespace":[{"name":"org","value":"beta"}]}`)
	run("q4", agenthost.TypeKnowledgeSearch, fmt.Sprintf(`{"query":"launch","near":{"ref":%q}}`, alpha))
	run("q5", agenthost.TypeKnowledgeSearch, fmt.Sprintf(`{"query":"launch","within":%q}`, alpha))

	// Assert
	if !strings.Contains(results["l1"], alpha) || !strings.Contains(results["r1"], "Bravo") || !strings.Contains(results["o1"], "alpha launch") {
		t.Fatalf("link %q, related %q, open %q; want the link, Bravo related and Alpha in full", results["l1"], results["r1"], results["o1"])
	}
	pages := results["q1"] + results["q3"]
	if !strings.Contains(pages, "Alpha") || !strings.Contains(pages, "Bravo") || strings.Contains(results["q1"], "Alpha") == strings.Contains(results["q1"], "Bravo") {
		t.Fatalf("search %q, then more %q; want Alpha and Bravo a page each", results["q1"], results["q3"])
	}
	if !strings.Contains(results["q4"], "Bravo") || !strings.Contains(results["q5"], `"results"`) || !strings.Contains(results["q2"], "outside host scope") {
		t.Fatalf("near Alpha %q, within it %q, outside the scope %q; want Bravo near it, a page within it, and the outside refused", results["q4"], results["q5"], results["q2"])
	}
}

// TestHostedTools_aKnowledgeRequestTheBrainCannotServeFailsItsCall: a
// knowledge request of a ref or filter the brain cannot resolve, for more
// of no page, of a kind the agent host may not save, or a link without a
// graph fails its call with what is wrong.
func TestHostedTools_aKnowledgeRequestTheBrainCannotServeFailsItsCall(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		graph     bool
		typ, body string
		want      string
	}{
		"a filter that does not decode":   {true, agenthost.TypeKnowledgeSearch, `{"query":"x","filters":{"title":{"nope":1}}}`, `filter "title" must be a string or list of strings`},
		"an unknown within":               {true, agenthost.TypeKnowledgeSearch, `{"query":"x","within":"nope"}`, "within: "},
		"an unknown near":                 {true, agenthost.TypeKnowledgeSearch, `{"query":"x","near":{"ref":"nope"}}`, "near.ref: "},
		"more of no page":                 {true, agenthost.TypeKnowledgeSearch, `{"query":"x","more":true}`, "no more results; call probe again without more"},
		"an unknown ref to open":          {true, agenthost.TypeKnowledgeOpen, `{"ref":"nope"}`, "ref: "},
		"an unknown ref to relate":        {true, agenthost.TypeKnowledgeRelated, `{"ref":"nope"}`, "ref: "},
		"a kind the agent may not save":   {true, agenthost.TypeKnowledgeSave, `{"object":{"kind":"memo","title":"t"}}`, `kind "memo" cannot be saved; kinds: note`},
		"an id that is no UUID":           {true, agenthost.TypeKnowledgeSave, `{"object":{"kind":"note","title":"t","id":"x"}}`, "id must be a UUID"},
		"an unknown from":                 {true, agenthost.TypeKnowledgeLink, `{"from":"nope","to":"KNOWN","relation":"about"}`, "from: "},
		"an unknown to":                   {true, agenthost.TypeKnowledgeLink, `{"from":"KNOWN","to":"nope","relation":"about"}`, "to: "},
		"a link in a brain with no graph": {false, agenthost.TypeKnowledgeLink, `{"from":"KNOWN","to":"KNOWN","relation":"about"}`, "links need a graph"},
	}
	for name, c := range cases {
		// Arrange
		r := noting(t, notesMind(t, c.graph), c.graph)
		st := state{Scope: storetest.Scope(t, acme)}
		_, _, saved, err := runIn(t, r, st, probing("s1", agenthost.TypeKnowledgeSave, `{"object":{"kind":"note","title":"Known"}}`), recording(t))
		if err != nil {
			t.Fatal(err)
		}

		// Act
		_, _, got, err := runIn(t, r, st, probing("p1", c.typ, strings.ReplaceAll(c.body, "KNOWN", idOf(t, saved))), recording(t))

		// Assert
		if err != nil || !strings.Contains(got, c.want) {
			t.Errorf("%s: %q %v; want the probe failed with %q", name, got, err, c.want)
		}
	}
}

// TestHostedTools_onlyAToolThatUsesTheSandboxRunsScripts: a script run of
// a tool that does not use the sandbox is a protocol violation that
// fails its call.
func TestHostedTools_onlyAToolThatUsesTheSandboxRunsScripts(t *testing.T) {
	t.Parallel()
	// Arrange
	r := runner(t, map[string]func(registrytest.Call){"peek": func(c registrytest.Call) {
		_, _ = c.Ask("", agenthost.TypeSandboxRun, agenthost.Script{Script: "ls"}, new(agenthost.Ran))
		for {
			if _, err := c.Recv(); err != nil {
				return
			}
		}
	}})

	// Act
	_, _, got, err := runIn(t, r, state{}, tc("p1", "peek", "{}"), recording(t))

	// Assert
	if err != nil || !strings.Contains(got, `protocol violation: a call cannot send "sandbox.run"`) {
		t.Fatalf("peek = %q %v; want the call failed with the violation", got, err)
	}
}

// endErr is err as a call's end gives it, nil for none.
func endErr(err error) *agenthost.Error {
	if err == nil {
		return nil
	}
	return agenthost.ErrorOf(err)
}

// begin begins the side effect key of the call's run, and is its logged
// value, or ok with none.
func begin(t *testing.T, c registrytest.Call, key string, retry agenthost.Retry) (json.RawMessage, bool) {
	var start agenthost.EffectStart
	if _, err := c.Ask("", agenthost.TypeEffectBegin, agenthost.EffectBegin{Key: key, Retry: retry}, &start); err != nil {
		t.Error(err)
	}
	if start.Record != nil {
		return start.Record.Value, false
	}
	return nil, true
}

// TestHostedTools_anAskParksTheCallWhichRunsAgainWithTheAnswer: a call
// that asks its user parks on the question, and the user's answer runs
// it again from the top, with the answer, where its side effect returns
// its record.
func TestHostedTools_anAskParksTheCallWhichRunsAgainWithTheAnswer(t *testing.T) {
	t.Parallel()
	// Arrange
	var looked, runs atomic.Int32
	r := runner(t, map[string]func(registrytest.Call){"pick": func(c registrytest.Call) {
		runs.Add(1)
		look, ok := begin(t, c, "look", agenthost.Retry{})
		if ok {
			look = json.RawMessage(fmt.Sprint(looked.Add(1)))
			_, _ = c.Ask("", agenthost.TypeEffectEnd, agenthost.EffectEnd{Key: "look", Value: look}, new(struct{}))
		}
		if c.Open.Answer == nil {
			_, _ = c.Ask("", agenthost.TypeAsk, agenthost.Question{Text: "Which account?", Choices: []string{"Ops", "Sales"}}, new(struct{}))
			_, _ = c.End(agenthost.End{})
			return
		}
		_, _ = c.End(agenthost.End{Output: fmt.Sprintf("picked %d after look %s", *c.Open.Answer.Choice, look)})
	}})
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
	if err != nil || got != "picked 1 after look 1" || runs.Load() != 2 || looked.Load() != 1 {
		t.Fatalf("result %q %v after %d runs, %d looks; want the call run again with the answer and the look's record", got, err, runs.Load(), looked.Load())
	}
}

// TestHostedTools_aToolSetsAndReadsThePlan: a call's plan is its plan
// write, with its effect, and the next call reads the committed plan and
// advances it.
func TestHostedTools_aToolSetsAndReadsThePlan(t *testing.T) {
	t.Parallel()
	// Arrange
	r := runner(t, map[string]func(registrytest.Call){
		"plan": func(c registrytest.Call) {
			todos := []agenthost.Todo{{Title: "a", Status: agenthost.TodoInProgress}, {Title: "b", Status: agenthost.TodoPending}}
			_, err := c.Ask("", agenthost.TypePlanSet, agenthost.PlanSet{Plan: agenthost.Plan{Todos: todos, Document: "the plan"}, Effect: agenthost.EffectInstall}, new(struct{}))
			_, _ = c.End(agenthost.End{Output: "planned", Error: endErr(err)})
		},
		"advance": func(c registrytest.Call) {
			var p agenthost.Plan
			_, _ = c.Ask("", agenthost.TypePlanGet, struct{}{}, &p)
			p.Todos[0].Status, p.Todos[1].Status = agenthost.TodoCompleted, agenthost.TodoInProgress
			_, err := c.Ask("", agenthost.TypePlanSet, agenthost.PlanSet{Plan: p, Effect: agenthost.EffectHandoff}, new(struct{}))
			_, _ = c.End(agenthost.End{Output: fmt.Sprintf("advanced %q", p.Document), Error: endErr(err)})
		},
	})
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

// TestHostedTools_aToolStartsListsAndCancelsChildren: a call that spawns
// a specialist and blocks starts it and waits on it; one that lists the
// session's children and cancels them stops each; a specialist the
// session may not start is the model's to correct.
func TestHostedTools_aToolStartsListsAndCancelsChildren(t *testing.T) {
	t.Parallel()
	// Arrange
	m := registrytest.Manifest("delegate", "kids")
	m.Agents[0].Specialists = []string{"researcher"}
	m.Specialists = []agenthost.Specialist{{Name: "researcher", Model: "main"}}
	r := linked(t, agent{manifest: m, host: registrytest.Tools{Tools: map[string]func(registrytest.Call){
		"delegate": func(c registrytest.Call) {
			var args agenthost.Spawn
			_ = json.Unmarshal([]byte(c.Call.Arguments), &args)
			var child hostapi.Job
			_, err := c.Ask("", agenthost.TypeChildrenSpawn, agenthost.Spawn{Specialist: args.Specialist, Task: "dig deep", Block: true}, &child)
			_, _ = c.End(agenthost.End{Output: "started " + child.Name, Error: endErr(err)})
		},
		"kids": func(c registrytest.Call) {
			var children agenthost.Children
			_, _ = c.Ask("", agenthost.TypeChildrenList, struct{}{}, &children)
			var names []string
			for _, j := range children.Running {
				_, _ = c.Ask("", agenthost.TypeChildrenCancel, agenthost.ChildID{ID: j.ID}, new(struct{}))
				names = append(names, j.Name)
			}
			_, _ = c.End(agenthost.End{Output: fmt.Sprintf("cancelled %v", names)})
		},
	}}}, turn{ID: "s"})
	running := tc("k1", "kids", "{}")
	running.Running = []hostapi.Job{{ID: "s/j/researcher/1", Name: "researcher"}}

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
	if !strings.Contains(unknown, `"auditor" is not one of the agent's specialists`) || listed != "cancelled [researcher]" || !slices.Equal(cancelled.Cancels, []string{"s/j/researcher/1"}) {
		t.Fatalf("an unknown specialist %q, then %q cancelling %v; want the auditor refused and the researcher cancelled", unknown, listed, cancelled.Cancels)
	}
}

// TestHostedTools_anInterruptDuringABackoffEndsTheCall: an interrupt
// while the engine waits the backoff of a side effect's failed attempt
// ends the call interrupted, with its stream reset before the backoff's
// answer.
func TestHostedTools_anInterruptDuringABackoffEndsTheCall(t *testing.T) {
	t.Parallel()
	// Arrange
	verdict := make(chan error, 1)
	r := runner(t, map[string]func(registrytest.Call){"block": func(c registrytest.Call) {
		begin(t, c, "fetch", agenthost.Retry{Attempts: 2, BackoffMS: int(time.Hour / time.Millisecond)})
		_, err := c.Ask("", agenthost.TypeEffectFail, agenthost.EffectFail{Key: "fetch", Kind: "network", Text: "gateway"}, new(agenthost.Verdict))
		verdict <- err
	}})
	ctx, interrupt := context.WithCancelCause(t.Context())
	defer interrupt(nil)

	// Act
	out, _, err := ranOn(ctx, r, recording(t), state{}, tc("b1", "block", "{}"), func(ev session.Event) {
		if ev.Type == session.EventRetrying {
			interrupt(errInterrupted)
		}
	})

	// Assert
	if err != nil || out.Result == nil || out.Result.Content != "block: interrupted by the user" || <-verdict == nil {
		t.Fatalf("the call ended %+v %v; want it interrupted before the backoff's answer", out.Result, err)
	}
}

// TestHostedTools_aCallTheAgentHostRefusesOrBreaksTheProtocolOfFailsForTheModel:
// a call of a tool the agent host refused is the unknown-tool correction;
// a call whose agent host sends a frame a call cannot send, or whose
// middleware answers with what is no instruction or with an instruction
// of no kind, fails, naming the violation.
func TestHostedTools_aCallTheAgentHostRefusesOrBreaksTheProtocolOfFailsForTheModel(t *testing.T) {
	t.Parallel()
	// Arrange
	m := registrytest.Manifest("ghost", "rogue", "guarded", "stray")
	m.Tools[2].Middleware.Before, m.Tools[3].Middleware.Before = true, true
	r := linked(t, agent{manifest: m, host: registrytest.Tools{
		Tools: map[string]func(registrytest.Call){
			"rogue": func(c registrytest.Call) {
				_ = c.Notify("", "teleport", struct{}{})
				for {
					if _, err := c.Recv(); err != nil {
						return
					}
				}
			},
			"guarded": func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "ran"}) },
			"stray":   func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "ran"}) },
		},
		Middleware: func(_ string, inv agenthost.Invocation) (any, *agenthost.Error) {
			if inv.Tool == "stray" {
				return agenthost.Instructions{Instructions: []agenthost.Instruction{{Kind: "teleport"}}}, nil
			}
			return map[string]int{"teleport": 1}, nil
		},
	}}, turn{ID: "s"})

	// Act
	refused := text(ran(t, r, state{}, tc("g1", "ghost", "{}")))
	rogue := text(ran(t, r, state{}, tc("r1", "rogue", "{}")))
	guarded := text(ran(t, r, state{}, tc("m1", "guarded", "{}")))
	stray := text(ran(t, r, state{}, tc("s1", "stray", "{}")))

	// Assert
	if !strings.HasPrefix(refused, "ghost: not found. That is not a registered tool") ||
		!strings.Contains(rogue, `protocol violation: a call cannot send "teleport"`) ||
		!strings.Contains(guarded, "protocol violation") || !strings.Contains(stray, `protocol violation: the agent host's middleware gave instruction "teleport"`) {
		t.Fatalf("results %q, %q, %q, %q; want the unknown-tool correction and three violations", refused, rogue, guarded, stray)
	}
}

// TestHostedTools_aCallLargerThanTheLinkTakesFailsForTheModel: a call
// whose open, or its Before middleware's invocation, is larger than the
// link takes fails with that error at once.
func TestHostedTools_aCallLargerThanTheLinkTakesFailsForTheModel(t *testing.T) {
	t.Parallel()
	// Arrange
	m := registrytest.Manifest("plain", "guarded")
	m.Tools[1].Middleware.Before = true
	ends := func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "ran"}) }
	r := linked(t, agent{manifest: m, host: registrytest.Tools{
		Tools:      map[string]func(registrytest.Call){"plain": ends, "guarded": ends},
		Middleware: func(string, agenthost.Invocation) (any, *agenthost.Error) { return agenthost.Instructions{}, nil },
	}}, turn{ID: "s"})
	args := `{"x":"` + strings.Repeat("x", agenthost.MaxMessage) + `"}`

	// Act
	plain := text(ran(t, r, state{}, tc("p1", "plain", args)))
	guarded := text(ran(t, r, state{}, tc("g1", "guarded", args)))

	// Assert
	if !strings.Contains(plain, frame.ErrTooLarge.Error()) || !strings.Contains(guarded, frame.ErrTooLarge.Error()) {
		t.Fatalf("results %.200q and %.200q; want each larger than the link takes", plain, guarded)
	}
}

// TestCallStream_aJobWhoseEndIsNotLoggedOrWhoseStreamIsResetIsLost: a
// job whose end the session did not log fails its run with why, and a
// run of it again on its call's stream is lost, as is a job whose stream
// is reset: the session runs either again from its call.
func TestCallStream_aJobWhoseEndIsNotLoggedOrWhoseStreamIsResetIsLost(t *testing.T) {
	t.Parallel()
	// Arrange
	errRefused := errors.New("refused")
	queues := func(job func(c registrytest.Call)) func(registrytest.Call) {
		return func(c registrytest.Call) {
			_, _ = c.Ask("", agenthost.TypeJobQueue, agenthost.Key{Key: "ci"}, new(agenthost.Queued))
			if logged, err := c.End(agenthost.End{Output: "queued"}); err == nil && len(logged.Start) == 1 {
				job(c)
			}
		}
	}
	r := runner(t, map[string]func(registrytest.Call){
		"build": queues(func(c registrytest.Call) { _ = c.EndJob("ci", agenthost.End{Output: "built"}) }),
		"lose":  queues(func(c registrytest.Call) { c.Reset() }),
	})
	runJob := func(tool string, end func(string, error) error) (*callStream, error) {
		out, l, err := ranOn(t.Context(), r, recording(t), state{}, tc("c1", tool, "{}"), func(session.Event) {})
		if err != nil {
			t.Fatal(err)
		}
		l.logged(t.Context(), true, out.Queued)
		ctx, stop := context.WithCancelCause(t.Context())
		defer stop(nil)
		return l, l.job(ctx, "ci", stop, end)
	}

	// Act
	l, refused := runJob("build", func(string, error) error { return errRefused })
	again := l.job(t.Context(), "ci", func(error) {}, func(string, error) error { return nil })
	_, reset := runJob("lose", func(string, error) error { return nil })

	// Assert
	if !errors.Is(refused, errRefused) || !errors.Is(again, registry.ErrLost) || !errors.Is(reset, registry.ErrLost) {
		t.Fatalf("a refused end %v, then its job again %v, a reset job %v; want the refusal, then both lost", refused, again, reset)
	}
}

// TestCallStream_aCancelledJobIsCancelledOnItsStream: a job cancelled
// while another job of its call runs is cancelled on the call's stream;
// the last one's cancel resets it.
func TestCallStream_aCancelledJobIsCancelledOnItsStream(t *testing.T) {
	t.Parallel()
	// Arrange
	cancelled := make(chan []string, 1)
	r := runner(t, map[string]func(registrytest.Call){"build": func(c registrytest.Call) {
		for _, key := range []string{"ci", "lint"} {
			_, _ = c.Ask("", agenthost.TypeJobQueue, agenthost.Key{Key: key}, new(agenthost.Queued))
		}
		_, _ = c.End(agenthost.End{Output: "queued"})
		var got []string
		for {
			e, err := c.Recv()
			if err != nil {
				cancelled <- got
				return
			}
			if e.Type == agenthost.TypeJobCancel {
				got = append(got, e.Job)
			}
		}
	}})
	out, l, err := ranOn(t.Context(), r, recording(t), state{}, tc("c1", "build", "{}"), func(session.Event) {})
	if err != nil {
		t.Fatal(err)
	}
	l.logged(t.Context(), true, out.Queued)
	stopped, stop := context.WithCancelCause(t.Context())
	stop(nil)

	// Act
	for _, key := range []string{"ci", "lint"} {
		_ = l.job(stopped, key, func(error) {}, func(string, error) error { return nil })
	}

	// Assert
	if got := <-cancelled; !slices.Equal(got, []string{"ci"}) {
		t.Fatalf("cancelled on the stream %q; want ci, then the stream reset", got)
	}
}
