package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/engine/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// researching is a manifest whose agent calls own and may spawn the
// researcher specialist, which calls its; each of their tools may run in
// parallel with others.
func researching(own, its []string) agenthost.Manifest {
	m := registrytest.Manifest(own...)
	for _, name := range its {
		if !slices.Contains(own, name) {
			m.Tools = append(m.Tools, registrytest.Tool(name))
		}
	}
	m.Agents[0].Specialists = []string{"researcher"}
	m.Agents[0].Prompt = []agenthost.Section{{Name: "role", Text: "You support."}}
	m.Specialists = []agenthost.Specialist{{Name: "researcher", Model: "main", Prompt: []agenthost.Section{{Name: "role", Text: "You research."}}, Tools: its}}
	return m
}

// queue is a tool of the agent host that queues the job key and ends its
// call with "queued" and the job's id; once the engine starts the job, it
// runs it with run, whose result is the job's end.
func queue(key string, run func(c registrytest.Call) agenthost.End) func(registrytest.Call) {
	return func(c registrytest.Call) {
		var q agenthost.Queued
		if _, err := c.Ask("", agenthost.TypeJobQueue, agenthost.Key{Key: key}, &q); err != nil {
			_, _ = c.End(agenthost.End{Error: agenthost.ErrorOf(err)})
			return
		}
		logged, err := c.End(agenthost.End{Output: "queued " + q.ID})
		if err != nil || !slices.Contains(logged.Start, key) {
			return
		}
		_ = c.EndJob(key, run(c))
	}
}

// spawns is the agent host's spawn_specialist: it starts the specialist
// on task, with fork, waiting for it with block, and ends its call naming
// it when it does not wait.
func spawns(specialist, task string, fork, block bool) func(registrytest.Call) {
	return func(c registrytest.Call) {
		var child hostapi.Job
		_, err := c.Ask("", agenthost.TypeChildrenSpawn, agenthost.Spawn{Specialist: specialist, Task: task, Fork: fork, Block: block}, &child)
		end := agenthost.End{Error: errorOf(err)}
		if err == nil && !block {
			end.Output = fmt.Sprintf("Specialist %s started", child.ID)
		}
		_, _ = c.End(end)
	}
}

// TestEngine_aQueuedJobRunsWhileTheModelGoesOnAndItsOutputArrivesAsAMessage:
// a tool that queues a job returns at once and the model goes on while the
// job runs; a job whose agent host stream is reset runs again from its
// call. The session's running specialist and job are its jobs, the job's
// progress reaches the subscribers, its finished turn ends once they did,
// and the job's output arrives as a message.
func TestEngine_aQueuedJobRunsWhileTheModelGoesOnAndItsOutputArrivesAsAMessage(t *testing.T) {
	t.Parallel()
	// Arrange
	release := make(chan struct{})
	let := sync.OnceFunc(func() { close(release) })
	t.Cleanup(let)
	running := make(chan struct{}, 2)
	wait := func() {
		running <- struct{}{}
		<-release
	}
	wentOn := make(chan struct{})
	goOn := sync.OnceFunc(func() { close(wentOn) })
	var mu sync.Mutex
	var seen []string
	var resets atomic.Int32
	model := openaitest.URL(t, func(_ context.Context, msgs []*message.Message, _ []string, ch chan<- openaitest.Chunk) {
		last := openaitest.LastMessage(msgs)
		mu.Lock()
		for _, m := range msgs {
			seen = append(seen, m.Content)
		}
		mu.Unlock()
		switch last.Content {
		case "child-task":
			wait()
			ch <- openaitest.Text("child-done")
		case "go":
			ch <- openaitest.Calls(
				openaitest.Call("sp1", "spawn_specialist", `{}`),
				openaitest.Call("ci1", "start", `{}`),
			)
		default:
			goOn()
			ch <- openaitest.Text("waiting")
		}
	})
	tools := map[string]func(registrytest.Call){
		"spawn_specialist": spawns("researcher", "child-task", false, false),
		"start": queue("ci", func(c registrytest.Call) agenthost.End {
			if resets.Add(1) == 1 {
				c.Reset()
				return agenthost.End{}
			}
			_ = c.Notify("ci", agenthost.TypeUpdate, agenthost.Update{Message: "compiling"})
			wait()
			return agenthost.End{Output: "built"}
		}),
	}
	e, _ := hosted(t, model, researching([]string{"spawn_specialist", "start"}, nil), registrytest.Tools{Tools: tools})
	ctx := t.Context()
	id := create(t, e, session.Create{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, "", session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-running
	<-running

	// Act
	jobs, err := e.Jobs(ctx, id)
	<-wentOn
	let()
	evs := untilEnd(t, sub)

	// Assert
	var names []string
	for _, j := range jobs {
		names = append(names, j.Name)
	}
	if err != nil || !slices.Equal(names, []string{"researcher", "ci"}) {
		t.Fatalf("jobs %+v %v; want the running specialist and job while the model goes on", jobs, err)
	}
	mu.Lock()
	defer mu.Unlock()
	built := fmt.Sprintf("Job %s/ci1/ci (ci) completed:\nbuilt", id)
	updated := slices.ContainsFunc(evs, func(ev session.Event) bool { return ev.Type == session.EventToolUpdate && ev.Content == "compiling" })
	if last(evs).Type != session.EventComplete || !slices.Contains(seen, built) || !updated {
		t.Fatalf("end %+v, the model saw %q, the job's update sent %v; want the update, %q, then the turn ended", last(evs), seen, updated, built)
	}
}

// echoesJobs is a model that calls build on "go", answers with the last
// message from a job once one arrived, and else waits.
func echoesJobs(t *testing.T) string {
	return openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch content := openaitest.LastMessage(msgs).Content; {
		case content == "go":
			return openaitest.Calls(openaitest.Call("c1", "build", `{}`))
		case strings.HasPrefix(content, "Job "):
			return openaitest.Text(content)
		}
		return openaitest.Text("waiting")
	})
}

// TestEngine_aJobThatEndsWithAnErrorFailsToTheModelOrWaitsForItsCredentials:
// a job that ends with an error ends failed, which the model is told; one
// whose credentials lapsed makes its session wait for them, as its status
// says.
func TestEngine_aJobThatEndsWithAnErrorFailsToTheModelOrWaitsForItsCredentials(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		err     *agenthost.Error
		until   session.EventType
		state   session.State
		result  string
		expired []string
	}{
		"an error":                {&agenthost.Error{Kind: "failed", Text: "broke"}, session.EventComplete, session.Complete, "/c1/compile (compile) failed:\nbroke", nil},
		"lapsed user credentials": {&agenthost.Error{Kind: "auth_expired", Text: "crm refused the token", Expired: []string{"crm"}}, session.EventExpired, session.Running, "", []string{"crm"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			build := queue("compile", func(registrytest.Call) agenthost.End { return agenthost.End{Error: tc.err} })
			e, _ := hosted(t, echoesJobs(t), registrytest.Manifest("build"), registrytest.Tools{Tools: map[string]func(registrytest.Call){"build": build}})
			ctx := t.Context()
			id := create(t, e, session.Create{})
			sub := subscribe(t, e, id)

			// Act
			if err := e.Prompt(ctx, id, "", session.Prompt{Text: "go"}); err != nil {
				t.Fatal(err)
			}
			until(t, sub, func(ev session.Event) bool { return ev.Type == tc.until })
			st, err := e.Status(ctx, id)

			// Assert
			if err != nil || st.State != tc.state || !strings.HasSuffix(st.Result, tc.result) || !slices.Equal(st.Expired, tc.expired) {
				t.Fatalf("status %+v %v; want %s with the result ending %q, waiting for %q", st, err, tc.state, tc.result, tc.expired)
			}
		})
	}
}

// TestEngine_aJobItsToolNoLongerQueuesEndsFailedAfterARestart: a job that
// ran when its engine stopped runs again on the engine that recovers its
// session only when its call's tool queues it again; else it ends failed,
// naming why, and the model is told. An MCP server of the session that is
// down as the engine recovers it delays the job's run, and fails it not.
func TestEngine_aJobItsToolNoLongerQueuesEndsFailedAfterARestart(t *testing.T) {
	t.Parallel()
	// Arrange
	running := make(chan struct{})
	var down atomic.Bool
	url := mcpServer(t, func(_ *http.Request, body []byte) bool {
		return !bytes.Contains(body, []byte(`"method":"initialize"`)) || !down.CompareAndSwap(true, false)
	})
	L := memory.New()
	compiles := queue("compile", func(c registrytest.Call) agenthost.End {
		close(running)
		untilReset(c)
		return agenthost.End{}
	})
	first, _ := hostedWith(t, engine.Config{Ledger: L}, echoesJobs(t), registrytest.Manifest("build"), registrytest.Tools{Tools: map[string]func(registrytest.Call){"build": compiles}})
	ctx := t.Context()
	id := create(t, first, session.Create{})
	sub := subscribe(t, first, id)
	if err := first.Prompt(ctx, id, "", session.Prompt{Text: "go", MCPServers: []session.MCPServer{{Name: "kb", Type: session.MCPHTTP, URL: url}}}); err != nil {
		t.Fatal(err)
	}
	<-running
	until(t, sub, func(ev session.Event) bool {
		return ev.Type == session.EventMessage && !ev.Live() && ev.Content == "waiting"
	})
	if err := first.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	down.Store(true)
	queuesNone := func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "built"}) }
	second, _ := hostedWith(t, engine.Config{Ledger: L}, echoesJobs(t), registrytest.Manifest("build"), registrytest.Tools{Tools: map[string]func(registrytest.Call){"build": queuesNone}})
	again := subscribe(t, second, id)

	// Act
	recoverErr := second.Recover(ctx)
	end := last(untilEnd(t, again))
	st, err := second.Status(ctx, id)

	// Assert
	failed := fmt.Sprintf("Job %s/c1/compile (compile) failed:\n", id)
	if recoverErr != nil || end.Type != session.EventComplete || err != nil || !strings.HasPrefix(st.Result, failed) || !strings.Contains(st.Result, `did not queue "compile"`) {
		t.Fatalf("recover %v, end %+v, result %q %v; want the job failed, naming why", recoverErr, end, st.Result, err)
	}
}

// stateAt is the contents of the session's context window and its user
// state, as of entry seq of its log.
func stateAt(t *testing.T, L ledger.Store, id session.ID, seq session.Seq) (window []string, values map[string]string) {
	t.Helper()
	rows, err := L.State(t.Context(), id, seq)
	if err != nil {
		t.Fatal(err)
	}
	values = map[string]string{}
	for _, r := range rows {
		switch r.Kind {
		case "message":
			var m message.Message
			if err := json.Unmarshal(r.Value, &m); err != nil {
				t.Fatal(err)
			}
			window = append(window, m.Content)
		case "state":
			values[r.Key] = string(r.Value)
		}
	}
	return window, values
}

// TestEngine_aForkedSpecialistStartsFromItsParentsWindowAndState: a
// specialist spawned with fork starts from the parent's context window
// and user state as the parent's log holds them as of the spawning call,
// and its task; one spawned without starts from its task alone.
func TestEngine_aForkedSpecialistStartsFromItsParentsWindowAndState(t *testing.T) {
	t.Parallel()
	// Arrange
	var mu sync.Mutex
	asked := map[string][]string{}
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch last := openaitest.LastMessage(msgs); {
		case last.Content == "go":
			return openaitest.Calls(openaitest.Call("p1", "create_plan", `{"plan":"ship","todos":[{"title":"t"}]}`))
		case last.Content == "forked-task" || last.Content == "fresh-task":
			mu.Lock()
			for _, m := range msgs[1:] {
				asked[last.Content] = append(asked[last.Content], m.Content)
			}
			mu.Unlock()
			return openaitest.Text(last.Content + "-done")
		case strings.HasPrefix(last.Content, "PROJECT PLAN"):
			return openaitest.Calls(
				openaitest.Call("sp1", "fork", `{}`),
				openaitest.Call("sp2", "spawn", `{}`),
			)
		}
		return openaitest.Text("done")
	})
	L := memory.New()
	tools := map[string]func(registrytest.Call){
		"create_plan": func(c registrytest.Call) {
			plan := agenthost.PlanSet{Plan: agenthost.Plan{Todos: []agenthost.Todo{{Title: "t", Status: agenthost.TodoInProgress}}, Document: "ship"}, Effect: agenthost.EffectInstall}
			_, err := c.Ask("", agenthost.TypePlanSet, plan, new(struct{}))
			_, _ = c.End(agenthost.End{Output: "Plan created successfully", Error: errorOf(err)})
		},
		"fork":  spawns("researcher", "forked-task", true, true),
		"spawn": spawns("researcher", "fresh-task", false, true),
	}
	e, _ := hostedWith(t, engine.Config{Ledger: L}, model, researching([]string{"create_plan", "fork", "spawn"}, nil), registrytest.Tools{Tools: tools})
	ctx := t.Context()
	id := create(t, e, session.Create{State: map[string]any{"tier": "pro"}})

	// Act
	end := last(prompt(t, e, id, "go"))
	calls, err := L.Read(ctx, id, 1, 1<<62, "call")
	if err != nil {
		t.Fatal(err)
	}
	children, err := L.Children(ctx, id)
	if err != nil {
		t.Fatal(err)
	}

	// Assert
	window, values := stateAt(t, L, id, calls[1].Seq)
	mu.Lock()
	defer mu.Unlock()
	if end.Type != session.EventComplete || !slices.Equal(asked["forked-task"], append(window, "forked-task")) || !slices.Equal(asked["fresh-task"], []string{"fresh-task"}) {
		t.Fatalf("end %+v, the forked specialist got %q, the fresh one %q; want the parent's window %q and its task, and the task alone", end, asked["forked-task"], asked["fresh-task"], window)
	}
	var forked []string
	var forkedValues map[string]string
	for _, c := range children {
		if w, v := stateAt(t, L, c, 1); len(w) > 0 {
			forked, forkedValues = w, v
		}
	}
	if !slices.Equal(forked, window) || forkedValues["tier"] != `"pro"` || values["tier"] != `"pro"` {
		t.Fatalf("the forked specialist started from %q %v, the parent was at %q %v; want the parent's window and state", forked, forkedValues, window, values)
	}
}

// untilReset reads c's stream until the engine ends it.
func untilReset(c registrytest.Call) {
	for {
		if _, err := c.Recv(); err != nil {
			return
		}
	}
}

// TestEngine_closingASessionStopsItsJobs: a session closed while a job of
// its runs stops the job and is not found; a specialist whose task ended
// takes no prompt.
func TestEngine_closingASessionStopsItsJobs(t *testing.T) {
	t.Parallel()
	// Arrange
	buildStarted, buildStopped := make(chan struct{}), make(chan struct{})
	tools := map[string]func(registrytest.Call){
		"start": queue("build", func(c registrytest.Call) agenthost.End {
			close(buildStarted)
			for {
				if e, err := c.Recv(); err != nil || e.Type == agenthost.TypeJobCancel {
					break
				}
			}
			close(buildStopped)
			return agenthost.End{}
		}),
		"spawn_specialist": func(c registrytest.Call) {
			var child hostapi.Job
			_, err := c.Ask("", agenthost.TypeChildrenSpawn, agenthost.Spawn{Specialist: "quick", Task: "quick"}, &child)
			_, _ = c.End(agenthost.End{Output: fmt.Sprintf("Specialist %s started", child.ID), Error: errorOf(err)})
		},
	}
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch openaitest.LastMessage(msgs).Content {
		case "quick":
			return openaitest.Text("quick-done")
		case "go":
			return openaitest.Calls(
				openaitest.Call("sp1", "spawn_specialist", `{}`),
				openaitest.Call("c1", "start", `{}`))
		}
		return openaitest.Fail(http.StatusBadRequest, "model down")
	})
	m := registrytest.Manifest("spawn_specialist", "start")
	m.Agents[0].Specialists = []string{"quick"}
	m.Specialists = []agenthost.Specialist{{Name: "quick", Model: "main"}}
	e, _ := hosted(t, model, m, registrytest.Tools{Tools: tools})
	ctx := t.Context()
	id, err := e.CreateSession(ctx, session.Create{})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := e.Subscribe(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Prompt(ctx, id, "", session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	results := map[string]string{}
	failed := until(t, sub, func(ev session.Event) bool {
		if ev.Type == session.EventToolResult {
			results[ev.MessageID] = ev.Content
		}
		return ev.Type == session.EventError
	})
	quickID, _, _ := strings.Cut(strings.TrimPrefix(results["sp1"], "Specialist "), " ")
	<-buildStarted
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventDelivered && ev.Job == quickID })
	promptEnded := e.Prompt(ctx, session.ID(quickID), "", session.Prompt{Text: "more"})

	// Act
	closeErr := e.Close(ctx, id)
	<-buildStopped
	_, gone := e.Status(ctx, id)

	// Assert
	if !strings.Contains(failed.Content, "model down") || !errors.Is(promptEnded, ledger.ErrNotFound) {
		t.Fatalf("turn %+v, a prompt to the ended specialist %v; want the turn failed with its jobs running, and not found", failed, promptEnded)
	}
	if closeErr != nil || !errors.Is(gone, ledger.ErrNotFound) {
		t.Fatalf("close %v, the session %v; want it closed", closeErr, gone)
	}
}
