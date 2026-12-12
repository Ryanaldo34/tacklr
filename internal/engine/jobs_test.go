package engine_test

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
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
		var child agenthost.Child
		_, err := c.Ask("", agenthost.TypeChildrenSpawn, agenthost.Spawn{Specialist: specialist, Task: task, Fork: fork, Block: block}, &child)
		end := agenthost.End{Error: errorOf(err)}
		if err == nil && !block {
			end.Output = fmt.Sprintf("Specialist %s started", child.ID)
		}
		_, _ = c.End(end)
	}
}

// cancelsChild is the agent host's cancel_child: it cancels the child its
// arguments name.
func cancelsChild(c registrytest.Call) {
	var args struct {
		ChildID string `json:"child_id"`
	}
	_ = json.Unmarshal([]byte(c.Call.Arguments), &args)
	_, err := c.Ask("", agenthost.TypeChildrenCancel, agenthost.ChildID{ID: args.ChildID}, new(struct{}))
	_, _ = c.End(agenthost.End{Output: "cancelled", Error: errorOf(err)})
}

// untilCancelled reads the job key's stream until the engine cancels the
// job or ends the stream.
func untilCancelled(c registrytest.Call, key string) {
	for {
		if e, err := c.Recv(); err != nil || e.Type == agenthost.TypeJobCancel && e.Job == key {
			return
		}
	}
}

// TestEngine_aQueuedJobRunsWhileTheModelGoesOnAndItsOutputArrivesAsAMessage:
// a tool that queues a job returns at once and the model goes on while the
// job runs. The session's running specialist and job are its jobs, the
// job's progress reaches the subscribers, its finished turn ends once
// they did, and the job's output arrives as a message.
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
			_ = c.Notify("ci", agenthost.TypeUpdate, agenthost.Update{Message: "compiling"})
			wait()
			return agenthost.End{Output: "built"}
		}),
	}
	e, _ := hosted(t, model, researching([]string{"spawn_specialist", "start"}, nil), registrytest.Tools{Tools: tools})
	ctx := t.Context()
	id := create(t, e, session.Create{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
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

// restartable is an agent whose model calls build and hold on "go" and
// answers with the results and compile's end once it arrived. build counts
// its runs, prepares once in a side effect, queues quick, which fails at
// once, unless holds is set, and compile, whose make side effect counts,
// and whose link side effect runs until its stream ends on the first
// engine and links on the next. hold ends at once, or runs until its
// stream ends on the first engine when holds is set. linking closes when
// link waits, and holding when hold does.
type restartable struct {
	runs, prepared, made, linked atomic.Int32
	linking, holding             chan struct{}
	holds                        bool
}

// host is the provider and the agent host's tools of the first engine,
// or with first unset of the engine that recovers it.
func (r *restartable) host(t *testing.T, first bool) (string, map[string]func(registrytest.Call)) {
	t.Helper()
	compile := func(c registrytest.Call) agenthost.End {
		if _, err := effect(c, "compile", "make", func() int32 { return r.made.Add(1) }); err != nil {
			return agenthost.End{Error: errorOf(err)}
		}
		var start agenthost.EffectStart
		if _, err := c.Ask("compile", agenthost.TypeEffectBegin, agenthost.EffectBegin{Key: "link"}, &start); err != nil {
			return agenthost.End{Error: errorOf(err)}
		}
		r.linked.Add(1)
		if first {
			close(r.linking)
			untilReset(c)
			return agenthost.End{}
		}
		raw, _ := json.Marshal("linked")
		_, err := c.Ask("compile", agenthost.TypeEffectEnd, agenthost.EffectEnd{Key: "link", Value: raw}, new(struct{}))
		return agenthost.End{Output: "linked", Error: errorOf(err)}
	}
	build := func(c registrytest.Call) {
		n := r.runs.Add(1)
		if _, err := effect(c, "", "make", func() int32 { return r.prepared.Add(1) }); err != nil {
			return
		}
		keys := []string{"quick", "compile"}
		if r.holds {
			keys = keys[1:]
		}
		var compileID string
		for _, key := range keys {
			var q agenthost.Queued
			if _, err := c.Ask("", agenthost.TypeJobQueue, agenthost.Key{Key: key}, &q); err != nil {
				return
			}
			compileID = q.ID
		}
		logged, err := c.End(agenthost.End{Output: fmt.Sprintf("run %d queued %s", n, compileID)})
		if err != nil {
			return
		}
		if slices.Contains(logged.Start, "quick") {
			_ = c.EndJob("quick", agenthost.End{Error: &agenthost.Error{Kind: "failed", Text: "quick broke"}})
		}
		if slices.Contains(logged.Start, "compile") {
			_ = c.EndJob("compile", compile(c))
		}
	}
	hold := func(c registrytest.Call) {
		if first && r.holds {
			close(r.holding)
			untilReset(c)
			return
		}
		_, _ = c.End(agenthost.End{Output: "held"})
	}
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		compiled := slices.IndexFunc(msgs, func(m *message.Message) bool { return strings.Contains(m.Content, "(compile)") })
		switch {
		case openaitest.LastMessage(msgs).Content == "go":
			return openaitest.Calls(openaitest.Call("c1", "build", `{}`), openaitest.Call("h1", "hold", `{}`))
		case compiled >= 0:
			return openaitest.Text(strings.Join(append(openaitest.ToolResults(msgs), msgs[compiled].Content), "\n"))
		}
		return openaitest.Text("waiting")
	})
	return model, map[string]func(registrytest.Call){"build": build, "hold": hold}
}

// TestEngine_aJobGoesOnAfterARestart: an engine that stops while a job
// runs logged the side effects it finished, whether the round of the call
// that queued it was logged or not. The engine that recovers the session
// runs the job's call again from its logged arguments: its side effect
// returns its record, and its result is dropped; the job goes on from its
// first unfinished side effect, and its output arrives. An engine whose
// agent no longer has the call's tool fails the job, naming why.
func TestEngine_aJobGoesOnAfterARestart(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		holds, gone bool
		ending      string
		runs        int32
		linked      int32
	}{
		"its tool queues it again":     {false, false, "(compile) completed:\nlinked", 2, 2},
		"its round was not logged yet": {true, false, "(compile) completed:\nlinked", 2, 2},
		"its tool is gone":             {false, true, "(compile) failed:\njob ", 1, 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			r := &restartable{linking: make(chan struct{}), holding: make(chan struct{}), holds: tc.holds}
			L := memory.New()
			provider, tools := r.host(t, true)
			first, _ := hostedWith(t, engine.Config{Ledger: L}, provider, registrytest.Manifest("build", "hold"), registrytest.Tools{Tools: tools})
			ctx := t.Context()
			id := create(t, first, session.Create{})
			stopping := subscribe(t, first, id)
			if err := first.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
				t.Fatal(err)
			}
			<-r.linking
			if tc.holds {
				<-r.holding
			} else {
				delivered := false
				until(t, stopping, func(ev session.Event) bool {
					answered := delivered && ev.Type == session.EventMessage && !ev.Live()
					delivered = delivered || ev.Type == session.EventDelivered && strings.HasSuffix(ev.Job, "/quick")
					return answered
				})
			}
			if err := first.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			provider, again := r.host(t, false)
			m := registrytest.Manifest("build", "hold")
			if tc.gone {
				delete(again, "build")
				m = registrytest.Manifest("hold")
			}

			// Act
			second, _ := hostedWith(t, engine.Config{Ledger: L}, provider, m, registrytest.Tools{Tools: again})
			sub := subscribe(t, second, id)
			recoverErr := second.Recover(ctx)
			end := last(untilEnd(t, sub))
			st, stErr := second.Status(ctx, id)

			// Assert
			want := fmt.Sprintf("run 1 queued %s/c1/compile\nheld\nJob %s/c1/compile %s", id, id, tc.ending)
			if recoverErr != nil || end.Type != session.EventComplete || stErr != nil || !strings.HasPrefix(st.Result, want) {
				t.Fatalf("recover %v, end %+v, result %q %v; want %q", recoverErr, end, st.Result, stErr, want)
			}
			if r.runs.Load() != tc.runs || r.prepared.Load() != 1 || r.made.Load() != 1 || r.linked.Load() != tc.linked {
				t.Fatalf("build ran %d times, prepared %d, made %d, linked %d; want %d, 1, 1, %d", r.runs.Load(), r.prepared.Load(), r.made.Load(), r.linked.Load(), tc.runs, tc.linked)
			}
			if tc.gone && !strings.Contains(st.Result, `did not queue "compile"`) {
				t.Fatalf("result %q; want the job's failure to name why", st.Result)
			}
		})
	}
}

// TestEngine_cancelChildStopsAJobAndASpecialist: the model's cancel_child
// stops a running job and a running specialist, and the turn ends without
// them; the cancelled specialist's end, which comes later, is dropped.
func TestEngine_cancelChildStopsAJobAndASpecialist(t *testing.T) {
	t.Parallel()
	// Arrange
	jobStopped, specialistAsked, specialistStopped := make(chan struct{}), make(chan struct{}), make(chan struct{})
	specialists, followed := make(chan session.ID, 1), make(chan struct{})
	tools := map[string]func(registrytest.Call){
		"watch": queue("watch", func(c registrytest.Call) agenthost.End {
			untilCancelled(c, "watch")
			close(jobStopped)
			return agenthost.End{}
		}),
		"spawn_specialist": spawns("researcher", "slow", false, false),
		"cancel_child":     cancelsChild,
	}
	model := openaitest.URL(t, func(ctx context.Context, msgs []*message.Message, _ []string, ch chan<- openaitest.Chunk) {
		results := openaitest.ToolResults(msgs)
		switch {
		case openaitest.LastMessage(msgs).Content == "slow":
			close(specialistAsked)
			<-ctx.Done()
			close(specialistStopped)
		case len(results) == 0:
			ch <- openaitest.Calls(openaitest.Call("w1", "watch", `{}`), openaitest.Call("sp1", "spawn_specialist", `{}`))
		case len(results) == 2:
			<-specialistAsked
			specialist, _, _ := strings.Cut(strings.TrimPrefix(results[1], "Specialist "), " ")
			specialists <- session.ID(specialist)
			<-followed
			ch <- openaitest.Calls(
				openaitest.Call("x1", "cancel_child", fmt.Sprintf(`{"child_id":%q}`, strings.TrimPrefix(results[0], "queued "))),
				openaitest.Call("x2", "cancel_child", fmt.Sprintf(`{"child_id":%q}`, specialist)),
			)
		default:
			ch <- openaitest.Text("done")
		}
	})
	e, _ := hosted(t, model, researching([]string{"cancel_child", "spawn_specialist", "watch"}, nil), registrytest.Tools{Tools: tools})
	id := create(t, e, session.Create{})

	sub := subscribe(t, e, id)

	// Act
	if err := e.Prompt(t.Context(), id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	ended := subscribe(t, e, <-specialists)
	close(followed)
	evs := untilEnd(t, sub)
	jobs, err := e.Jobs(t.Context(), id)
	<-jobStopped
	<-specialistStopped
	until(t, ended, func(ev session.Event) bool { return ev.Type == session.EventEnded })
	again := last(prompt(t, e, id, "again"))

	// Assert
	if last(evs).Type != session.EventComplete || again.Type != session.EventComplete || err != nil || len(jobs) != 0 {
		t.Fatalf("end %+v then %+v, jobs %+v %v; want both stopped, the turn ended, and the specialist's later end dropped", last(evs), again, jobs, err)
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

// TestEngine_oneRenewalResumesEveryWaitOfTheTree: a specialist's call
// and a job of its parent's finished turn each wait for the same lapsed
// credential, which both sessions' statuses name; one renewal of the host's,
// or one prompt, sent to the specialist, resumes both from where they
// stopped: each runs its side effect with the new token once, the side
// effect the call ran before it does not run again, and the tree
// completes.
func TestEngine_oneRenewalResumesEveryWaitOfTheTree(t *testing.T) {
	t.Parallel()
	for name, renew := range map[string]func(*engine.Engine, context.Context, session.ID) error{
		"the host's renewal": func(e *engine.Engine, ctx context.Context, id session.ID) error { return e.Renewed(ctx, id, "crm") },
		"a prompt": func(e *engine.Engine, ctx context.Context, id session.ID) error {
			return e.Prompt(ctx, id, session.Prompt{Text: "again"})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			renewTree(t, renew)
		})
	}
}

// renewTree is TestEngine_oneRenewalResumesEveryWaitOfTheTree with renew
// sent to the specialist.
func renewTree(t *testing.T, renew func(*engine.Engine, context.Context, session.ID) error) {
	// Arrange
	var stale, fresh [2]atomic.Int32
	var visits atomic.Int32
	var renewed atomic.Bool
	crm := []string{"crm"}
	sync := func(c registrytest.Call, job string, who int) agenthost.End {
		var start agenthost.EffectStart
		if _, err := c.Ask(job, agenthost.TypeEffectBegin, agenthost.EffectBegin{Key: "sync"}, &start); err != nil {
			return agenthost.End{Error: errorOf(err)}
		}
		if !renewed.Load() {
			stale[who].Add(1)
			lapsed := &agenthost.Error{Kind: "auth_expired", Text: "crm refused the token", Expired: crm}
			_, _ = c.Ask(job, agenthost.TypeEffectFail, agenthost.EffectFail{Key: "sync", Kind: lapsed.Kind, Text: lapsed.Text, Expired: crm}, new(agenthost.Verdict))
			return agenthost.End{Error: lapsed}
		}
		fresh[who].Add(1)
		raw, _ := json.Marshal("synced")
		_, err := c.Ask(job, agenthost.TypeEffectEnd, agenthost.EffectEnd{Key: "sync", Value: raw}, new(struct{}))
		return agenthost.End{Output: "synced", Error: errorOf(err)}
	}
	tools := map[string]func(registrytest.Call){
		"lookup": func(c registrytest.Call) {
			if _, err := effect(c, "", "visit", func() int32 { return visits.Add(1) }); err != nil {
				return
			}
			_, _ = c.End(sync(c, "", 0))
		},
		"start":            queue("sync", func(c registrytest.Call) agenthost.End { return sync(c, "sync", 1) }),
		"spawn_specialist": spawns("researcher", "look", false, false),
	}
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch openaitest.LastMessage(msgs).Content {
		case "go":
			return openaitest.Calls(openaitest.Call("s1", "start", `{}`),
				openaitest.Call("sp1", "spawn_specialist", `{}`))
		case "look":
			return openaitest.Calls(openaitest.Call("l1", "lookup", `{}`))
		}
		return openaitest.Text("done")
	})
	L := memory.New()
	e, _ := hostedWith(t, engine.Config{Ledger: L}, model, researching([]string{"spawn_specialist", "start"}, []string{"lookup"}), registrytest.Tools{Tools: tools})
	ctx := t.Context()
	id := create(t, e, session.Create{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	expired, answered := false, false
	until(t, sub, func(ev session.Event) bool {
		expired = expired || ev.Type == session.EventExpired
		answered = answered || ev.Type == session.EventMessage && !ev.Delta && ev.Content == "done"
		return expired && answered
	})
	waiting, waitingErr := e.Status(ctx, id)
	children, err := L.Children(ctx, id)
	if err != nil || len(children) != 1 {
		t.Fatalf("children %v %v; want the specialist", children, err)
	}
	child := children[0]
	childSub, err := e.Subscribe(ctx, child, 0)
	if err != nil {
		t.Fatal(err)
	}
	until(t, childSub, func(ev session.Event) bool { return ev.Type == session.EventExpired })
	looking, lookingErr := e.Status(ctx, child)
	renewed.Store(true)

	// Act
	renewErr := renew(e, ctx, child)
	end := last(untilEnd(t, sub))
	root, rootErr := e.Status(ctx, id)
	specialist, specialistErr := e.Status(ctx, child)

	// Assert
	lapsed := &credential.Expired{Credentials: crm}
	if waitingErr != nil || lookingErr != nil || waiting.State != session.Running || !reflect.DeepEqual(waiting.Expired, lapsed) || !reflect.DeepEqual(looking.Expired, lapsed) {
		t.Fatalf("the waiting root %+v %v, specialist %+v %v; want both running, waiting for crm", waiting, waitingErr, looking, lookingErr)
	}
	if renewErr != nil || end.Type != session.EventComplete || rootErr != nil || specialistErr != nil || root.State != session.Complete || specialist.State != session.Complete {
		t.Fatalf("renewed %v, then %+v, root %+v %v, specialist %+v %v; want the whole tree complete", renewErr, end, root, rootErr, specialist, specialistErr)
	}
	for who, name := range []string{"the specialist", "the job"} {
		if stale[who].Load() == 0 || fresh[who].Load() != 1 {
			t.Fatalf("%s ran %d times stale, %d fresh; want its wait, then one run with the new token", name, stale[who].Load(), fresh[who].Load())
		}
	}
	if visits.Load() != 1 {
		t.Fatalf("the specialist's call visited %d times; want once", visits.Load())
	}
}
