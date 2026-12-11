package engine_test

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

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// researching is an agent host of tools whose agent calls own and may
// spawn the researcher specialist, which calls its.
func researching(own, its []string, tools ...*tacklr.Tool) tacklr.AgentHost {
	return tacklr.AgentHost{
		Tools:       tools,
		Agents:      []tacklr.HostedAgent{{Name: "support", Default: true, Model: "main", Tools: own, Specialists: []string{"researcher"}}},
		Specialists: []tacklr.HostedSpecialist{{Name: "researcher", Model: "main", Tools: its}},
	}
}

// queue is a tool that queues the job key, which runs fn, and returns
// "queued" and the job's id.
func queue(tool, key string, fn func(ctx context.Context, jc *tacklr.JobContext) (string, error)) *tacklr.Tool {
	return tacklr.NewTool(tacklr.ToolConfig{Name: tool, Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		job, err := cc.Queue(key, fn)
		return "queued " + job.ID, err
	}})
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
				openaitest.Call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"child-task","block":false}`),
				openaitest.Call("ci1", "start", `{}`),
			)
		default:
			goOn()
			ch <- openaitest.Text("waiting")
		}
	})
	starter := queue("start", "ci", func(_ context.Context, jc *tacklr.JobContext) (string, error) {
		jc.EmitUpdate("compiling")
		wait()
		return "built", nil
	})
	e, _ := hosted(t, model, researching([]string{"start"}, nil, starter))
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
// once, and compile, whose make side effect counts, and whose link side
// effect waits for its context on the first engine and links on the next.
// hold returns at once, or waits for its context on the first engine when
// holds is set. linking closes when link waits, and holding when hold does.
type restartable struct {
	runs, prepared, made, linked atomic.Int32
	linking, holding             chan struct{}
	holds                        bool
}

// host is the provider and the agent host of the first engine, or with
// first unset of the engine that recovers it.
func (r *restartable) host(t *testing.T, first bool) (string, tacklr.AgentHost) {
	t.Helper()
	build := tacklr.NewTool(tacklr.ToolConfig{Name: "build", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		n := r.runs.Add(1)
		if _, err := tacklr.SideEffect(cc, "make", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int32, error) { return r.prepared.Add(1), nil }); err != nil {
			return "", err
		}
		if _, err := cc.Queue("quick", func(context.Context, *tacklr.JobContext) (string, error) { return "", errors.New("quick broke") }); err != nil {
			return "", err
		}
		job, err := cc.Queue("compile", func(_ context.Context, jc *tacklr.JobContext) (string, error) {
			if _, err := tacklr.SideEffect(jc, "make", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int32, error) { return r.made.Add(1), nil }); err != nil {
				return "", err
			}
			return tacklr.SideEffect(jc, "link", tacklr.Retry{}, func(ctx context.Context, _ tacklr.Attempt) (string, error) {
				r.linked.Add(1)
				if first {
					close(r.linking)
					<-ctx.Done()
					return "", ctx.Err()
				}
				return "linked", nil
			})
		})
		return fmt.Sprintf("run %d queued %s", n, job.ID), err
	}})
	hold := tacklr.NewTool(tacklr.ToolConfig{Name: "hold", Handler: func(ctx context.Context) (string, error) {
		if first && r.holds {
			close(r.holding)
			<-ctx.Done()
			return "", ctx.Err()
		}
		return "held", nil
	}})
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
	return model, tacklr.AgentHost{Tools: []*tacklr.Tool{build, hold}}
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
			provider, b := r.host(t, true)
			first, _ := hostedWith(t, engine.Config{Ledger: L}, provider, b)
			ctx := t.Context()
			id := create(t, first, session.Create{})
			if err := first.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
				t.Fatal(err)
			}
			<-r.linking
			if tc.holds {
				<-r.holding
			}
			if err := first.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			provider, again := r.host(t, false)
			if tc.gone {
				again.Tools = slices.DeleteFunc(again.Tools, func(tool *tacklr.Tool) bool { return tool.Name() == "build" })
			}

			// Act
			second, _ := hostedWith(t, engine.Config{Ledger: L}, provider, again)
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
// them.
func TestEngine_cancelChildStopsAJobAndASpecialist(t *testing.T) {
	t.Parallel()
	// Arrange
	jobStopped, specialistAsked, specialistStopped := make(chan struct{}), make(chan struct{}), make(chan struct{})
	watch := queue("watch", "watch", func(ctx context.Context, _ *tacklr.JobContext) (string, error) {
		<-ctx.Done()
		close(jobStopped)
		return "", ctx.Err()
	})
	model := openaitest.URL(t, func(ctx context.Context, msgs []*message.Message, _ []string, ch chan<- openaitest.Chunk) {
		results := openaitest.ToolResults(msgs)
		switch {
		case openaitest.LastMessage(msgs).Content == "slow":
			close(specialistAsked)
			<-ctx.Done()
			close(specialistStopped)
		case len(results) == 0:
			ch <- openaitest.Calls(openaitest.Call("w1", "watch", `{}`), openaitest.Call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"slow","block":false}`))
		case len(results) == 2:
			<-specialistAsked
			specialist, _, _ := strings.Cut(strings.TrimPrefix(results[1], "Specialist "), " ")
			ch <- openaitest.Calls(
				openaitest.Call("x1", "cancel_child", fmt.Sprintf(`{"child_id":%q}`, strings.TrimPrefix(results[0], "queued "))),
				openaitest.Call("x2", "cancel_child", fmt.Sprintf(`{"child_id":%q}`, specialist)),
			)
		default:
			ch <- openaitest.Text("done")
		}
	})
	e, _ := hosted(t, model, researching([]string{"watch"}, nil, watch))
	id := create(t, e, session.Create{})

	// Act
	end := last(prompt(t, e, id, "go"))
	jobs, err := e.Jobs(t.Context(), id)

	// Assert
	<-jobStopped
	<-specialistStopped
	if end.Type != session.EventComplete || err != nil || len(jobs) != 0 {
		t.Fatalf("end %+v, jobs %+v %v; want both stopped and the turn ended", end, jobs, err)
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
				openaitest.Call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"forked-task","fork":true}`),
				openaitest.Call("sp2", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"fresh-task"}`),
			)
		}
		return openaitest.Text("done")
	})
	L := memory.New()
	e, _ := hostedWith(t, engine.Config{Ledger: L}, model, researching(nil, nil))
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
	sync := func(who int) func(context.Context, tacklr.Attempt) (string, error) {
		return func(ctx context.Context, at tacklr.Attempt) (string, error) {
			c, err := at.Credential(ctx, "crm")
			if err == nil && c.Token != "fresh" {
				stale[who].Add(1)
				return "", fmt.Errorf("crm refused the token: %w", credential.ErrExpired)
			}
			fresh[who].Add(1)
			return "synced", err
		}
	}
	lookup := tacklr.NewTool(tacklr.ToolConfig{Name: "lookup", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		if _, err := tacklr.SideEffect(cc, "visit", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int32, error) { return visits.Add(1), nil }); err != nil {
			return "", err
		}
		return tacklr.SideEffect(cc, "sync", tacklr.Retry{}, sync(0))
	}})
	starter := queue("start", "sync", func(_ context.Context, jc *tacklr.JobContext) (string, error) {
		return tacklr.SideEffect(jc, "sync", tacklr.Retry{}, sync(1))
	})
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch openaitest.LastMessage(msgs).Content {
		case "go":
			return openaitest.Calls(openaitest.Call("s1", "start", `{}`),
				openaitest.Call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"look","block":false}`))
		case "look":
			return openaitest.Calls(openaitest.Call("l1", "lookup", `{}`))
		}
		return openaitest.Text("done")
	})
	L := memory.New()
	creds := testcreds.New(credential.Credential{Name: "crm", Token: "stale"})
	b := researching([]string{"start"}, []string{"lookup"}, starter, lookup)
	b.Credentials = creds
	e, _ := hostedWith(t, engine.Config{Ledger: L}, model, b)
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
	creds.Renews(credential.Credential{Name: "crm", Token: "fresh"})

	// Act
	renewErr := renew(e, ctx, child)
	end := last(untilEnd(t, sub))
	root, rootErr := e.Status(ctx, id)
	specialist, specialistErr := e.Status(ctx, child)

	// Assert
	crm := &credential.Expired{Credentials: []string{"crm"}}
	if waitingErr != nil || lookingErr != nil || waiting.State != session.Running || !reflect.DeepEqual(waiting.Expired, crm) || !reflect.DeepEqual(looking.Expired, crm) {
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
