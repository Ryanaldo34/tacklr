package engine_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/internal/testkit"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// queue is a tool that queues the job key, which runs fn, and returns
// "queued" and the job's id.
func queue(tool, key string, fn func(ctx context.Context, jc *tacklr.CallContext) (string, error)) *tacklr.Tool {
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
	var wentOn atomic.Bool
	var mu sync.Mutex
	var seen []string
	model := testkit.HTTPModel(t, func(_ context.Context, msgs []*message.Message, _ []string, ch chan<- testkit.Chunk) {
		last := testkit.LastMessage(msgs)
		mu.Lock()
		for _, m := range msgs {
			seen = append(seen, m.Content)
		}
		mu.Unlock()
		switch last.Content {
		case "child-task":
			wait()
			ch <- testkit.Text("child-done")
		case "go":
			ch <- testkit.Calls(
				testkit.Call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"child-task","block":false}`),
				testkit.Call("ci1", "start", `{}`),
			)
		default:
			wentOn.Store(true)
			ch <- testkit.Text("waiting")
		}
	})
	a := agent(model, queue("start", "ci", func(_ context.Context, jc *tacklr.CallContext) (string, error) {
		jc.EmitUpdate("compiling")
		wait()
		return "built", nil
	}))
	a.Specialists = []*tacklr.Specialist{{Name: "researcher", Model: model}}
	e := engineOf(t, a)
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-running
	<-running

	// Act
	jobs, err := e.Jobs(ctx, id)
	goesOn := eventually(wentOn.Load)
	let()
	evs := untilEnd(t, sub)

	// Assert
	var names []string
	for _, j := range jobs {
		names = append(names, j.Name)
	}
	if err != nil || !slices.Equal(names, []string{"researcher", "ci"}) || !goesOn {
		t.Fatalf("jobs %+v %v, the model went on %v; want the running specialist and job while the model goes on", jobs, err, goesOn)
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
// answers with the results it has once compile's end arrives. build counts
// its runs, prepares once in a side effect, queues quick, which fails at
// once, and compile, whose make side effect counts, and whose link side
// effect waits for its context the first time and links after. hold
// holds, waiting for its context its first time when it is to.
type restartable struct {
	runs, prepared, made, linked, held atomic.Int32
	linking                            chan struct{}
	holds                              bool
	hold                               *tacklr.Tool
}

func (r *restartable) agent(t *testing.T) tacklr.AgentOptions {
	t.Helper()
	build := tacklr.NewTool(tacklr.ToolConfig{Name: "build", Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		n := r.runs.Add(1)
		if _, err := tacklr.SideEffect(cc, "make", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int32, error) { return r.prepared.Add(1), nil }); err != nil {
			return "", err
		}
		if _, err := cc.Queue("quick", func(context.Context, *tacklr.CallContext) (string, error) { return "", errors.New("quick broke") }); err != nil {
			return "", err
		}
		job, err := cc.Queue("compile", func(_ context.Context, jc *tacklr.CallContext) (string, error) {
			if _, err := tacklr.SideEffect(jc, "make", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int32, error) { return r.made.Add(1), nil }); err != nil {
				return "", err
			}
			return tacklr.SideEffect(jc, "link", tacklr.Retry{}, func(ctx context.Context, _ tacklr.Attempt) (string, error) {
				if r.linked.Add(1) == 1 {
					close(r.linking)
					<-ctx.Done()
					return "", ctx.Err()
				}
				return "linked", nil
			})
		})
		return fmt.Sprintf("run %d queued %s", n, job.ID), err
	}})
	r.hold = tacklr.NewTool(tacklr.ToolConfig{Name: "hold", Handler: func(ctx context.Context) (string, error) {
		if r.held.Add(1) == 1 && r.holds {
			<-ctx.Done()
			return "", ctx.Err()
		}
		return "held", nil
	}})
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) testkit.Chunk {
		switch last := testkit.LastMessage(msgs); {
		case last.Content == "go":
			return testkit.Calls(testkit.Call("c1", "build", `{}`), testkit.Call("h1", "hold", `{}`))
		case strings.Contains(last.Content, "(compile)"):
			return testkit.Text(strings.Join(append(testkit.ToolResults(msgs), last.Content), "\n"))
		}
		return testkit.Text("waiting")
	})
	return agent(model, build, r.hold)
}

// TestEngine_aJobGoesOnAfterARestart: an engine that stops while a job
// runs logged the side effects it finished, whether the round of the call
// that queued it was logged or not. The engine that recovers the session
// runs the job's call again from its logged arguments: its side effect
// returns its record, its job that failed is not run, and its result is
// dropped; the job goes on from its first unfinished side effect, and its
// output arrives. An engine whose agent no longer has the call's tool
// fails the job, naming why.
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
			r := &restartable{linking: make(chan struct{}), holds: tc.holds}
			L := memory.New()
			cfg := engine.Config{Agent: r.agent(t), Ledger: L, Addr: "proc"}
			first := start(t, cfg)
			ctx := t.Context()
			id := create(t, first, engine.CreateSession{})
			if err := first.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
				t.Fatal(err)
			}
			<-r.linking
			quickEnded := eventually(func() bool {
				wakes, err := L.Read(ctx, id, 1, 1<<62, "wake")
				return err == nil && len(wakes) == 2
			})
			if err := first.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			if tc.gone {
				cfg.Agent.Tools = []*tacklr.Tool{r.hold}
			}

			// Act
			second := start(t, cfg)
			sub := subscribe(t, second, id)
			recoverErr := second.Recover(ctx)
			end := last(untilEnd(t, sub))
			st, stErr := second.Status(ctx, id)

			// Assert
			want := fmt.Sprintf("run 1 queued %s/c1/compile\nheld\nJob %s/c1/compile %s", id, id, tc.ending)
			if !quickEnded || recoverErr != nil || end.Type != session.EventComplete || stErr != nil || !strings.HasPrefix(st.Result, want) {
				t.Fatalf("quick ended %v, recover %v, end %+v, result %q %v; want %q", quickEnded, recoverErr, end, st.Result, stErr, want)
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
	watch := queue("watch", "watch", func(ctx context.Context, _ *tacklr.CallContext) (string, error) {
		<-ctx.Done()
		close(jobStopped)
		return "", ctx.Err()
	})
	model := testkit.HTTPModel(t, func(ctx context.Context, msgs []*message.Message, _ []string, ch chan<- testkit.Chunk) {
		results := testkit.ToolResults(msgs)
		switch {
		case testkit.LastMessage(msgs).Content == "slow":
			close(specialistAsked)
			<-ctx.Done()
			close(specialistStopped)
		case len(results) == 0:
			ch <- testkit.Calls(testkit.Call("w1", "watch", `{}`), testkit.Call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"slow","block":false}`))
		case len(results) == 2:
			<-specialistAsked
			specialist, _, _ := strings.Cut(strings.TrimPrefix(results[1], "Specialist "), " ")
			ch <- testkit.Calls(
				testkit.Call("x1", "cancel_child", fmt.Sprintf(`{"child_id":%q}`, strings.TrimPrefix(results[0], "queued "))),
				testkit.Call("x2", "cancel_child", fmt.Sprintf(`{"child_id":%q}`, specialist)),
			)
		default:
			ch <- testkit.Text("done")
		}
	})
	a := agent(model, watch)
	a.Specialists = []*tacklr.Specialist{{Name: "researcher", Model: model}}
	e := engineOf(t, a)
	id := create(t, e, engine.CreateSession{})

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

// stateAt is the session's State as of entry seq of its log, without the
// engine's own rows.
func stateAt(t *testing.T, L ledger.Store, id session.ID, seq session.Seq) tacklr.State {
	t.Helper()
	rows, err := L.State(t.Context(), id, seq)
	if err != nil {
		t.Fatal(err)
	}
	rows = slices.DeleteFunc(rows, func(r session.Row) bool { return r.Kind == "engine" || r.Kind == "call" || r.Kind == "effect" })
	st, err := tacklr.LoadState(rows)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// TestEngine_aForkedSpecialistStartsFromItsParentsWindowAndState: a
// specialist spawned with fork starts from the parent's context window
// and user state as the parent's log holds them as of the spawning call,
// without its plan, and its task; one spawned without starts from its task
// alone.
func TestEngine_aForkedSpecialistStartsFromItsParentsWindowAndState(t *testing.T) {
	t.Parallel()
	// Arrange
	var mu sync.Mutex
	asked := map[string][]string{}
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) testkit.Chunk {
		switch last := testkit.LastMessage(msgs); {
		case last.Content == "go":
			return testkit.Calls(testkit.Call("p1", "create_plan", `{"plan":"ship","todos":[{"title":"t"}]}`))
		case last.Content == "forked-task" || last.Content == "fresh-task":
			mu.Lock()
			for _, m := range msgs[1:] {
				asked[last.Content] = append(asked[last.Content], m.Content)
			}
			mu.Unlock()
			return testkit.Text(last.Content + "-done")
		case strings.HasPrefix(last.Content, "PROJECT PLAN"):
			return testkit.Calls(
				testkit.Call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"forked-task","fork":true}`),
				testkit.Call("sp2", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"fresh-task"}`),
			)
		}
		return testkit.Text("done")
	})
	a := agent(model)
	a.Specialists = []*tacklr.Specialist{{Name: "researcher", Model: model}}
	L := memory.New()
	e := start(t, engine.Config{Agent: a, Ledger: L, Addr: "proc"})
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{State: map[string]any{"tier": "pro"}})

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
	parent := stateAt(t, L, id, calls[1].Seq)
	var window []string
	for _, m := range parent.Window {
		window = append(window, m.Content)
	}
	mu.Lock()
	defer mu.Unlock()
	if end.Type != session.EventComplete || !slices.Equal(asked["forked-task"], append(window, "forked-task")) || !slices.Equal(asked["fresh-task"], []string{"fresh-task"}) {
		t.Fatalf("end %+v, the forked specialist got %q, the fresh one %q; want the parent's window %q and its task, and the task alone", end, asked["forked-task"], asked["fresh-task"], window)
	}
	var forked tacklr.State
	for _, c := range children {
		if st := stateAt(t, L, c, 1); len(st.Window) > 0 {
			forked = st
		}
	}
	if len(forked.Window) != len(parent.Window) || string(forked.Values["tier"]) != `"pro"` || len(forked.Todos) != 0 || len(parent.Todos) != 1 {
		t.Fatalf("the forked specialist started from %+v, the parent was at %+v; want the parent's window and state without its plan", forked, parent)
	}
}

// TestEngine_aJobWaitsForCredentialsThatLapse: a job's side effect whose
// credentials the host cannot refresh does not fail the job: the session
// logs that the job waits for them, and its status names them. Once the
// host renews them, the job runs again: its side effect refreshes the
// stale token, and the job's output arrives.
func TestEngine_aJobWaitsForCredentialsThatLapse(t *testing.T) {
	t.Parallel()
	// Arrange
	var runs atomic.Int32
	starter := queue("start", "sync", func(_ context.Context, jc *tacklr.CallContext) (string, error) {
		runs.Add(1)
		return tacklr.SideEffect(jc, "sync", tacklr.Retry{}, func(_ context.Context, at tacklr.Attempt) (string, error) {
			c, err := at.Credential("crm")
			if err == nil && c.Token != "fresh" {
				err = fmt.Errorf("crm refused the token: %w", tacklr.ErrAuthExpired)
			}
			return "synced", err
		})
	})
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) testkit.Chunk {
		switch last := testkit.LastMessage(msgs); {
		case last.Content == "go":
			return testkit.Calls(testkit.Call("s1", "start", `{}`))
		case strings.Contains(last.Content, "(sync)"):
			return testkit.Text(last.Content)
		}
		return testkit.Text("waiting")
	})
	creds := testcreds.New(mount.Credential{Name: "crm", Token: "stale"})
	e := start(t, engine.Config{Agent: agent(model, starter), Ledger: memory.New(), Credentials: creds, Addr: "proc"})
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	expired := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventExpired })
	waiting, statusErr := e.Status(ctx, id)
	creds.Renews(mount.Credential{Name: "crm", Token: "fresh"})

	// Act
	renewErr := e.Renewed(ctx, id, "crm")
	end := last(untilEnd(t, sub))
	done, doneErr := e.Status(ctx, id)

	// Assert
	want := &mount.Expired{Credentials: []string{"crm"}}
	if !reflect.DeepEqual(expired.Expired, want) || statusErr != nil || waiting.State != engine.Running || !reflect.DeepEqual(waiting.Expired, want) {
		t.Fatalf("expired %+v, status %+v %v; want crm named, and the session running", expired.Expired, waiting, statusErr)
	}
	if renewErr != nil || end.Type != session.EventComplete || doneErr != nil || !strings.HasSuffix(done.Result, "(sync) completed:\nsynced") || done.Expired != nil || runs.Load() != 2 {
		t.Fatalf("renewed %v, then %+v with %+v after %d runs; want the job run again and its output", renewErr, end, done, runs.Load())
	}
}

// TestEngine_oneRenewalResumesEveryWaitOfTheTree: a root whose call, a
// specialist whose call, and a job, each wait for the same lapsed
// credential; one renewal of the host's, or one prompt, sent to the
// specialist, resumes all three from where they stopped: each runs its
// side effect with the new token once, and the tree completes.
func TestEngine_oneRenewalResumesEveryWaitOfTheTree(t *testing.T) {
	t.Parallel()
	for name, renew := range map[string]func(*engine.Engine, context.Context, session.ID) error{
		"the host's renewal": func(e *engine.Engine, ctx context.Context, id session.ID) error { return e.Renewed(ctx, id, "crm") },
		"a prompt": func(e *engine.Engine, ctx context.Context, id session.ID) error {
			return e.Prompt(ctx, id, engine.Prompt{Text: "again"})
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
	var stale, fresh [3]atomic.Int32
	sync := func(who int) func(context.Context, tacklr.Attempt) (string, error) {
		return func(_ context.Context, at tacklr.Attempt) (string, error) {
			c, err := at.Credential("crm")
			if err == nil && c.Token != "fresh" {
				stale[who].Add(1)
				return "", fmt.Errorf("crm refused the token: %w", tacklr.ErrAuthExpired)
			}
			fresh[who].Add(1)
			return "synced", err
		}
	}
	syncTool := func(name string, who int) *tacklr.Tool {
		return tacklr.NewTool(tacklr.ToolConfig{Name: name, Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) {
			return tacklr.SideEffect(cc, "sync", tacklr.Retry{}, sync(who))
		}})
	}
	starter := queue("start", "sync", func(_ context.Context, jc *tacklr.CallContext) (string, error) {
		return tacklr.SideEffect(jc, "sync", tacklr.Retry{}, sync(2))
	})
	model := testkit.ScriptedModel(t, func(msgs []*message.Message) testkit.Chunk {
		switch testkit.LastMessage(msgs).Content {
		case "go":
			return testkit.Calls(testkit.Call("r1", "read", `{}`), testkit.Call("s1", "start", `{}`),
				testkit.Call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"look","block":false}`))
		case "look":
			return testkit.Calls(testkit.Call("l1", "lookup", `{}`))
		}
		return testkit.Text("done")
	})
	a := agent(model, syncTool("read", 0), starter)
	a.Specialists = []*tacklr.Specialist{{Name: "researcher", Model: model, Tools: []*tacklr.Tool{syncTool("lookup", 1)}}}
	L := memory.New()
	creds := testcreds.New(mount.Credential{Name: "crm", Token: "stale"})
	e := start(t, engine.Config{Agent: a, Ledger: L, Credentials: creds, Addr: "proc"})
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	waits := 0
	until(t, sub, func(ev session.Event) bool {
		if ev.Type == session.EventExpired {
			waits++
		}
		return waits == 2
	})
	var child session.ID
	waiting := eventually(func() bool {
		children, err := L.Children(ctx, id)
		if err != nil || len(children) != 1 {
			return false
		}
		child = children[0]
		st, err := e.Status(ctx, child)
		return err == nil && st.Expired != nil
	})
	creds.Renews(mount.Credential{Name: "crm", Token: "fresh"})

	// Act
	renewErr := renew(e, ctx, child)
	end := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventComplete })
	done := eventually(func() bool {
		root, rootErr := e.Status(ctx, id)
		specialist, specialistErr := e.Status(ctx, child)
		return rootErr == nil && specialistErr == nil && root.State == engine.Complete && specialist.State == engine.Complete
	})

	// Assert
	if !waiting || renewErr != nil || end.Type != session.EventComplete || !done {
		t.Fatalf("specialist waiting %v, renewed %v, then %+v, tree done %v; want the whole tree complete", waiting, renewErr, end, done)
	}
	for who, name := range []string{"the root", "the specialist", "the job"} {
		if stale[who].Load() == 0 || fresh[who].Load() != 1 {
			t.Fatalf("%s ran %d times stale, %d fresh; want its wait, then one run with the new token", name, stale[who].Load(), fresh[who].Load())
		}
	}
}
