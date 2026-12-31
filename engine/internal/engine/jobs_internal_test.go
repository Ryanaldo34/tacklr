package engine

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/message"
)

// jobs is the harness of session "jobs", whose agent may start the
// researcher specialist and calls hook.
func jobs(t *testing.T) *harness {
	t.Helper()
	m := registrytest.Manifest("hook")
	m.Agents[0].Specialists = []string{"researcher"}
	m.Specialists = []agenthost.Specialist{{Name: "researcher", Model: "main"}}
	return linked(t, agent{manifest: m, host: registrytest.Tools{Tools: map[string]func(registrytest.Call){"hook": relay}}}, turn{ID: "jobs"})
}

// hooked is a call of hook that sends typ with body, with the session's
// running jobs.
func hooked(typ, body string, running ...string) callIn {
	in := callIn{Tool: call("h1", "hook", `{"type":"`+typ+`","body":`+body+`}`)}
	for _, id := range running {
		in.Running = append(in.Running, hostapi.Job{ID: id})
	}
	return in
}

// TestChildren_theHooksStartListAndCancelTheSessionsChildren: a spawn that
// does not block starts the specialist under the session's id, forked
// when it asks, and does not wait on it; children.list lists the running
// jobs. A spawn with no task and a cancel of an unknown id are the
// model's to correct.
func TestChildren_theHooksStartListAndCancelTheSessionsChildren(t *testing.T) {
	t.Parallel()
	// Arrange
	h := jobs(t)

	// Act
	spawned := ran(t, h, state{}, hooked(agenthost.TypeChildrenSpawn, `{"specialist":"researcher","task":"look","fork":true}`))
	listed := text(ran(t, h, state{}, hooked(agenthost.TypeChildrenList, `{}`, "jobs/c1/compile")))
	taskless := text(ran(t, h, state{}, hooked(agenthost.TypeChildrenSpawn, `{"specialist":"researcher","task":" "}`)))
	unknown := text(ran(t, h, state{}, hooked(agenthost.TypeChildrenCancel, `{"id":"job-1"}`)))

	// Assert
	if len(spawned.Starts) != 1 || !strings.HasPrefix(spawned.Starts[0].ID, "jobs/j/researcher/") || spawned.Starts[0].Name != "researcher" || spawned.Starts[0].Task != "look" || !spawned.Starts[0].Fork || spawned.Await != "" {
		t.Fatalf("spawn = %+v, want a started forked specialist", spawned)
	}
	if !strings.Contains(listed, `"id":"jobs/c1/compile"`) || !strings.Contains(taskless, "a task is required") || !strings.Contains(unknown, `"job-1" is none of the session's running jobs`) {
		t.Fatalf("list %q, spawn with no task %q, cancel %q; want the running job, then both corrected", listed, taskless, unknown)
	}
}

// TestRunCall_aWaitingCallEndsWithItsSpecialist: a call that waits on a
// specialist is done with its output, or a failed one's error, once it
// ended.
func TestRunCall_aWaitingCallEndsWithItsSpecialist(t *testing.T) {
	t.Parallel()
	h := jobs(t)
	ended := func(output string, failed bool) callIn {
		c := hooked(agenthost.TypeChildrenSpawn, `{"specialist":"researcher","task":"look","block":true}`)
		c.JobEnd = &jobEnd{Job: hostapi.Job{ID: "jobs/j/researcher/1", Name: "researcher"}, Output: output, Failed: failed}
		return c
	}

	found := ran(t, h, state{}, ended("found it", false))
	lost := ran(t, h, state{}, ended("it broke", true))

	if text(found) != "found it" || text(lost) != "it broke" {
		t.Fatalf("ends = %+v, %+v; want each output as the result", found, lost)
	}
}

// TestQueue_aJobIsASideEffectOfItsCall: a queued job has its id at once
// and runs on its call's agent host stream once the call's outcome is
// logged; the job's side effects are its own, apart from its call's of
// the same key. A fatal side effect fails its job whatever the job
// returns. A replay of the call after a restart queues the job again; a
// replay of a tool the agent no longer has, or whose side effect has no
// record, queues none.
func TestQueue_aJobIsASideEffectOfItsCall(t *testing.T) {
	t.Parallel()
	// Arrange
	keys := make(chan string, 2)
	build := func(c registrytest.Call) {
		start, err := effectBegin(c, "", "make", agenthost.Retry{})
		if err != nil {
			_, _ = c.End(agenthost.End{Error: agenthost.ErrorOf(err)})
			return
		}
		if start.Go != nil {
			keys <- start.Go.StableKey
			_ = effectEnded(c, "", "make", "prepared")
		}
		var q agenthost.Queued
		_, _ = c.Ask("", agenthost.TypeJobQueue, agenthost.Key{Key: "compile"}, &q)
		logged, err := c.End(agenthost.End{Output: "started " + q.ID})
		if err != nil || !slices.Contains(logged.Start, "compile") {
			return
		}
		job, _ := effectBegin(c, "compile", "make", agenthost.Retry{})
		keys <- job.Go.StableKey
		_ = effectEnded(c, "compile", "make", "built")
		_ = c.EndJob("compile", agenthost.End{Output: "built"})
	}
	doomed := func(c registrytest.Call) {
		var q agenthost.Queued
		_, _ = c.Ask("", agenthost.TypeJobQueue, agenthost.Key{Key: "charge"}, &q)
		if logged, err := c.End(agenthost.End{Output: "queued"}); err != nil || len(logged.Start) == 0 {
			return
		}
		_, _ = effectBegin(c, "charge", "card", agenthost.Retry{})
		_, _ = effectFailed(c, "charge", "card", fault.KindFailed, "card: failed")
		_ = c.EndJob("charge", agenthost.End{Output: "charged"})
	}
	r := linked(t, agent{host: registrytest.Tools{Tools: map[string]func(registrytest.Call){"build": build, "doomed": doomed}}}, turn{ID: "jobs"})
	s := recording(t)

	// Act
	out, l, err := ranOn(t.Context(), r, s, state{}, callIn{Tool: call("c1", "build", "{}")}, newStream(t).out)
	output, jobErr := runJob(t, l, out.Queued)
	again := replayed(t, r, s, call("c1", "build", "{}"))
	gone := replayed(t, r, s, call("c3", "removed", "{}"))
	unrecorded := replayed(t, r, recording(t), call("c4", "build", "{}"))
	doomedOut, doomedStream, _ := ranOn(t.Context(), r, recording(t), state{}, callIn{Tool: call("c5", "doomed", "{}")}, newStream(t).out)
	_, fatalErr := runJob(t, doomedStream, doomedOut.Queued)

	// Assert
	if err != nil || text(out) != "started jobs/c1/compile" || !slices.Equal(out.Queued, []hostapi.Job{{ID: "jobs/c1/compile", Name: "compile"}}) {
		t.Fatalf("call %+v %v; want the job's id at once", out, err)
	}
	if jobErr != nil || output != "built" {
		t.Fatalf("job output %q %v; want its end", output, jobErr)
	}
	callRecords, jobRecords := s.records[effectScope{Call: "c1"}], s.records[effectScope{Call: "c1", Job: "compile"}]
	if got := []string{<-keys, <-keys}; !slices.Equal(got, []string{"jobs/c1/make", "jobs/c1/compile/make"}) || len(callRecords) != 1 || len(jobRecords) != 1 {
		t.Fatalf("side effect keys %v, logged %v and %v; want the call's and the job's apart", got, callRecords, jobRecords)
	}
	if !slices.Equal(again, []hostapi.Job{{ID: "jobs/c1/compile", Name: "compile"}}) || gone != nil || len(unrecorded) != 0 {
		t.Fatalf("replayed %v, of a removed tool %v, without records %v; want the job queued again, then none", again, gone, unrecorded)
	}
	if !errors.Is(fatalErr, fault.ErrFailed) {
		t.Fatalf("job with a fatal side effect: %v; want it failed with it", fatalErr)
	}
}

// runJob logs the outcome of the call whose agent host stream is l, which
// queued one job, and runs the job on l, and is how it ended.
func runJob(t *testing.T, l *callStream, queued []hostapi.Job) (output string, err error) {
	t.Helper()
	l.logged(t.Context(), true, queued)
	ctx, stop := context.WithCancelCause(t.Context())
	defer stop(nil)
	_ = l.job(ctx, queued[0].Name, stop, func(out string, end error) error {
		output, err = out, end
		return nil
	})
	return output, err
}

// replayed are the jobs the tool of tc queues when h runs it again on
// session s, with the records s keeps.
func replayed(t *testing.T, h *harness, s *sess, tc message.ToolCall) []hostapi.Job {
	t.Helper()
	ctx, stop := context.WithCancelCause(t.Context())
	defer stop(nil)
	l, queued, err := h.replay(ctx, s, stop, state{}, nil, tc)
	if err != nil {
		t.Fatal(err)
	}
	if l != nil {
		l.logged(t.Context(), false, nil)
	}
	return queued
}
