package engine

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
)

// jobs is the runner of session "jobs" with the children built-ins, which
// may start the researcher specialist.
func jobs(t *testing.T) *harness {
	t.Helper()
	return linked(t, agent{profile: modelSpec{Window: 8192}, builtins: []string{"children"}, specialists: []string{"researcher"}}, turn{ID: "jobs"})
}

// runJobCall runs in on r with the session's running jobs.
func runJobCall(t *testing.T, r *harness, in callIn, running ...string) callOut {
	t.Helper()
	for _, id := range running {
		in.Running = append(in.Running, Job{ID: id})
	}
	return ran(t, r, state{}, in)
}

// researcher is the id of a running researcher of session "jobs".
const researcher = "jobs/j/researcher/1"

// spawn is a spawn_specialist call of researcher.
func spawn(more string) callIn {
	return callIn{Tool: call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"look"`+more+`}`)}
}

// TestSpawnSpecialist_withoutBlockStartsASpecialistWhoseResultArrivesLater:
// a spawn that does not block starts the specialist under the session's
// id, forked when it asks, and is done at once.
func TestSpawnSpecialist_withoutBlockStartsASpecialistWhoseResultArrivesLater(t *testing.T) {
	t.Parallel()
	h := jobs(t)

	got := runJobCall(t, h, spawn(`,"block":false,"fork":true`))

	if len(got.Starts) != 1 || !strings.HasPrefix(got.Starts[0].ID, "jobs/j/researcher/") || !strings.Contains(text(got), "Specialist "+got.Starts[0].ID+" started") ||
		got.Starts[0].Name != "researcher" || got.Starts[0].Task != "look" || !got.Starts[0].Fork {
		t.Fatalf("spawn = %+v, want a started forked specialist", got)
	}
}

// TestSpawnSpecialist_aBlockingSpawnWaitsOnItsSpecialist: a spawn that
// blocks waits on the specialist it starts.
func TestSpawnSpecialist_aBlockingSpawnWaitsOnItsSpecialist(t *testing.T) {
	t.Parallel()
	h := jobs(t)

	waits := runJobCall(t, h, spawn(""))

	if len(waits.Starts) != 1 || !waits.waits() || waits.Await != waits.Starts[0].ID {
		t.Fatalf("spawn = %+v, want it to wait on the specialist it started", waits)
	}
}

// TestRunCall_aWaitingCallEndsWithItsSpecialist: a call that waits on a
// specialist is done with its output, or a failed one's error, once it
// ended.
func TestRunCall_aWaitingCallEndsWithItsSpecialist(t *testing.T) {
	t.Parallel()
	h := jobs(t)
	ended := func(output string, failed bool) callIn {
		c := spawn("")
		c.JobEnd = &jobEnd{Job: Job{ID: researcher, Name: "researcher"}, Output: output, Failed: failed}
		return c
	}

	found := runJobCall(t, h, ended("found it", false))
	lost := runJobCall(t, h, ended("it broke", true))

	if text(found) != "found it" || text(lost) != "it broke" {
		t.Fatalf("ends = %+v, %+v; want each output as the result", found, lost)
	}
}

// TestListChildren_listsTheSessionsRunningJobs: list_children, which an
// agent without specialists has for the jobs its tools queue, says there
// are none, or lists each running one.
func TestListChildren_listsTheSessionsRunningJobs(t *testing.T) {
	t.Parallel()
	h := linked(t, agent{profile: modelSpec{Window: 8192}, builtins: []string{"children"}}, turn{ID: "jobs"})

	none := text(runJobCall(t, h, callIn{Tool: call("l1", "list_children", "{}")}))
	listed := text(runJobCall(t, h, callIn{Tool: call("l2", "list_children", "{}")}, "jobs/c1/compile"))

	if none != "No jobs." || !strings.Contains(listed, "id=jobs/c1/compile") {
		t.Fatalf("list = %q, then %q; want no jobs, then the running job", none, listed)
	}
}

// TestCancelChild_stopsARunningJob: cancel_child stops the job it names.
func TestCancelChild_stopsARunningJob(t *testing.T) {
	t.Parallel()
	h := jobs(t)

	got := runJobCall(t, h, callIn{Tool: call("x1", "cancel_child", `{"child_id":"`+researcher+`"}`)}, researcher)

	if !slices.Equal(got.Cancels, []string{researcher}) {
		t.Fatalf("cancel = %+v, want %s stopped", got.Cancels, researcher)
	}
}

// TestJobTools_aBadRequestIsTheModelsToCorrect: a spawn with no task, of
// an unknown specialist, and a cancel of an unknown id name what is
// wrong.
func TestJobTools_aBadRequestIsTheModelsToCorrect(t *testing.T) {
	t.Parallel()
	h := jobs(t)
	for want, tc := range map[string]message.ToolCall{
		"a task is required":                      call("s", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":" "}`),
		`"nobody" is not a registered specialist`: call("s", "spawn_specialist", `{"specialist":"nobody","task_description_and_context":"x"}`),
		`"job-1" is none of the session's jobs`:   call("x", "cancel_child", `{"child_id":"job-1"}`),
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()

			got := text(runJobCall(t, h, callIn{Tool: tc}))

			if !strings.Contains(got, want) {
				t.Fatalf("result = %q, want %q", got, want)
			}
		})
	}
}

// TestQueue_aJobIsASideEffectOfItsCall: Queue gives the job's id at once
// and the job runs on its call's agent host stream once the call's
// outcome is logged; the job's side effects are its own, apart from its
// call's of the same key. A fatal side effect fails its job whatever the
// job returns. A replay of the call after a restart queues the job again;
// a replay of a tool the agent no longer has, or whose side effect has no
// record, queues none.
func TestQueue_aJobIsASideEffectOfItsCall(t *testing.T) {
	t.Parallel()
	keys := make(chan string, 2)
	build := toolOf("build", func(cc *tacklr.CallContext) (string, error) {
		if _, err := tacklr.SideEffect(cc, "make", tacklr.Retry{}, func(_ context.Context, at tacklr.Attempt) (string, error) {
			keys <- at.Key
			return "prepared", nil
		}); err != nil {
			return "", err
		}
		job, err := cc.Queue("compile", func(_ context.Context, jc *tacklr.JobContext) (string, error) {
			return tacklr.SideEffect(jc, "make", tacklr.Retry{}, func(_ context.Context, at tacklr.Attempt) (string, error) {
				keys <- at.Key
				return "built", nil
			})
		})
		return "started " + job.ID, err
	})
	doomed := toolOf("doomed", func(cc *tacklr.CallContext) (string, error) {
		_, err := cc.Queue("charge", func(_ context.Context, jc *tacklr.JobContext) (string, error) {
			_, _ = tacklr.SideEffect(jc, "card", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int, error) { return 0, tacklr.ErrFailed })
			return "charged", nil
		})
		return "queued", err
	})
	r := linked(t, agent{profile: modelSpec{Window: 8192}, tools: []*tacklr.Tool{build, doomed}}, turn{ID: "jobs"})
	s := recording(t)

	out, l, err := ranOn(t.Context(), r, s, state{}, callIn{Tool: call("c1", "build", "{}")}, newStream(t).out)
	output, jobErr := runJob(t, l, out.Queued)
	again := replayed(t, r, s, call("c1", "build", "{}"))
	gone := replayed(t, r, s, call("c3", "removed", "{}"))
	unrecorded := replayed(t, r, recording(t), call("c4", "build", "{}"))
	doomedOut, doomedStream, _ := ranOn(t.Context(), r, recording(t), state{}, callIn{Tool: call("c5", "doomed", "{}")}, newStream(t).out)
	_, fatalErr := runJob(t, doomedStream, doomedOut.Queued)

	if err != nil || text(out) != "started jobs/c1/compile" || !slices.Equal(out.Queued, []Job{{ID: "jobs/c1/compile", Name: "compile"}}) {
		t.Fatalf("call %+v %v; want the job's id at once", out, err)
	}
	if jobErr != nil || output != "built" {
		t.Fatalf("job output %q %v; want its side effect's value", output, jobErr)
	}
	callRecords, jobRecords := s.records[effectScope{Call: "c1"}], s.records[effectScope{Call: "c1", Job: "compile"}]
	if got := []string{<-keys, <-keys}; !slices.Equal(got, []string{"jobs/c1/make", "jobs/c1/compile/make"}) || len(callRecords) != 1 || len(jobRecords) != 1 {
		t.Fatalf("side effect keys %v, logged %v and %v; want the call's and the job's apart", got, callRecords, jobRecords)
	}
	if !slices.Equal(again, []Job{{ID: "jobs/c1/compile", Name: "compile"}}) || gone != nil || len(unrecorded) != 0 {
		t.Fatalf("replayed %v, of a removed tool %v, without records %v; want the job queued again, then none", again, gone, unrecorded)
	}
	if !errors.Is(fatalErr, tacklr.ErrFailed) {
		t.Fatalf("job with a fatal side effect: %v; want it failed with it", fatalErr)
	}
}

// runJob logs the outcome of the call whose agent host stream is l, which
// queued one job, and runs the job on l, and is how it ended.
func runJob(t *testing.T, l *callStream, queued []Job) (output string, err error) {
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
func replayed(t *testing.T, h *harness, s *sess, tc message.ToolCall) []Job {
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
