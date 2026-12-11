package tacklr_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/harness"
	"github.com/ryanaldo34/tacklr/message"
)

// jobs is the runner of session "jobs" with the children built-ins, which
// may start the researcher specialist.
func jobs(t *testing.T) *harness.Harness {
	t.Helper()
	return linked(t, agent{profile: profile{Window: 8192}, builtins: []string{"children"}, specialists: []string{"researcher"}}, harness.Turn{ID: "jobs"})
}

// runJobCall runs in on r with the session's running jobs.
func runJobCall(t *testing.T, r *harness.Harness, in harness.CallIn, running ...string) harness.CallOut {
	t.Helper()
	for _, id := range running {
		in.Running = append(in.Running, harness.Job{ID: id})
	}
	return run(t, r, harness.State{}, in)
}

// researcher is the id of a running researcher of session "jobs".
const researcher = "jobs/j/researcher/1"

// spawn is a spawn_specialist call of researcher.
func spawn(more string) harness.CallIn {
	return harness.CallIn{Tool: call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"look"`+more+`}`)}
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

	if len(waits.Starts) != 1 || !waits.Waits() || waits.Await != waits.Starts[0].ID {
		t.Fatalf("spawn = %+v, want it to wait on the specialist it started", waits)
	}
}

// TestRunCall_aWaitingCallEndsWithItsSpecialist: a call that waits on a
// specialist is done with its output, or a failed one's error, once it
// ended.
func TestRunCall_aWaitingCallEndsWithItsSpecialist(t *testing.T) {
	t.Parallel()
	h := jobs(t)
	ended := func(output string, failed bool) harness.CallIn {
		c := spawn("")
		c.JobEnd = &harness.JobEnd{Job: harness.Job{ID: researcher, Name: "researcher"}, Output: output, Failed: failed}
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
	h := linked(t, agent{profile: profile{Window: 8192}, builtins: []string{"children"}}, harness.Turn{ID: "jobs"})

	none := text(runJobCall(t, h, harness.CallIn{Tool: call("l1", "list_children", "{}")}))
	listed := text(runJobCall(t, h, harness.CallIn{Tool: call("l2", "list_children", "{}")}, "jobs/c1/compile"))

	if none != "No jobs." || !strings.Contains(listed, "id=jobs/c1/compile") {
		t.Fatalf("list = %q, then %q; want no jobs, then the running job", none, listed)
	}
}

// TestCancelChild_stopsARunningJob: cancel_child stops the job it names.
func TestCancelChild_stopsARunningJob(t *testing.T) {
	t.Parallel()
	h := jobs(t)

	got := runJobCall(t, h, harness.CallIn{Tool: call("x1", "cancel_child", `{"child_id":"`+researcher+`"}`)}, researcher)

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

			got := text(runJobCall(t, h, harness.CallIn{Tool: tc}))

			if !strings.Contains(got, want) {
				t.Fatalf("result = %q, want %q", got, want)
			}
		})
	}
}

// TestQueue_aJobIsASideEffectOfItsCall: Queue gives the job's id at once
// and its run to the runtime; the job's side effects are its own, apart
// from its call's of the same key. A fatal side effect fails its job whatever the job returns. A replay of
// the call after a restart gives the job's run back; a replay of a tool
// the agent no longer has, or whose side effect has no record, gives
// none.
func TestQueue_aJobIsASideEffectOfItsCall(t *testing.T) {
	t.Parallel()
	keys := make(chan string, 2)
	build := tool("build", func(cc *tacklr.CallContext) (string, error) {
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
	doomed := tool("doomed", func(cc *tacklr.CallContext) (string, error) {
		_, err := cc.Queue("charge", func(_ context.Context, jc *tacklr.JobContext) (string, error) {
			_, _ = tacklr.SideEffect(jc, "card", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int, error) { return 0, tacklr.ErrFailed })
			return "charged", nil
		})
		return "queued", err
	})
	r := linked(t, agent{profile: profile{Window: 8192}, tools: []*tacklr.Tool{build, doomed}}, harness.Turn{ID: "jobs"})
	calls, jobLog := &effectLog{}, &effectLog{}

	out, logged, err := r.RunCall(t.Context(), harness.State{}, nil, harness.CallIn{Tool: call("c1", "build", "{}")}, calls.effects(), newStream(t).out)
	output, jobErr := runJob(t, logged(true)["jobs/c1/compile"], jobLog)
	replayed, _ := r.Replay(t.Context(), harness.State{}, nil, call("c1", "build", "{}"), calls.recorded)
	gone, _ := r.Replay(t.Context(), harness.State{}, nil, call("c3", "removed", "{}"), calls.recorded)
	unrecorded, _ := r.Replay(t.Context(), harness.State{}, nil, call("c4", "build", "{}"), nil)
	_, doomedLogged, _ := r.RunCall(t.Context(), harness.State{}, nil, harness.CallIn{Tool: call("c5", "doomed", "{}")}, (&effectLog{}).effects(), newStream(t).out)
	_, fatalErr := runJob(t, doomedLogged(true)["jobs/c5/charge"], &effectLog{})

	if err != nil || text(out) != "started jobs/c1/compile" || !slices.Equal(out.Queued, []harness.Job{{ID: "jobs/c1/compile", Name: "compile"}}) {
		t.Fatalf("call %+v %v; want the job's id at once", out, err)
	}
	if jobErr != nil || output != "built" {
		t.Fatalf("job output %q %v; want its side effect's value", output, jobErr)
	}
	if got := []string{<-keys, <-keys}; !slices.Equal(got, []string{"jobs/c1/make", "jobs/c1/compile/make"}) || len(calls.recorded) != 1 || len(jobLog.recorded) != 1 {
		t.Fatalf("side effect keys %v, logged %v and %v; want the call's and the job's apart", got, calls.recorded, jobLog.recorded)
	}
	if _, ok := replayed["jobs/c1/compile"]; !ok || len(replayed) != 1 || gone != nil || len(unrecorded) != 0 {
		t.Fatalf("replayed %v, of a removed tool %v, without records %v; want the job's run again, then none", replayed, gone, unrecorded)
	}
	if !errors.Is(fatalErr, tacklr.ErrFailed) {
		t.Fatalf("job with a fatal side effect: %v; want it failed with it", fatalErr)
	}
}

// runJob runs a job's run with the side effects log holds, and returns how
// it ended.
func runJob(t *testing.T, run harness.JobRun, log *effectLog) (output string, err error) {
	t.Helper()
	_ = run(t.Context(), log.effects(), newStream(t).out, func(out string, end error) error {
		output, err = out, end
		return nil
	})
	return output, err
}
