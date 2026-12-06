package tacklr_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
)

// jobs is a harness of session "jobs" with the researcher specialist.
func jobs(t *testing.T, tools ...*tacklr.Tool) *harness {
	t.Helper()
	model, _ := scripted(t)
	h := harnessFor(t, tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: tools, Specialists: []*tacklr.Specialist{{Name: "researcher", Model: model}}}, tacklr.Turn{ID: "jobs"})
	prompt(t, h, "go")
	return h
}

// runJobCall runs in on h with the session's running jobs.
func runJobCall(t *testing.T, h *harness, in tacklr.CallIn, running ...string) tacklr.CallOut {
	t.Helper()
	for _, id := range running {
		in.Running = append(in.Running, tacklr.Job{ID: id})
	}
	return run(t, h, in)
}

// researcher is the id of a running researcher of session "jobs".
const researcher = "jobs/j/researcher/1"

// spawn is a spawn_specialist call of researcher.
func spawn(more string) tacklr.CallIn {
	return tacklr.CallIn{Tool: call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"look"`+more+`}`)}
}

// TestSpawnSpecialist_withoutBlockStartsASpecialistWhoseResultArrivesLater:
// a spawn that does not block starts the specialist under the session's
// id, forked when it asks, and is done at once.
func TestSpawnSpecialist_withoutBlockStartsASpecialistWhoseResultArrivesLater(t *testing.T) {
	t.Parallel()
	h := jobs(t)

	got := runJobCall(t, h, spawn(`,"block":false,"fork":true`))

	if len(got.Starts) != 1 || !strings.HasPrefix(got.Starts[0].ID, "jobs/j/researcher/") || !strings.Contains(got.Text(), "Specialist "+got.Starts[0].ID+" started") ||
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
	ended := func(output string, failed bool) tacklr.CallIn {
		c := spawn("")
		c.JobEnd = &tacklr.JobEnd{Job: tacklr.Job{ID: researcher, Name: "researcher"}, Output: output, Failed: failed}
		return c
	}

	found := run(t, h, ended("found it", false))
	lost := run(t, h, ended("it broke", true))

	if found.Text() != "found it" || lost.Text() != "it broke" {
		t.Fatalf("ends = %+v, %+v; want each output as the result", found, lost)
	}
}

// TestListChildren_listsTheSessionsRunningJobs: list_children, which an
// agent without specialists has for the jobs its tools queue, says there
// are none, or lists each running one.
func TestListChildren_listsTheSessionsRunningJobs(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t)
	h := harnessFor(t, tacklr.AgentOptions{Model: model, MaxWindowSize: 8192}, tacklr.Turn{ID: "jobs"})

	none := runJobCall(t, h, tacklr.CallIn{Tool: call("l1", "list_children", "{}")}).Text()
	listed := runJobCall(t, h, tacklr.CallIn{Tool: call("l2", "list_children", "{}")}, "jobs/c1/compile").Text()

	if none != "No jobs." || !strings.Contains(listed, "id=jobs/c1/compile") {
		t.Fatalf("list = %q, then %q; want no jobs, then the running job", none, listed)
	}
}

// TestCancelChild_stopsARunningJob: cancel_child stops the job it names.
func TestCancelChild_stopsARunningJob(t *testing.T) {
	t.Parallel()
	h := jobs(t)

	got := runJobCall(t, h, tacklr.CallIn{Tool: call("x1", "cancel_child", `{"child_id":"`+researcher+`"}`)}, researcher)

	if !slices.Equal(got.Cancels, []string{researcher}) {
		t.Fatalf("cancel = %+v, want %s stopped", got.Cancels, researcher)
	}
}

// TestJobTools_aBadRequestIsTheModelsToCorrect: a spawn with no name or no
// task, an unknown specialist, and a cancel of an unknown id name what is
// wrong.
func TestJobTools_aBadRequestIsTheModelsToCorrect(t *testing.T) {
	t.Parallel()
	h := jobs(t)
	for want, tc := range map[string]message.ToolCall{
		"a task is required":                    call("s", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":" "}`),
		"a specialist name is required":         call("s", "spawn_specialist", `{"specialist":"","task_description_and_context":"x"}`),
		"nobody is not a registered specialist": call("s", "spawn_specialist", `{"specialist":"nobody","task_description_and_context":"x"}`),
		`"job-1" is none of the session's jobs`: call("x", "cancel_child", `{"child_id":"job-1"}`),
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()

			got := runJobCall(t, h, tacklr.CallIn{Tool: tc}).Text()

			if !strings.Contains(got, want) {
				t.Fatalf("result = %q, want %q", got, want)
			}
		})
	}
}

// TestQueue_aJobIsASideEffectOfItsCall: Queue gives the job's id at once
// and its run to the runtime; the job's side effects are its own, apart
// from its call's of the same key; a job cannot queue one, and a key the
// call used already fails it.
func TestQueue_aJobIsASideEffectOfItsCall(t *testing.T) {
	t.Parallel()
	// Arrange
	keys := make(chan string, 2)
	build := tool("build", func(cc *tacklr.CallContext) (string, error) {
		_, _ = tacklr.SideEffect(cc, "make", tacklr.Retry{}, func(_ context.Context, at tacklr.Attempt) (string, error) {
			keys <- at.Key
			return "prepared", nil
		})
		job, err := cc.Queue("compile", func(_ context.Context, jc *tacklr.CallContext) (string, error) {
			made, _ := tacklr.SideEffect(jc, "make", tacklr.Retry{}, func(_ context.Context, at tacklr.Attempt) (string, error) {
				keys <- at.Key
				return "built", nil
			})
			_, err := jc.Queue("nested", func(context.Context, *tacklr.CallContext) (string, error) { return "", nil })
			return made + ", " + err.Error(), nil
		})
		return "started " + job.ID, err
	})
	twice := tool("twice", func(cc *tacklr.CallContext) (string, error) {
		for range 2 {
			if _, err := cc.Queue("compile", func(context.Context, *tacklr.CallContext) (string, error) { return "", nil }); err != nil {
				return "", err
			}
		}
		return "both", nil
	})
	h := jobs(t, build, twice)
	calls, jobLog := &effectLog{}, &effectLog{}

	// Act
	out, err := h.Harness.RunCall(t.Context(), h.st, nil, tacklr.CallIn{Tool: call("c1", "build", "{}")}, calls.effects(), newStream(t).out)
	output, jobErr := out.Runs["jobs/c1/compile"](t.Context(), jobLog.effects(), newStream(t).out)
	queuedTwice := run(t, h, tacklr.CallIn{Tool: call("c2", "twice", "{}")}).Text()

	// Assert
	if err != nil || out.Text() != "started jobs/c1/compile" || !slices.Equal(out.Queued, []tacklr.Job{{ID: "jobs/c1/compile", Name: "compile"}}) {
		t.Fatalf("call %+v %v; want the job's id at once", out, err)
	}
	if jobErr != nil || !strings.HasPrefix(output, "built, ") || !strings.Contains(output, "A job cannot queue jobs") {
		t.Fatalf("job output %q %v; want its side effect's value and its Queue refused", output, jobErr)
	}
	if got := []string{<-keys, <-keys}; !slices.Equal(got, []string{"jobs/c1/make", "jobs/c1/compile/make"}) || len(calls.recs) != 1 || len(jobLog.recs) != 1 {
		t.Fatalf("side effect keys %v, logged %v and %v; want the call's and the job's apart", got, calls.recs, jobLog.recs)
	}
	if !strings.Contains(queuedTwice, `side effect "compile" ran twice`) {
		t.Fatalf("queued twice: %q; want the call failed", queuedTwice)
	}
}
