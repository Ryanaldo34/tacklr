package tacklr_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/brain/storetest"
	"github.com/ryanaldo34/tacklr/message"
)

// ci is a Run specialist.
var ci = &tacklr.Specialist{Name: "ci", Run: func(context.Context, string) (string, error) { return "built", nil }}

// jobs is a harness of session "jobs" with the researcher specialist, the
// ci Run specialist, room for one running job and a Brain with no Episode
// kind, whose build tool notes the job's name and schedules it, waiting
// on it when asked, and twice schedules ci twice in one call.
func jobs(t *testing.T) *harness {
	t.Helper()
	build := tacklr.NewTool(tacklr.ToolConfig{Name: "build", Handler: func(ctx context.Context, args struct {
		Name string `json:"name"`
		Task string `json:"task"`
		Wait bool   `json:"wait"`
	}, cc *tacklr.CallContext) (string, error) {
		_ = cc.StateSet("built", args.Name)
		job, err := cc.Schedule(ctx, tacklr.JobRequest{Name: args.Name, Task: args.Task, Wait: args.Wait})
		return job.ID, err
	}})
	twice := tacklr.NewTool(tacklr.ToolConfig{Name: "twice", Handler: func(ctx context.Context, cc *tacklr.CallContext) (string, error) {
		for range 2 {
			if _, err := cc.Schedule(ctx, tacklr.JobRequest{Name: "ci", Task: "test"}); err != nil {
				return "", err
			}
		}
		var ids []string
		for _, j := range cc.Jobs() {
			ids = append(ids, j.ID)
		}
		return strings.Join(ids, ","), nil
	}})
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithKinds(brain.KindSpec{Kind: "Fact", IsParent: true}))
	if err != nil {
		t.Fatal(err)
	}
	model, _ := scripted(t)
	opts := tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{build, twice}, Brain: eng, SearchNamespace: storetest.Namespace(t, "org", "acme"),
		Specialists: []*tacklr.Specialist{{Name: "researcher", Model: model}, ci}}
	h := harnessFor(t, opts, tacklr.Turn{ID: "jobs", MaxJobs: 1})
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

var (
	researcher = tacklr.ChildID("jobs", "researcher", "sp1")
	ciJob      = tacklr.ChildID("jobs", "ci", "b1")
)

// spawn is a spawn_specialist call of researcher.
func spawn(block string) tacklr.CallIn {
	return tacklr.CallIn{Tool: call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"look"`+block+`}`)}
}

// TestSpawnSpecialist_withoutBlockStartsAJobWhoseResultArrivesLater: a
// spawn that does not block starts the specialist and is done at once.
func TestSpawnSpecialist_withoutBlockStartsAJobWhoseResultArrivesLater(t *testing.T) {
	t.Parallel()
	h := jobs(t)

	got := runJobCall(t, h, spawn(`,"block":false`))

	if !strings.Contains(got.Text(), "Job "+researcher+" scheduled") || !slices.Equal(got.Starts, []tacklr.JobStart{{ID: researcher, Name: "researcher", Task: "look"}}) {
		t.Fatalf("spawn = %+v, want a started specialist job", got)
	}
}

// TestSpawnSpecialist_aBlockingSpawnWaitsOnItsSpecialist: a spawn that
// blocks waits on the job it starts.
func TestSpawnSpecialist_aBlockingSpawnWaitsOnItsSpecialist(t *testing.T) {
	t.Parallel()
	h := jobs(t)

	waits := runJobCall(t, h, spawn(""))

	if !waits.Waits() || waits.Await != researcher {
		t.Fatalf("spawn = %+v, want it to wait on %s", waits, researcher)
	}
}

// TestRunCall_aWaitingCallEndsWithItsJob: a call that waits on a job is
// done with the job's output, or a failed job's error, once the job ended,
// and its round commits the result with what the call wrote before it
// waited.
func TestRunCall_aWaitingCallEndsWithItsJob(t *testing.T) {
	t.Parallel()
	h := jobs(t)
	in := tacklr.CallIn{Tool: call("b1", "build", `{"name":"ci","task":"test","wait":true}`)}
	waited := runJobCall(t, h, in)
	ended := func(output string, failed bool) tacklr.Call {
		c := tacklr.Call{In: in, Out: waited}
		c.In.JobEnd = &tacklr.JobEnd{Job: tacklr.Job{ID: ciJob, Name: "ci"}, Output: output, Failed: failed}
		return c
	}

	built, err := h.Harness.RunCall(t.Context(), ended("built it", false), newStream(t).out)
	broke, _ := h.Harness.RunCall(t.Context(), ended("it broke", true), newStream(t).out)
	r := round(in.Tool)
	r.Calls[0] = tacklr.Call{In: ended("built it", false).In, Out: built}
	commitErr := h.Commit(t.Context(), tacklr.CommitIn{Round: r}, newStream(t).out)

	if err != nil || built.Text() != "built it" || broke.Text() != "it broke" {
		t.Fatalf("job ends = %+v %v, %+v; want each output as the result", built, err, broke)
	}
	if window := h.st.Window; commitErr != nil || window[len(window)-1].Content != "built it" || values(t, h)["built"] != "ci" {
		t.Fatalf("commit = %v, window %q, state %v; want the result and the call's write committed", commitErr, contents(window), values(t, h))
	}
}

// TestListChildren_listsTheSessionsRunningJobs: list_children says there
// are none, or lists each running job, in a session whose only child is a
// Run specialist.
func TestListChildren_listsTheSessionsRunningJobs(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t)
	h := harnessFor(t, tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Specialists: []*tacklr.Specialist{ci}}, tacklr.Turn{ID: "jobs"})

	none := runJobCall(t, h, tacklr.CallIn{Tool: call("l1", "list_children", "{}")}).Text()
	listed := runJobCall(t, h, tacklr.CallIn{Tool: call("l2", "list_children", "{}")}, ciJob).Text()

	if none != "No jobs." || !strings.Contains(listed, "id="+ciJob) {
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

// TestSchedule_startsAJobOnceWithinTheSessionsLimit: a tool's Schedule
// starts a job, and one that already runs is the same job; two of one
// call start it once and Jobs lists it, and a session at its limit
// refuses another.
func TestSchedule_startsAJobOnceWithinTheSessionsLimit(t *testing.T) {
	t.Parallel()
	h := jobs(t)
	build := func(id string) tacklr.CallIn {
		return tacklr.CallIn{Tool: call(id, "build", `{"name":"ci","task":"test"}`)}
	}

	scheduled := runJobCall(t, h, build("b1"))
	again := runJobCall(t, h, build("b1"), ciJob)
	twice := runJobCall(t, h, tacklr.CallIn{Tool: call("t1", "twice", "{}")})
	full := runJobCall(t, h, build("b2"), ciJob)

	if scheduled.Text() != ciJob || len(scheduled.Starts) != 1 || scheduled.Starts[0].Task != "test" || again.Text() != ciJob {
		t.Fatalf("schedule %+v, again while it runs %+v; want one start", scheduled, again)
	}
	if want := tacklr.ChildID("jobs", "ci", "t1"); twice.Text() != want || len(twice.Starts) != 1 {
		t.Fatalf("schedule twice in one call = %+v, want one start of %s that Jobs lists", twice, want)
	}
	if !strings.Contains(full.Text(), "already runs 1 jobs") {
		t.Fatalf("schedule at the limit = %q, want it refused", full.Text())
	}
}

// TestJobTools_aBadRequestIsTheModelsToCorrect: a job with no name or no
// task, an unknown specialist, and a cancel of an unknown job name what is
// wrong.
func TestJobTools_aBadRequestIsTheModelsToCorrect(t *testing.T) {
	t.Parallel()
	h := jobs(t)
	for want, tc := range map[string]message.ToolCall{
		"a task is required":                    call("s", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":" "}`),
		"a job name is required":                call("s", "spawn_specialist", `{"specialist":"","task_description_and_context":"x"}`),
		"nobody is not a registered specialist": call("s", "spawn_specialist", `{"specialist":"nobody","task_description_and_context":"x"}`),
		`job "job-1" is unknown`:                call("x", "cancel_child", `{"child_id":"job-1"}`),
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

// TestCommit_aModelSpecialistsResultIsKeptAsAnEpisode: with the Episode
// kinds in the brain's catalog, the round of calls that waited on a model
// specialist and on a Run specialist keeps the model specialist's result
// as the one Episode later sessions can find.
func TestCommit_aModelSpecialistsResultIsKeptAsAnEpisode(t *testing.T) {
	t.Parallel()
	// Arrange
	const token = "unique-episode-token"
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithKinds(tacklr.EpisodeKinds()...))
	if err != nil {
		t.Fatal(err)
	}
	ns := storetest.Namespace(t, "org", "acme")
	model, _ := scripted(t)
	opts := tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Brain: eng, SearchNamespace: ns,
		Specialists: []*tacklr.Specialist{{Name: "researcher", Model: model}, ci}}
	h := harnessFor(t, opts, tacklr.Turn{ID: "episodes"})
	prompt(t, h, "go")
	r := round(
		call("sp1", "spawn_specialist", `{"specialist":"researcher","task_description_and_context":"look"}`),
		call("sp2", "spawn_specialist", `{"specialist":"ci","task_description_and_context":"build"}`),
	)
	for i, name := range []string{"researcher", "ci"} {
		in := r.Calls[i].In
		in.JobEnd = &tacklr.JobEnd{Job: tacklr.Job{ID: tacklr.ChildID("episodes", name, in.Tool.ID), Name: name}, Output: token + " " + name}
		r.Calls[i] = tacklr.Call{In: in, Out: run(t, h, in)}
	}

	// Act
	commitErr := h.Commit(t.Context(), tacklr.CommitIn{Round: r}, newStream(t).out)

	// Assert
	page, err := eng.Search(t.Context(), brain.Scope{Namespace: ns}, brain.SearchRequest{Query: token, Kind: tacklr.KindEpisode})
	if commitErr != nil || err != nil {
		t.Fatal(commitErr, err)
	}
	hits := slices.Collect(page.Results.Objects())
	if len(hits) != 1 {
		t.Fatalf("episodes %+v; want the model specialist's result kept", hits)
	}
	if kept, err := eng.Get(t.Context(), brain.Scope{Namespace: ns}, hits[0].ID); err != nil || kept.Content != token+" researcher" {
		t.Fatalf("episode %+v %v; want the model specialist's result", kept, err)
	}
}
