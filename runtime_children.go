package tacklr

import (
	"context"
	"fmt"
	"strings"
)

// ChildID is the id of the child session a tool call starts, under its
// parent's id. It comes from the call, so a parked call that runs again
// once it is answered names the child it started.
func ChildID(parent, name, callID string) string {
	return fmt.Sprintf("%s/j/%s/%s", parent, name, callID)
}

// JobStart is a child a tool call asks the runtime to start: the
// specialist Name on Task. The runtime starts and cancels children from the
// call's outcome.
type JobStart struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Task string `json:"task"`
}

// JobEnd is how a job ended: its output, or with Failed, why it failed.
type JobEnd struct {
	Job
	Output string `json:"output"`
	Failed bool   `json:"failed,omitempty"`
}

func spawnSpecialist(ctx context.Context, args spawnSpecialistArgs, cc *CallContext) (string, error) {
	wait := args.Block == nil || *args.Block
	job, err := cc.Schedule(ctx, JobRequest{Name: args.Specialist, Task: args.TaskDescriptionAndContext, Wait: wait})
	if err != nil || wait {
		return "", err
	}
	return fmt.Sprintf("Job %s scheduled (name=%s). The result arrives as a later message. Use list_children to inspect, or cancel_child to stop it.", job.ID, job.Name), nil
}

func listChildren(_ context.Context, _ listChildrenArgs, cc *CallContext) (string, error) {
	jobs := cc.Jobs()
	if len(jobs) == 0 {
		return "No jobs.", nil
	}
	var b strings.Builder
	b.WriteString("Running jobs:\n")
	for _, j := range jobs {
		fmt.Fprintf(&b, "- id=%s name=%s\n", j.ID, j.Name)
	}
	b.WriteString("Results arrive as later messages. Use cancel_child to stop a job.")
	return b.String(), nil
}

func cancelChild(ctx context.Context, args cancelChildArgs, cc *CallContext) (string, error) {
	if err := cc.CancelJob(ctx, args.ChildID); err != nil {
		return "", err
	}
	return fmt.Sprintf("Job %s cancelled and removed.", args.ChildID), nil
}
