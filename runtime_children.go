package tacklr

import (
	"context"
	"fmt"
	"strings"
)

// JobStart is a specialist a tool call asks the runtime to start: the
// specialist Name on Task, with Fork from a copy of the session's context
// window and user state. The runtime starts and cancels children from the
// call's outcome.
type JobStart struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Task string `json:"task"`
	Fork bool   `json:"fork,omitempty"`
}

// JobEnd is how a job or a specialist ended: its output, or with Failed,
// why it failed.
type JobEnd struct {
	Job
	Output string `json:"output"`
	Failed bool   `json:"failed,omitempty"`
}

func spawnSpecialist(ctx context.Context, args spawnSpecialistArgs, cc *CallContext) (string, error) {
	wait := args.Block == nil || *args.Block
	job, err := cc.spawn(args.Specialist, args.TaskDescriptionAndContext, wait, args.Fork)
	if err != nil || wait {
		return "", err
	}
	return fmt.Sprintf("Specialist %s started (name=%s). The result arrives as a later message. Use list_children to inspect, or cancel_child to stop it.", job.ID, job.Name), nil
}

func listChildren(_ context.Context, _ listChildrenArgs, cc *CallContext) (string, error) {
	jobs := cc.children()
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

func cancelChild(_ context.Context, args cancelChildArgs, cc *CallContext) (string, error) {
	if err := cc.cancelChild(args.ChildID); err != nil {
		return "", err
	}
	return fmt.Sprintf("Job %s cancelled and removed.", args.ChildID), nil
}
