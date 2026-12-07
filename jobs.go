package tacklr

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/model"
)

// Specialist is an agent the agent starts with spawn_specialist, as a
// child session with a log of its own. It keeps the agent's world (VFS,
// brain, MCP); its fields replace model, instructions, tools and nested
// Specialists, and it skips the plan lock. Model is required.
type Specialist struct {
	Name        string
	Description string

	Model        model.Model
	Instructions string
	Tools        []*Tool
	// Specialists are the specialists this one may start.
	Specialists []*Specialist
}

// Job is one running child of the current session: a job a call queued
// (CallContext.Queue), Name its key, or a specialist it started, Name the
// specialist's. A finished one leaves the list when its result arrives,
// and a specialist waiting for input still runs.
type Job struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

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

// specialistList is the specialists, in name order, as the system prompt
// lists them.
func specialistList(specs []*Specialist) string {
	var b strings.Builder
	for _, spec := range slices.SortedFunc(slices.Values(specs), func(x, y *Specialist) int { return strings.Compare(x.Name, y.Name) }) {
		if spec.Description != "" {
			fmt.Fprintf(&b, " - %s: %s\n", spec.Name, spec.Description)
		} else {
			fmt.Fprintf(&b, " - %s\n", spec.Name)
		}
	}
	return b.String()
}

type spawnSpecialistArgs struct {
	TaskDescriptionAndContext string `json:"task_description_and_context" desc:"Clear task goal, acceptance criteria, and helpful context for the specialist"`
	Specialist                string `json:"specialist" desc:"Name of a registered specialist to spawn"`
	Block                     *bool  `json:"block" desc:"Wait for the specialist and return its result. Defaults to true. Set false to start it and continue the turn; the result arrives as a later message."`
	Fork                      bool   `json:"fork" desc:"Start the specialist from a copy of this conversation and the session's state, so it knows what you know. False starts it with only the task."`
}

func spawnTool() *Tool {
	return NewTool(ToolConfig{
		Name:        "spawn_specialist",
		DisplayName: "Spawn {specialist}",
		Description: "Run a named specialist on a focused subtask when work can proceed in parallel or needs substantial research or analysis and you only need the final output. When block is true (the default), waits and returns the specialist's result. When block is false, starts it and returns its id; the result arrives later as a message and the current turn can continue. With fork, the specialist starts from a copy of this conversation; without, from the task alone. Fails if the specialist is unknown or the task is empty.",
		Category:    message.ToolCategoryExecute,
		Handler: func(_ context.Context, args spawnSpecialistArgs, cc *CallContext) (string, error) {
			wait := args.Block == nil || *args.Block
			job, err := cc.Spawn(Spawn{Specialist: args.Specialist, Task: args.TaskDescriptionAndContext, Block: wait, Fork: args.Fork})
			if err != nil || wait {
				return "", err
			}
			return fmt.Sprintf("Specialist %s started (name=%s). The result arrives as a later message. Use list_children to inspect, or cancel_child to stop it.", job.ID, job.Name), nil
		},
	})
}

func listChildrenTool() *Tool {
	return NewTool(ToolConfig{
		Name:        "list_children",
		DisplayName: "List jobs",
		Description: "Return the running jobs and specialists (id, name) without waiting: the specialists spawn_specialist started without blocking, and the jobs tools queued. A specialist waiting for user input still runs. Returns \"No jobs.\" when none run, otherwise a list. Finished results arrive as later messages; this call does not return those bodies.",
		Category:    message.ToolCategoryExecute,
		Handler: func(_ context.Context, cc *CallContext) (string, error) {
			running := cc.Children()
			if len(running) == 0 {
				return "No jobs.", nil
			}
			var b strings.Builder
			b.WriteString("Running jobs:\n")
			for _, j := range running {
				fmt.Fprintf(&b, "- id=%s name=%s\n", j.ID, j.Name)
			}
			b.WriteString("Results arrive as later messages. Use cancel_child to stop a job.")
			return b.String(), nil
		},
	})
}

func cancelChildTool() *Tool {
	return NewTool(ToolConfig{
		Name:        "cancel_child",
		DisplayName: "Cancel job {child_id}",
		Description: "Cancel a running job or specialist and remove it. Call when that work is no longer needed. Returns that it was cancelled and removed; its result never arrives. Fails if child_id is empty or unknown.",
		Category:    message.ToolCategoryExecute,
		Handler: func(_ context.Context, args struct {
			ChildID string `json:"child_id" desc:"Id of a running job or specialist, from list_children"`
		}, cc *CallContext) (string, error) {
			if err := cc.CancelChild(args.ChildID); err != nil {
				return "", err
			}
			return fmt.Sprintf("Job %s cancelled and removed.", args.ChildID), nil
		},
	})
}
