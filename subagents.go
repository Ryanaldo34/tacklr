package tacklr

import (
	"fmt"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/message"
)

// Specialist is an agent the agent starts with spawn_specialist, as a
// child session with a log of its own. It keeps the agent's world (VFS,
// brain, MCP); its fields replace model, instructions, tools and nested
// Specialists, and it skips the plan lock. Model is required.
type Specialist struct {
	Name        string
	Description string

	Model        Model
	Instructions string
	Tools        []*Tool
	// Specialists are the specialists this one may start.
	Specialists []*Specialist
}

// formatSpecialistPromptList builds the deterministic AVAILABLE SPECIALISTS list.
func (a *Harness) formatSpecialistPromptList() string {
	specs := slices.SortedFunc(slices.Values(a.opts.Specialists), func(x, y *Specialist) int { return strings.Compare(x.Name, y.Name) })
	var b strings.Builder
	for _, spec := range specs {
		if spec.Description != "" {
			fmt.Fprintf(&b, " - %s: %s\n", spec.Name, spec.Description)
		} else {
			fmt.Fprintf(&b, " - %s\n", spec.Name)
		}
	}
	return b.String()
}

type spawnSpecialistArgs struct {
	TaskDescriptionAndContext string `json:"task_description_and_context" desc:"Clear task goal, acceptance criteria, and helpful context for the worker"`
	Specialist                string `json:"specialist" desc:"Name of a registered specialist to spawn"`
	Block                     *bool  `json:"block" desc:"Wait for the worker and return its result. Defaults to true. Set false to start it and continue the turn; the result arrives as a later message."`
	Fork                      bool   `json:"fork" desc:"Start the worker from a copy of this conversation and the session's state, so it knows what you know. False starts it with only the task."`
}

func spawnTool() *Tool {
	return NewTool(ToolConfig{
		Name:        "spawn_specialist",
		DisplayName: "Spawn {specialist}",
		Description: "Run a named specialist on a focused subtask when work can proceed in parallel or needs substantial research or analysis and you only need the final output. When block is true (the default), waits and returns the specialist's result. When block is false, starts it and returns its id; the result arrives later as a message and the current turn can continue. With fork, the specialist starts from a copy of this conversation; without, from the task alone. Fails if the specialist is unknown or the task is empty.",
		Category:    message.ToolCategoryExecute,
		Handler:     spawnSpecialist,
	})
}

type listChildrenArgs struct{}

type cancelChildArgs struct {
	ChildID string `json:"child_id" desc:"Id of a running job or specialist, from list_children"`
}

func listChildrenTool() *Tool {
	return NewTool(ToolConfig{
		Name:        "list_children",
		DisplayName: "List jobs",
		Description: "Return the running jobs and specialists (id, name) without waiting: the specialists spawn_specialist started without blocking, and the jobs tools queued. A specialist waiting for user input still runs. Returns \"No jobs.\" when none run, otherwise a list. Finished results arrive as later messages; this call does not return those bodies.",
		Category:    message.ToolCategoryExecute,
		Handler:     listChildren,
	})
}

func cancelChildTool() *Tool {
	return NewTool(ToolConfig{
		Name:        "cancel_child",
		DisplayName: "Cancel job {child_id}",
		Description: "Cancel a running job or specialist and remove it. Call when that work is no longer needed. Returns that it was cancelled and removed; its result never arrives. Fails if child_id is empty or unknown.",
		Category:    message.ToolCategoryExecute,
		Handler:     cancelChild,
	})
}
