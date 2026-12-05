package tacklr

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/message"
)

// Specialist is a child session the agent starts with spawn_specialist, or
// a tool with CallContext.Schedule: a job. It has a Model or a Run func,
// exactly one. A model specialist keeps the agent's world (VFS, brain,
// MCP, interceptors); its fields replace model, instructions, tools and
// nested Specialists, and it skips the plan lock. A Run specialist runs
// Run on its task, and its output is the job's result.
type Specialist struct {
	Name        string
	Description string

	Model        Model
	Instructions string
	Tools        []*Tool
	// Specialists are the specialists this one may start.
	Specialists []*Specialist

	Run func(ctx context.Context, task string) (string, error)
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
	Block                     *bool  `json:"block" desc:"Wait for the worker and return its result. Defaults to true. Set false to start a job and continue the turn; the result arrives as a later message."`
}

func spawnTool() *Tool {
	return NewTool(ToolConfig{
		Name:        "spawn_specialist",
		DisplayName: "Spawn {specialist}",
		Description: "Run a named specialist on a focused subtask when work can proceed in parallel or needs substantial research or analysis and you only need the final output. When block is true (the default), waits and returns the specialist's result. When block is false, schedules a job and returns a job id; the result arrives later as a message and the current turn can continue. Fails if the specialist is unknown or the task is empty.",
		Category:    message.ToolCategoryExecute,
		Handler:     spawnSpecialist,
	})
}

type listChildrenArgs struct{}

type cancelChildArgs struct {
	ChildID string `json:"child_id" desc:"Job id returned by spawn_specialist when block is false"`
}

func listChildrenTool() *Tool {
	return NewTool(ToolConfig{
		Name:        "list_children",
		DisplayName: "List jobs",
		Description: "Return the running jobs (id, name) without waiting. A specialist waiting for user input still runs. Returns \"No jobs.\" when none run, otherwise a list. Finished job results arrive as later messages; this call does not return those bodies.",
		Category:    message.ToolCategoryExecute,
		Handler:     listChildren,
	})
}

func cancelChildTool() *Tool {
	return NewTool(ToolConfig{
		Name:        "cancel_child",
		DisplayName: "Cancel job {child_id}",
		Description: "Cancel a job and remove it. Call when that work is no longer needed. Returns that the job was cancelled and removed. Completed and failed jobs are discarded without returning their result. Fails if child_id is empty or unknown.",
		Category:    message.ToolCategoryExecute,
		Handler:     cancelChild,
	})
}
