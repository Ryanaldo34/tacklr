package tacklr

import (
	"context"
	"fmt"
	"maps"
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

// initSpecialists registers worker specs. Invalid or duplicate specs are
// constructor errors: a misconfigured host must not start a harness that
// silently drops workers.
func (h *Harness) initSpecialists(specs []*Specialist) error {
	for _, spec := range specs {
		if err := validateSpecialist(spec); err != nil {
			return err
		}
		if _, exists := h.specialists[spec.Name]; exists {
			return fmt.Errorf("tacklr: duplicate Specialist name %s", spec.Name)
		}
		cp := *spec
		h.specialists[spec.Name] = &cp
	}
	return nil
}

// validateSpecialist checks spec and the specialists nested in it, so
// FindSpecialist meets only valid specs.
func validateSpecialist(spec *Specialist) error {
	if spec == nil {
		return fmt.Errorf("tacklr: Specialist must not be nil")
	}
	if spec.Name == "" {
		return fmt.Errorf("tacklr: Specialist.Name is required")
	}
	if (spec.Model == nil) == (spec.Run == nil) {
		return fmt.Errorf("tacklr: Specialist %s needs exactly one of Model and Run", spec.Name)
	}
	for _, nested := range spec.Specialists {
		if err := validateSpecialist(nested); err != nil {
			return fmt.Errorf("specialist %s: %w", spec.Name, err)
		}
	}
	return nil
}

// formatSpecialistPromptList builds the deterministic AVAILABLE SPECIALISTS list.
func (a *Harness) formatSpecialistPromptList() string {
	names := slices.Sorted(maps.Keys(a.specialists))
	if len(names) == 0 {
		return ""
	}
	var b strings.Builder
	for _, name := range names {
		spec := a.specialists[name]
		if spec.Description != "" {
			fmt.Fprintf(&b, " - %s: %s\n", name, spec.Description)
		} else {
			fmt.Fprintf(&b, " - %s\n", name)
		}
	}
	return b.String()
}

type spawnSpecialistArgs struct {
	TaskDescriptionAndContext string `json:"task_description_and_context" desc:"Clear task goal, acceptance criteria, and helpful context for the worker"`
	Specialist                string `json:"specialist" desc:"Name of a registered specialist to spawn"`
	Block                     *bool  `json:"block" desc:"Wait for the worker and return its result. Defaults to true. Set false to start a job and continue the turn; the result arrives as a later message."`
}

func (a *Harness) spawnTool() *Tool {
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

func (a *Harness) listChildrenTool() *Tool {
	return NewTool(ToolConfig{
		Name:        "list_children",
		DisplayName: "List jobs",
		Description: "Return the running jobs (id, name) without waiting. A specialist waiting for user input still runs. Returns \"No jobs.\" when none run, otherwise a list. Finished job results arrive as later messages; this call does not return those bodies.",
		Category:    message.ToolCategoryExecute,
		Handler:     listChildren,
	})
}

func (a *Harness) cancelChildTool() *Tool {
	return NewTool(ToolConfig{
		Name:        "cancel_child",
		DisplayName: "Cancel job {child_id}",
		Description: "Cancel a job and remove it. Call when that work is no longer needed. Returns that the job was cancelled and removed. Completed and failed jobs are discarded without returning their result. Fails if child_id is empty or unknown.",
		Category:    message.ToolCategoryExecute,
		Handler:     cancelChild,
	})
}

// FindSpecialist is the specialist name in specs or nested in them; nil
// when there is none.
func FindSpecialist(specs []*Specialist, name string) *Specialist {
	for _, spec := range specs {
		if spec.Name == name {
			return spec
		}
		if found := FindSpecialist(spec.Specialists, name); found != nil {
			return found
		}
	}
	return nil
}
