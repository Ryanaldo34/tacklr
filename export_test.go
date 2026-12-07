package tacklr

import (
	"github.com/ryanaldo34/tacklr/internal/builtins"
)

// NewHarness is the harness of runner's session on profile, with no system
// prompt, for the harness's tests that run tools in process.
func NewHarness(runner *ToolRunner, profile Profile) *Harness {
	return newHarness(runner, profile, "")
}

// PlanTools are the plan built-ins, for the harness's tests that plan in
// process.
func PlanTools() []*Tool {
	d := builtins.Load()
	return []*Tool{createPlanTool(d), editPlanTool(d), completeTodoTool(d), listPlanTool(d)}
}

// ChildTools are the children built-ins, for the runner's tests that
// start and stop children in process.
func ChildTools() []*Tool {
	d := builtins.Load()
	return []*Tool{spawnTool(d), listChildrenTool(d), cancelChildTool(d)}
}
