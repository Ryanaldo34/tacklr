package tacklr

import (
	"context"
)

// Middleware tells the harness what to do with a tool's calls; it never
// calls the tool. A tool runs its own: ToolConfig.Middleware, Tool.With
// for a tool another package built, and AgentOptions.MCPMiddleware for an
// MCP server's tools. Either func may be nil. The harness rules come
// first: a call to no tool, ask_user, the planning lock, and the user's
// remembered always-answers.
//
// Before runs before the call's tool, once: every Before of the tool
// runs, and the strongest Instruction wins (Deny, then Ask, then Run),
// whatever their order. A Before error fails the call as a tool error.
// The instruction is logged with the call, so a call its user answered
// runs without Before running again.
//
// After runs once the tool returned its output, before the call's result
// is logged, in order, each on the previous one's result; the log holds
// the last. It may redact or rewrite the result, or return a Correction
// to make it one. An error fails the call as a tool error. A call whose
// tool did not return an output (denied, asking, failed, waiting on a
// job) has no After, and After cannot ask its user.
type Middleware struct {
	Before func(ctx context.Context, call ToolInvocation) (Instruction, error)
	After  func(ctx context.Context, call ToolInvocation, result ToolOutcome) (ToolOutcome, error)
}

// ToolInvocation is a tool call as middleware sees it: the tool by the
// name the model calls it (namespace__name for a namespaced tool), the
// call's id and JSON arguments, the session's State as the call sees it
// (with its own writes, for After), and whether the session's auto-approve
// is on.
type ToolInvocation struct {
	Tool        string
	ID          string
	Arguments   string
	State       State
	AutoApprove bool
}

// InstructionKind is what a Before tells the harness to do with a call.
// A higher kind is stronger.
type InstructionKind uint8

const (
	// InstructRun runs the call's tool.
	InstructRun InstructionKind = iota
	// InstructAsk asks the call's user for permission before its tool
	// runs.
	InstructAsk
	// InstructDeny fails the call with its reason, for the model to
	// correct, without asking.
	InstructDeny
)

// String is the kind's name in telemetry: run, ask or deny.
func (k InstructionKind) String() string {
	return [...]string{"run", "ask", "deny"}[k]
}

// Instruction is what a Before tells the harness to do with a call, and
// why. The zero Instruction runs the call; Ask and Deny make the
// others.
type Instruction struct {
	Kind   InstructionKind `json:"kind,omitempty"`
	Reason string          `json:"reason,omitempty"`
}

// Ask parks the call before its tool runs, asking its user for
// permission, with reason in the ask's PermissionAsk.
func Ask(reason string) Instruction {
	return Instruction{Kind: InstructAsk, Reason: reason}
}

// Deny fails the call with reason, for the model to correct, without
// asking its user.
func Deny(reason string) Instruction {
	return Instruction{Kind: InstructDeny, Reason: reason}
}

// AskPermission asks the user's permission before each call of its tool.
var AskPermission = Middleware{Before: func(context.Context, ToolInvocation) (Instruction, error) {
	return Ask(""), nil
}}

// UnlessAutoApprove is m whose Before runs each call while the session's
// auto-approve is on, and gives m.Before's instruction otherwise. m.Before
// is required.
func UnlessAutoApprove(m Middleware) Middleware {
	return Middleware{
		Before: func(ctx context.Context, call ToolInvocation) (Instruction, error) {
			if call.AutoApprove {
				return Instruction{}, nil
			}
			return m.Before(ctx, call)
		},
		After: m.After,
	}
}
