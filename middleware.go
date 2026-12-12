package tacklr

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
)

// Middleware tells the engine what to do with a tool's calls; it never
// calls the tool. A tool runs its own: ToolConfig.Middleware, or Tool.With
// for a tool another package built; an MCP server's tools have none.
// Middleware runs in the agent host, and sees the session's user state
// and todos, never its context window. Either func may be nil. The
// engine's own rules come first: a call to no tool, ask_user, the
// planning lock (ToolAccess), and the user's remembered always-answers.
//
// Before runs before the call's tool, once: every Before of the tool
// runs, and the strongest Instruction wins (Deny, then Ask, then Run),
// whatever their order. A Before error fails the call as a tool error.
// The instruction is logged with the call, so a call its user answered
// runs without Before running again.
//
// After runs once the tool returned its output, before the call's result
// is logged, in order, each on the previous one's output; the log holds
// the last. It may redact or rewrite the output, or return a Correction
// to make it one. An error fails the call as a tool error. A call whose
// tool did not return an output (denied, asking, failed, waiting on a
// job) has no After, and After cannot ask its user.
type Middleware struct {
	Before func(ctx context.Context, call ToolInvocation) (Instruction, error)
	After  func(ctx context.Context, call ToolInvocation, output string) (string, error)
}

// ToolInvocation is a tool call as middleware sees it: the tool by the
// name the model calls it (namespace__name for a namespaced tool), the
// call's id and JSON arguments, the session's user state, by key as JSON,
// and its todos as the call sees them (with its own writes, for After),
// and whether the session's auto-approve is on.
type ToolInvocation struct {
	Tool        string
	ID          string
	Arguments   string
	Values      map[string]json.RawMessage
	Todos       []Todo
	AutoApprove bool
}

// InstructionKind is what a Before tells the engine to do with a call.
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

// instructionKinds are the kinds' names, in telemetry and on the agent
// host link.
var instructionKinds = [...]string{InstructRun: agenthost.InstructRun, InstructAsk: agenthost.InstructAsk, InstructDeny: agenthost.InstructDeny}

// String is the kind's name in telemetry: run, ask or deny, and
// InstructionKind(n) for a kind that is none of them.
func (k InstructionKind) String() string {
	if int(k) < len(instructionKinds) {
		return instructionKinds[k]
	}
	return fmt.Sprintf("InstructionKind(%d)", k)
}

// Instruction is what a Before tells the engine to do with a call, and
// why. The zero Instruction runs the call; Ask and Deny make the
// others.
type Instruction struct {
	Kind   InstructionKind
	Reason string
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

// befores runs every Before of mws on call, and is the instructions they
// gave, in order. It fails with the first Before's error.
func befores(ctx context.Context, mws []Middleware, call ToolInvocation) ([]Instruction, error) {
	var ins []Instruction
	for _, m := range mws {
		if m.Before == nil {
			continue
		}
		in, err := m.Before(ctx, call)
		if err != nil {
			return nil, err
		}
		ins = append(ins, in)
	}
	return ins, nil
}

// afters runs each After of mws on call, in order, each on the output the
// previous one left, from the tool's output, and is the output the last
// one left. It fails with the first After's error.
func afters(ctx context.Context, mws []Middleware, call ToolInvocation, output string) (string, error) {
	for _, m := range mws {
		if m.After == nil {
			continue
		}
		var err error
		if output, err = m.After(ctx, call, output); err != nil {
			return "", err
		}
	}
	return output, nil
}
