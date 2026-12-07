package tacklr

import (
	"context"
	"strings"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/session"
)

// Middleware tells the harness what to do with a tool's calls; it never
// calls the tool. A tool runs its own: ToolConfig.Middleware, or Tool.With
// for a tool another package built; an MCP server's tools have none. An
// agent host's middleware runs in the agent host, and sees the session's user state and todos, never
// its window. Either func may be nil. The harness rules come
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

// instructionKinds are the kinds' names, in telemetry and on the agent host
// link.
var instructionKinds = [...]string{InstructRun: agenthost.InstructRun, InstructAsk: agenthost.InstructAsk, InstructDeny: agenthost.InstructDeny}

// instructionKindOf is the kind of each name of instructionKinds.
var instructionKindOf = map[string]InstructionKind{agenthost.InstructRun: InstructRun, agenthost.InstructAsk: InstructAsk, agenthost.InstructDeny: InstructDeny}

// String is the kind's name in telemetry: run, ask or deny.
func (k InstructionKind) String() string {
	return instructionKinds[k]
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

// strongest is the strongest of ins, whatever their order, with the
// reasons of the instructions of its kind joined: the run of none.
func strongest(ins []Instruction) Instruction {
	var won Instruction
	for _, in := range ins {
		switch {
		case in.Kind > won.Kind:
			won = in
		case in.Kind == won.Kind && in.Reason != "":
			won.Reason = strings.TrimPrefix(won.Reason+"; "+in.Reason, "; ")
		}
	}
	return won
}

// decide is what the harness does with a call given the instructions its
// Befores gave, whatever their order, and the user's answer to it (the
// call's own answer, else the tool's remembered always-answer, with the
// user's note): the instruction it runs or asks under, or the correction
// it fails with. A rejection fails it; then the strongest instruction
// wins, with the reasons of its kind joined; a deny fails it, and an
// allow-always turns an ask into a run.
func decide(ins []Instruction, answer session.PermissionOption, note string) (Instruction, error) {
	won := strongest(ins)
	switch {
	case answer == session.RejectOnce || answer == session.RejectAlways:
		msg := "rejected by the user. Do not retry this tool unless the task can proceed another way"
		if note != "" {
			msg += ". The user said: " + note
		}
		return won, Correction(nil, msg)
	case won.Kind == InstructDeny:
		msg := "denied"
		if won.Reason != "" {
			msg += ": " + won.Reason
		}
		return won, Correction(nil, msg+". Do not retry this tool unless the task can proceed another way")
	case won.Kind == InstructAsk && answer == session.AllowAlways:
		return Instruction{}, nil
	}
	return won, nil
}
