package harness

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"
	"time"

	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// Tool is a tool a session's model calls, as the engine runs it: an agent
// host's (hosted.tool) or an MCP server's (connectMCP). title is the
// call's title for clients, with {param} filled from the call's
// arguments; writes is whether it writes, which the planning lock holds
// back; alone is whether its calls run alone in their reply's round; its
// middleware runs in its agent host.
type Tool struct {
	name        string
	namespace   string
	displayName string
	description string
	category    message.ToolCategory
	writes      bool
	timeout     time.Duration
	alone       bool
	middleware  []middleware
	handler     func(ctx context.Context, args json.RawMessage, cc *callContext) (string, error)
	parameters  map[string]any
	strict      bool
}

// qualifiedName is the name the model calls the tool by: namespace__name
// for a namespaced tool, else its name.
func (t *Tool) qualifiedName() string {
	return message.QualifiedName(t.namespace, t.name)
}

// def is the tool as a model request offers it: strict when its schema is
// (an MCP server's schema is its own, and never strict).
func (t *Tool) def() model.ToolDef {
	return model.ToolDef{Name: t.qualifiedName(), Description: t.description, Parameters: t.parameters, Strict: t.strict}
}

// titleParam matches a {param} placeholder of a title.
var titleParam = regexp.MustCompile(`\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// title is the title of a call of t with args, for clients: its title
// with each {param} filled from args' top-level string arguments (empty
// when there is none), else its qualified name.
func (t *Tool) title(args string) string {
	if t.displayName == "" {
		return t.qualifiedName()
	}
	var values map[string]any
	_ = json.Unmarshal([]byte(args), &values)
	return titleParam.ReplaceAllStringFunc(t.displayName, func(m string) string {
		s, _ := values[m[1:len(m)-1]].(string)
		return s
	})
}

// middleware is what the engine asks an agent host tool's middleware: its
// Befores' strongest instruction, and the output its Afters leave. Either
// may be nil.
type middleware struct {
	Before func(ctx context.Context, call toolInvocation) (Instruction, error)
	After  func(ctx context.Context, call toolInvocation, output string) (string, error)
}

// toolInvocation is a tool call as middleware sees it: the tool by its
// qualified name, the call's id and JSON arguments, the session's State as
// the call sees it (with its own writes, for After), and whether the
// session's auto-approve is on.
type toolInvocation struct {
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

// instructionKinds are the kinds' names, in telemetry and on the agent
// host link.
var instructionKinds = [...]string{InstructRun: agenthost.InstructRun, InstructAsk: agenthost.InstructAsk, InstructDeny: agenthost.InstructDeny}

// instructionKindOf is the kind of each name of instructionKinds.
var instructionKindOf = map[string]InstructionKind{agenthost.InstructRun: InstructRun, agenthost.InstructAsk: InstructAsk, agenthost.InstructDeny: InstructDeny}

// String is the kind's name in telemetry: run, ask or deny.
func (k InstructionKind) String() string {
	return instructionKinds[k]
}

// Instruction is what a Before told the harness to do with a call, and
// why, as the call's outcome logs it.
type Instruction struct {
	Kind   InstructionKind `json:"kind,omitempty"`
	Reason string          `json:"reason,omitempty"`
}

// befores runs every Before of mws on call, and is the instructions they
// gave, in order. It fails with the first Before's error.
func befores(ctx context.Context, mws []middleware, call toolInvocation) ([]Instruction, error) {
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
func afters(ctx context.Context, mws []middleware, call toolInvocation, output string) (string, error) {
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
		return won, fault.Correction(nil, msg)
	case won.Kind == InstructDeny:
		msg := "denied"
		if won.Reason != "" {
			msg += ": " + won.Reason
		}
		return won, fault.Correction(nil, msg+". Do not retry this tool unless the task can proceed another way")
	case won.Kind == InstructAsk && answer == session.AllowAlways:
		return Instruction{}, nil
	}
	return won, nil
}

// Job is one running child of the current session: a job a call queued,
// Name its key, or a specialist it started, Name the specialist's. A
// finished one leaves the list when its result arrives, and a specialist
// waiting for input still runs.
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
