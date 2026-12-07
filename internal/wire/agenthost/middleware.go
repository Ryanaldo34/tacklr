package agenthost

import "encoding/json"

// The frame types of a middleware stream. The engine sends one request,
// before or after, once the agent host attached; the agent host answers it with a
// result, Instructions for before and Output for after, or an error, and
// the stream ends.
const (
	TypeBefore = "before"
	TypeAfter  = "after"
)

// Invocation is the body of before and after: the call of a tool as its
// middleware sees it, the tool by its name and namespace, the session it
// runs in, the session's user state and todos as the call sees them (for
// after, with the call's writes), and whether its auto-approve is on.
// Output is the tool's output, on after only.
type Invocation struct {
	Tool        string                     `json:"tool"`
	Namespace   string                     `json:"namespace,omitempty"`
	CallID      string                     `json:"call_id"`
	Arguments   string                     `json:"arguments"`
	Session     Session                    `json:"session"`
	Values      map[string]json.RawMessage `json:"values,omitempty"`
	Todos       []Todo                     `json:"todos,omitempty"`
	AutoApprove bool                       `json:"auto_approve,omitempty"`
	Output      string                     `json:"output,omitempty"`
}

// The kinds of an Instruction.
const (
	InstructRun  = "run"
	InstructAsk  = "ask"
	InstructDeny = "deny"
)

// Instruction is what a Before tells the engine to do with a call, and
// why.
type Instruction struct {
	Kind   string `json:"kind"`
	Reason string `json:"reason,omitempty"`
}

// Instructions is the result of before: the instruction of every Before of
// the tool.
type Instructions struct {
	Instructions []Instruction `json:"instructions"`
}

// Output is the result of after: the output the tool's Afters left.
type Output struct {
	Output string `json:"output"`
}
