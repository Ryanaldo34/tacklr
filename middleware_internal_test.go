package tacklr

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
)

// invoked is the agent host's answer to the middleware invocation typ of
// tool with output, served by serveMiddleware.
func invoked(t *testing.T, tool *Tool, typ, output string) agenthost.Envelope {
	t.Helper()
	w, r := engineSide(t, func(s *hostStream) { serveMiddleware(t.Context(), map[string]*Tool{tool.Name(): tool}, s) })
	req := agenthost.New(typ, nil, agenthost.Invocation{Tool: tool.Name(), CallID: "c1", Arguments: "{}", Output: output})
	req.ID = 1
	_ = agenthost.Write(w, req)
	got, err := agenthost.Read(r)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// answering is a Middleware whose Before gives in, and whose After adds
// suffix to the output.
func answering(in Instruction, suffix string) Middleware {
	return Middleware{
		Before: func(context.Context, ToolInvocation) (Instruction, error) { return in, nil },
		After:  func(_ context.Context, _ ToolInvocation, output string) (string, error) { return output + suffix, nil },
	}
}

// TestServeMiddleware_runsEveryBeforeAndEachAfterInOrder: before answers
// with the instruction of every Before of the tool, in order, and after
// with the output each After left on the previous one's, from the tool's;
// a middleware With attached to a copy runs on the copy alone.
func TestServeMiddleware_runsEveryBeforeAndEachAfterInOrder(t *testing.T) {
	t.Parallel()
	// Arrange
	plain := NewTool(ToolConfig{Name: "t", Handler: func() (string, error) { return "", nil }, Middleware: []Middleware{answering(Ask("review"), " a")}})
	tool := plain.With(answering(Deny("off limits"), " b"))
	var ins agenthost.Instructions
	var out, plainOut agenthost.Output

	// Act
	beforeErr := invoked(t, tool, agenthost.TypeBefore, "").Decode(&ins)
	afterErr := invoked(t, tool, agenthost.TypeAfter, "out").Decode(&out)
	plainErr := invoked(t, plain, agenthost.TypeAfter, "out").Decode(&plainOut)

	// Assert
	want := []agenthost.Instruction{{Kind: agenthost.InstructAsk, Reason: "review"}, {Kind: agenthost.InstructDeny, Reason: "off limits"}}
	if errors.Join(beforeErr, afterErr, plainErr) != nil || !slices.Equal(ins.Instructions, want) || out.Output != "out a b" || plainOut.Output != "out a" {
		t.Fatalf("before %+v, after %q, the original's after %q; want every instruction in order and each After on the last", ins, out.Output, plainOut.Output)
	}
}

// TestServeMiddleware_theFirstErrorIsTheAnswer: past a middleware with
// neither func, a Before or an After that fails or panics answers with
// its error, and the ones after it do not run.
func TestServeMiddleware_theFirstErrorIsTheAnswer(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		before func(context.Context, ToolInvocation) (Instruction, error)
		after  func(context.Context, ToolInvocation, string) (string, error)
		want   [2]string
	}{
		{
			name: "fails",
			before: func(context.Context, ToolInvocation) (Instruction, error) {
				return Instruction{}, errors.New("policy store down")
			},
			after: func(context.Context, ToolInvocation, string) (string, error) { return "", errors.New("redactor down") },
			want:  [2]string{"policy store down", "redactor down"},
		},
		{
			name:   "panics",
			before: func(context.Context, ToolInvocation) (Instruction, error) { panic("policy store down") },
			after:  func(context.Context, ToolInvocation, string) (string, error) { panic("redactor down") },
			want:   [2]string{"failed: panicked: policy store down", "failed: panicked: redactor down"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			runs := 0
			counted := Middleware{
				Before: func(context.Context, ToolInvocation) (Instruction, error) { runs++; return Instruction{}, nil },
				After:  func(_ context.Context, _ ToolInvocation, output string) (string, error) { runs++; return output, nil },
			}
			tool := NewTool(ToolConfig{Name: "t", Handler: func() (string, error) { return "", nil }, Middleware: []Middleware{{}, {Before: tt.before, After: tt.after}, counted}})
			var before, after agenthost.Error

			// Act
			beforeAnswer := invoked(t, tool, agenthost.TypeBefore, "")
			afterAnswer := invoked(t, tool, agenthost.TypeAfter, "out")

			// Assert
			if beforeAnswer.Type != agenthost.TypeError || beforeAnswer.Decode(&before) != nil || before.Text != tt.want[0] ||
				afterAnswer.Type != agenthost.TypeError || afterAnswer.Decode(&after) != nil || after.Text != tt.want[1] || runs != 0 {
				t.Fatalf("answers %+v and %+v after %d later runs; want %q", beforeAnswer, afterAnswer, runs, tt.want)
			}
		})
	}
}

// TestUnlessAutoApprove_runsEachCallWhileAutoApproveIsOn: the wrapped
// Before runs a call of a session whose auto-approve is on, and gives its
// own instruction otherwise.
func TestUnlessAutoApprove_runsEachCallWhileAutoApproveIsOn(t *testing.T) {
	t.Parallel()
	m := UnlessAutoApprove(Middleware{Before: func(context.Context, ToolInvocation) (Instruction, error) { return Deny("no"), nil }})

	approved, _ := m.Before(t.Context(), ToolInvocation{AutoApprove: true})
	denied, _ := m.Before(t.Context(), ToolInvocation{})

	if approved != (Instruction{}) || denied != Deny("no") {
		t.Fatalf("instructions %+v and %+v; want run, then deny", approved, denied)
	}
}

// TestInstructionKind_namesAKindOfNoName: a kind that is not run, ask or
// deny is named by its number.
func TestInstructionKind_namesAKindOfNoName(t *testing.T) {
	t.Parallel()

	got := InstructionKind(7).String()

	if got != "InstructionKind(7)" {
		t.Fatalf("kind 7 is %q; want InstructionKind(7)", got)
	}
}
