package testkit

import (
	"context"
	"fmt"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
)

// Chunk is one item of a scripted provider's answer, which the provider
// sends as Responses API events: a message or reasoning item (Text,
// Reasoning), the tool calls of a function call (Calls), or a failure
// (Fail).
type Chunk struct {
	kind  chunkKind
	parts []string
	calls []message.ToolCall
	err   error
}

type chunkKind int

const (
	chunkText chunkKind = iota
	chunkReasoning
	chunkCalls
	chunkFail
)

// Reply is what a scripted model answers to a conversation.
type Reply func(msgs []*message.Message) Chunk

// ScriptedModel is HTTPModel answering each request with reply.
func ScriptedModel(tb testing.TB, reply Reply) tacklr.Model {
	tb.Helper()
	return HTTPModel(tb, func(_ context.Context, msgs []*message.Message, _ []string, ch chan<- Chunk) {
		ch <- reply(msgs)
	})
}

// Text is a message streamed as one delta per part, then complete with
// their text.
func Text(parts ...string) Chunk {
	return Chunk{kind: chunkText, parts: parts}
}

// Reasoning is a reasoning item streamed as one delta per part, then
// complete with their text.
func Reasoning(parts ...string) Chunk {
	return Chunk{kind: chunkReasoning, parts: parts}
}

// Failure is a provider's HTTP error answer: its status and its body.
type Failure struct {
	Status int
	Body   string
}

func (f Failure) Error() string { return f.Body }

// Fail is a reply that the provider answers with HTTP status and body,
// which the client classifies as it would a real provider's.
func Fail(status int, body string) Chunk {
	return Chunk{kind: chunkFail, err: Failure{Status: status, Body: body}}
}

// Call is a call of tool name with args, by id.
func Call(id, name, args string) message.ToolCall {
	return message.ToolCall{ID: id, Name: name, Arguments: args}
}

// Calls is a reply that makes calls.
func Calls(calls ...message.ToolCall) Chunk {
	return Chunk{kind: chunkCalls, calls: calls}
}

// CallThenAnswer calls tool with args, and answers "done: " and the tool's
// result once the call has one.
func CallThenAnswer(tool, args string) Reply {
	return func(msgs []*message.Message) Chunk {
		if last := LastMessage(msgs); last != nil && last.Role == message.RoleTool {
			return Text("done: " + last.Content)
		}
		return Calls(Call(fmt.Sprintf("call-%d", len(msgs)), tool, args))
	}
}

// LastMessage is the last message of msgs, or nil.
func LastMessage(msgs []*message.Message) *message.Message {
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i] != nil {
			return msgs[i]
		}
	}
	return nil
}

// ToolResults are the results of the tool messages in msgs, in order.
func ToolResults(msgs []*message.Message) []string {
	var out []string
	for _, m := range msgs {
		if m != nil && m.Role == message.RoleTool {
			out = append(out, m.Content)
		}
	}
	return out
}
