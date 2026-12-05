package anthropic

import (
	"cmp"
	"fmt"
	"net/http"
	"strings"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/provider"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// stream turns a Messages API event stream into response chunks: text
// and thinking stream as deltas, and each block completes when it stops.
type stream struct {
	chunks provider.Chunks

	id     string
	blocks map[int]*block
	usage  usage
	stop   string
	reason string // the refusal's explanation
}

// block is a content block as it streams.
type block struct {
	kind      string
	id, name  string
	text      strings.Builder
	signature string
	data      string // a redacted_thinking block's ciphertext
	input     strings.Builder
}

type usage struct {
	InputTokens              int `json:"input_tokens"`
	OutputTokens             int `json:"output_tokens"`
	CacheReadInputTokens     int `json:"cache_read_input_tokens"`
	CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
}

type event struct {
	Type    string `json:"type"`
	Index   int    `json:"index"`
	Message *struct {
		ID    string `json:"id"`
		Usage usage  `json:"usage"`
	} `json:"message"`
	ContentBlock *struct {
		Type string `json:"type"`
		ID   string `json:"id"`
		Name string `json:"name"`
		Text string `json:"text"`
		Data string `json:"data"`
	} `json:"content_block"`
	Delta *struct {
		Type        string `json:"type"`
		Text        string `json:"text"`
		Thinking    string `json:"thinking"`
		Signature   string `json:"signature"`
		PartialJSON string `json:"partial_json"`
		StopReason  string `json:"stop_reason"`
		StopDetails *struct {
			Explanation string `json:"explanation"`
		} `json:"stop_details"`
	} `json:"delta"`
	Usage *usage    `json:"usage"`
	Error *apiError `json:"error"`
}

// handle applies one event. It is true when the stream ended, and its
// error is the stream's failure.
func (s *stream) handle(ev event) (bool, error) {
	switch ev.Type {
	case "message_start":
		if ev.Message != nil {
			s.id, s.usage = ev.Message.ID, ev.Message.Usage
		}
	case "content_block_start":
		if cb := ev.ContentBlock; cb != nil {
			b := &block{kind: cb.Type, id: cb.ID, name: cb.Name, data: cb.Data}
			b.text.WriteString(cb.Text)
			s.blocks[ev.Index] = b
		}
	case "content_block_delta":
		s.delta(ev)
	case "content_block_stop":
		if b, ok := s.blocks[ev.Index]; ok {
			s.complete(ev.Index, b)
			delete(s.blocks, ev.Index)
		}
	case "message_delta":
		if ev.Delta != nil {
			s.stop = ev.Delta.StopReason
			if d := ev.Delta.StopDetails; d != nil {
				s.reason = d.Explanation
			}
		}
		if ev.Usage != nil {
			s.usage.OutputTokens = ev.Usage.OutputTokens
		}
	case "message_stop":
		return true, s.finish()
	case "error":
		e := cmp.Or(ev.Error, &apiError{})
		return true, classifyError(cmp.Or(streamStatus[e.Type], http.StatusOK), e)
	}
	return false, nil
}

func (s *stream) delta(ev event) {
	b, ok := s.blocks[ev.Index]
	if !ok || ev.Delta == nil {
		return
	}
	d := ev.Delta
	switch d.Type {
	case "text_delta":
		b.text.WriteString(d.Text)
		s.send(session.EventMessage, ev.Index, d.Text)
	case "thinking_delta":
		b.text.WriteString(d.Thinking)
		s.send(session.EventReasoning, ev.Index, d.Thinking)
	case "signature_delta":
		b.signature += d.Signature
	case "input_json_delta":
		b.input.WriteString(d.PartialJSON)
	}
}

// send streams a delta of block index.
func (s *stream) send(t session.EventType, index int, text string) {
	if text != "" {
		s.chunks.Send(tacklr.LLMResponseChunk{Type: t, MessageId: s.blockID(index), Content: text})
	}
}

func (s *stream) blockID(index int) string {
	return fmt.Sprintf("%s:%d", s.id, index)
}

// complete sends a stopped block. A thinking block keeps its JSON as the
// API sent it, which the next request replays unchanged.
func (s *stream) complete(index int, b *block) {
	chunk := tacklr.LLMResponseChunk{MessageId: s.blockID(index), IsComplete: true}
	switch b.kind {
	case "text":
		if b.text.Len() == 0 {
			return
		}
		chunk.Type, chunk.Content = session.EventMessage, b.text.String()
	case "thinking":
		chunk.Type, chunk.Content = session.EventReasoning, b.text.String()
		chunk.EncryptedContent = string(encode(struct {
			Type      string `json:"type"`
			Thinking  string `json:"thinking"`
			Signature string `json:"signature"`
		}{"thinking", b.text.String(), b.signature}))
	case "redacted_thinking":
		chunk.Type = session.EventReasoning
		chunk.EncryptedContent = string(encode(struct {
			Type string `json:"type"`
			Data string `json:"data"`
		}{"redacted_thinking", b.data}))
	case "tool_use":
		namespace, name := message.SplitQualified(b.name)
		chunk.Type = session.EventFunctionCall
		chunk.ToolCalls = []message.ToolCall{{
			ID:        b.id,
			Type:      "tool_use",
			Name:      name,
			Namespace: namespace,
			Arguments: string(toolInput(b.input.String())),
			Status:    string(message.StatusCompleted),
		}}
	default:
		return
	}
	s.chunks.Send(chunk)
}

// finish ends a stopped message: a refusal or a limit is the stream's
// error, anything else completes it with its usage.
func (s *stream) finish() error {
	switch s.stop {
	case "refusal":
		return fmt.Errorf("%w: %s", session.ErrModelRefused, cmp.Or(s.reason, "the model refused"))
	case "max_tokens":
		return fmt.Errorf("%w: the response reached max_tokens", session.ErrMaxTokens)
	case "model_context_window_exceeded":
		return fmt.Errorf("%w: the response reached the context window", session.ErrContextLength)
	default:
		u := s.usage
		s.chunks.Send(tacklr.LLMResponseChunk{
			Type:       session.EventComplete,
			IsComplete: true,
			// The input is what the request sent: the uncached tokens and
			// those read from and written to the cache.
			Usage: telemetry.TokenUsage{
				Input:      u.InputTokens + u.CacheReadInputTokens + u.CacheCreationInputTokens,
				Output:     u.OutputTokens,
				Cached:     u.CacheReadInputTokens,
				CacheWrite: u.CacheCreationInputTokens,
			},
		})
		return nil
	}
}
