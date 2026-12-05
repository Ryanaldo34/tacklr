package tacklr

import (
	"slices"

	"github.com/ryanaldo34/tacklr/message"
)

// Round is one model reply and its calls, in call order: its messages
// (text, reasoning, and the message that carries its calls), and its
// result when it has no calls. A round commits when each call has its
// result; a call without one then is cancelled.
type Round struct {
	Messages []*message.Message `json:"messages"`
	Calls    []Call             `json:"calls,omitempty"`
	Result   string             `json:"result,omitempty"`
	// InputTokens is the provider's count of the request, on the window
	// the round commits to; zero when it reported none. Commit gives it to
	// the window, which sizes the next requests from it.
	InputTokens int `json:"inputTokens,omitempty"`
	// Fingerprint is a hash of the system prompt and the tool definitions
	// the request sent, so a log tells which requests had the same prefix.
	Fingerprint string `json:"fingerprint,omitempty"`
}

// Parked is the index of the first call, in call order, that waits on its
// park, or -1. When several calls of a reply park, each keeps its park and
// the user answers them one at a time, in call order.
func (r *Round) Parked() int {
	return slices.IndexFunc(r.Calls, func(c Call) bool { return c.Out.Parked() })
}

// Complete reports whether each call has its result.
func (r *Round) Complete() bool {
	return !slices.ContainsFunc(r.Calls, func(c Call) bool { return !c.Out.Done() })
}

// CommitIn is what one Commit writes, in this order: host state, a round
// (its calls' state writes in call order), then user messages, each a round
// of its own.
type CommitIn struct {
	State map[string]any     `json:"state,omitempty"`
	Round *Round             `json:"round,omitempty"`
	Users []*message.Message `json:"users,omitempty"`
}
