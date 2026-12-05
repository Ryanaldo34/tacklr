package tacklr

import (
	"fmt"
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

// Waits reports whether a call waits on a job.
func (r *Round) Waits() bool {
	return slices.ContainsFunc(r.Calls, func(c Call) bool { return c.Out.Waits() })
}

// Next is the input of each call of r that runs next, in call order: the
// parked call that resume answers, with its answers so far; each call that
// has not run, unless a call waits on its park unanswered; and each call
// whose job ended. A nil r has no calls. An answer in resume to no parked
// call fails with ErrInterruptNotFound.
func (r *Round) Next(resume map[string][]byte) ([]CallIn, error) {
	parked, id := -1, ""
	if r != nil {
		if parked = r.Parked(); parked >= 0 {
			id = r.Calls[parked].Out.Park.InterruptID
		}
	}
	for key := range resume {
		if parked < 0 || key != id {
			return nil, fmt.Errorf("no tool call id found for interrupt %s: %w", key, ErrInterruptNotFound)
		}
	}
	if r == nil {
		return nil, nil
	}
	answer, answered := resume[id]
	var out []CallIn
	for i, c := range r.Calls {
		in := c.In
		switch {
		case c.Out.Done(), c.Out.Waits() && in.JobEnd == nil:
			continue
		case i == parked && answered:
			in.Answers = append(slices.Clip(in.Answers), answer)
		case c.Out.Park != nil, parked >= 0 && !answered && !c.Out.Waits():
			continue
		}
		out = append(out, in)
	}
	return out, nil
}

// Record puts the outcome out of a run on in back on its call. A call
// done with its job's end keeps the writes of the run that waited on it.
func (r *Round) Record(in CallIn, out CallOut) {
	i := slices.IndexFunc(r.Calls, func(c Call) bool { return c.In.Tool.ID == in.Tool.ID })
	if in.JobEnd != nil {
		out.Writes = r.Calls[i].Out.Writes
	}
	r.Calls[i] = Call{In: in, Out: out}
}

// Deliver gives end to the call of r that waits on its job, which runs
// next with it (Next). It reports false when no call waits on it.
func (r *Round) Deliver(end JobEnd) bool {
	if r == nil {
		return false
	}
	i := slices.IndexFunc(r.Calls, func(c Call) bool { return c.Out.Waits() && c.Out.Await == end.ID })
	if i < 0 {
		return false
	}
	r.Calls[i].In.JobEnd = &end
	return true
}

// CommitIn is what one Commit writes, in this order: host state, a round
// (its calls' state writes in call order), then user messages, each a round
// of its own.
type CommitIn struct {
	State map[string]any     `json:"state,omitempty"`
	Round *Round             `json:"round,omitempty"`
	Users []*message.Message `json:"users,omitempty"`
}
