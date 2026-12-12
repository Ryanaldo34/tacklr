package engine

import (
	"fmt"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// round is one model reply and its calls, in call order: its messages
// (text, reasoning, and the message that carries its calls), and its
// result when it has no calls. A round commits when each call has its
// result; a call without one then ends interrupted (errInterrupted).
type round struct {
	Messages []*message.Message `json:"messages"`
	Calls    []roundCall        `json:"calls,omitempty"`
	Result   string             `json:"result,omitempty"`
	// InputTokens is the provider's count of the request, on the window
	// the round commits to; zero when it reported none. Commit gives it to
	// the window, which sizes the next requests from it.
	InputTokens int `json:"inputTokens,omitempty"`
	// Fingerprint is a hash of the system prompt and the tool definitions
	// the request sent, so a log tells which requests had the same prefix.
	Fingerprint string `json:"fingerprint,omitempty"`
}

// complete reports whether each call has its result.
func (r *round) complete() bool {
	return !slices.ContainsFunc(r.Calls, func(c roundCall) bool { return !c.Out.done() })
}

// waits reports whether a call waits on a specialist.
func (r *round) waits() bool {
	return slices.ContainsFunc(r.Calls, func(c roundCall) bool { return c.Out.waits() })
}

// next is the input of each call of r that runs next, in call order: each
// call without its result that waits neither on a specialist that has not
// ended nor on its user. A nil r has no calls.
func (r *round) next() []callIn {
	if r == nil {
		return nil
	}
	var out []callIn
	for _, c := range r.Calls {
		if c.Out.done() || c.Out.waits() && c.In.JobEnd == nil || c.asking() {
			continue
		}
		out = append(out, c.In)
	}
	return out
}

// asks are the asks of r's calls that wait on their user, in call order.
func (r *round) asks() []session.Ask {
	if r == nil {
		return nil
	}
	var out []session.Ask
	for _, c := range r.Calls {
		if c.asking() {
			out = append(out, *c.Out.Ask)
		}
	}
	return out
}

// asked is the index of the call of r whose ask ans answers: a call that
// waits on its user to answer id. It fails with ErrInvalid for an id no
// call of r waits on, an option for a question, a question's answer with
// neither a choice nor text, a choice that is none of the question's, and
// a permission's answer that is not a PermissionOption.
func (r *round) asked(id string, ans session.Answer) (int, error) {
	i := -1
	if r != nil {
		i = slices.IndexFunc(r.Calls, func(c roundCall) bool { return c.asking() && c.Out.Ask.CallID == id })
	}
	if i < 0 {
		return -1, fmt.Errorf("%w: no tool call %q waits for an answer", fault.ErrInvalid, id)
	}
	if q := r.Calls[i].Out.Ask.Question; q != nil {
		switch c := ans.Choice; {
		case ans.Option != "":
			return -1, fmt.Errorf("%w: tool call %q asks a question, not permission", fault.ErrInvalid, id)
		case c == nil && strings.TrimSpace(ans.Text) == "":
			return -1, fmt.Errorf("%w: tool call %q needs a choice or text", fault.ErrInvalid, id)
		case c != nil && (*c < 0 || *c >= len(q.Choices)):
			return -1, fmt.Errorf("%w: choice %d of tool call %q is not in [0, %d)", fault.ErrInvalid, *c, id, len(q.Choices))
		}
		return i, nil
	}
	switch ans.Option {
	case session.AllowOnce, session.AllowAlways, session.RejectOnce, session.RejectAlways:
	default:
		return -1, fmt.Errorf("%w: tool call %q asks permission: option %q is none of allow_once, allow_always, reject_once, reject_always", fault.ErrInvalid, id, ans.Option)
	}
	return i, nil
}

// answered reports whether the user answered the ask of call id of r:
// a resume of it again is that answer delivered again.
func (r *round) answered(id string) bool {
	return r != nil && id != "" && slices.ContainsFunc(r.Calls, func(c roundCall) bool {
		return c.Out.Ask != nil && c.Out.Ask.CallID == id && c.In.Answer != nil
	})
}

// answer gives ans to the call of r whose ask it answers (Asked), which
// runs next with it. It fails as Asked does.
func (r *round) answer(id string, ans session.Answer) error {
	i, err := r.asked(id, ans)
	if err == nil {
		r.Calls[i].In.Answer = &ans
	}
	return err
}

// record puts the outcome out of a run on in back on its call. A call
// done with its specialist's end keeps the writes of the run that waited on it,
// and a call its user answered the instruction of the run that asked.
func (r *round) record(in callIn, out callOut) {
	i := slices.IndexFunc(r.Calls, func(c roundCall) bool { return c.In.Tool.ID == in.Tool.ID })
	if in.JobEnd != nil {
		out.Writes = r.Calls[i].Out.Writes
	}
	if in.Answer != nil {
		out.Instruction = r.Calls[i].Out.Instruction
	}
	r.Calls[i] = roundCall{In: in, Out: out}
}

// deliver gives end to the call of r that waits on its specialist, which
// runs next with it (Next). It reports false when no call waits on it.
func (r *round) deliver(end jobEnd) bool {
	if r == nil {
		return false
	}
	i := slices.IndexFunc(r.Calls, func(c roundCall) bool { return c.Out.waits() && c.Out.Await == end.ID })
	if i < 0 {
		return false
	}
	r.Calls[i].In.JobEnd = &end
	return true
}

// commitIn is what one Commit writes, in this order: host state, a round
// (its calls' state writes in call order), then user messages, each a round
// of its own.
type commitIn struct {
	State map[string]any     `json:"state,omitempty"`
	Round *round             `json:"round,omitempty"`
	Users []*message.Message `json:"users,omitempty"`
}
