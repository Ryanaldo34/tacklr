package engine

import (
	"reflect"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// probe is a session's state, the step it asks for, and what the runner
// would do for it.
type probe struct {
	st      *sessionState
	events  []session.Event
	cancels []session.ID
	closes  int
}

// drive posts mail to st, which waits on the step it asks for.
func drive(st *sessionState, mail ...wake) *probe {
	return (&probe{st: st}).post(mail...)
}

// post logs ws in the session's mailbox.
func (p *probe) post(ws ...wake) *probe {
	for _, w := range ws {
		p.st.Mail = append(p.st.Mail, queued{Seq: p.st.TakenThrough + session.Seq(len(p.st.Mail)) + 1, Wake: w})
	}
	return p
}

// feed advances the session with each input in turn, and records what it
// does.
func (p *probe) feed(ins ...input) *probe {
	for _, in := range ins {
		for _, out := range p.st.advance(in) {
			switch {
			case out.Emit != nil:
				p.events = append(p.events, *out.Emit)
			case out.Cancel != nil:
				p.cancels = append(p.cancels, out.Cancel.ID)
			case out.Children != nil && out.Children.Kind == wakeClose:
				p.closes++
			}
		}
	}
	return p
}

// to feeds empty results (a commit that succeeded, the mailbox) until the
// session asks for a step of kind, for at most 20 steps.
func (p *probe) to(kind requestKind) *probe {
	for i := 0; i < 20 && p.st.Next.Kind != kind; i++ {
		p.feed(input{})
	}
	return p
}

// settle runs the session until it waits on an empty mailbox, for at
// most 20 steps.
func (p *probe) settle() *probe {
	for i := 0; i < 20 && (p.st.Next.Kind != reqTake || !p.st.Next.Block || len(p.st.Mail) > 0); i++ {
		p.feed(input{})
	}
	return p
}

// end is the last event the session emitted.
func (p *probe) end() session.Event {
	return p.events[len(p.events)-1]
}

func said(text string) wake {
	return wake{Kind: wakePrompt, Prompt: Prompt{Text: text}}
}

// asking is a session whose turn asks the model for its reply.
func asking() *probe {
	return drive(newState("s", identity{}, nil), said("go")).to(reqInfer)
}

// reply is the model's reply with calls ids.
func reply(ids ...string) input {
	r := &tacklr.Round{}
	for _, id := range ids {
		r.Calls = append(r.Calls, tacklr.Call{In: tacklr.CallIn{Tool: message.ToolCall{ID: id, Name: id}}})
	}
	return input{Round: r}
}

// parked is call id asking its user a question.
func parked(id string) input {
	return input{Calls: []tacklr.Call{{In: tacklr.CallIn{Tool: message.ToolCall{ID: id, Name: id}}, Out: tacklr.CallOut{Ask: &session.Ask{CallID: id, Question: &session.QuestionAsk{Text: "?"}}}}}}
}

// TestAdvance_aResumeWithoutAnAnswerBringsItsMountsAndState: a resume
// that answers no ask applies its mounts and state and runs no turn: it
// drops folders by provider, replaces one by its alias, adds a new one,
// and ignores a binding with no alias.
func TestAdvance_aResumeWithoutAnAnswerBringsItsMountsAndState(t *testing.T) {
	t.Parallel()
	// Arrange
	folder := func(provider, alias, id string) mount.Binding {
		return mount.Binding{Provider: provider, Params: map[string]string{mount.ParamName: alias, mount.ParamFolderID: id}}
	}
	st := newState("s", identity{Mounts: []mount.Binding{folder("gdrive", "docs", "fld-0"), folder("local", "scratch", "")}}, nil)
	auth := wake{Kind: wakeResume, Resume: Resume{Auth: AuthContext{Drop: []string{"local"}, Bindings: []mount.Binding{
		folder("gdrive", "docs", "fld-1"), {Provider: "gdrive"}, folder("msgraph", "drive", "fld-2"),
	}}, State: map[string]any{"k": "v"}}}

	// Act
	p := drive(st, auth).settle()

	// Assert
	want := []mount.Binding{folder("gdrive", "docs", "fld-1"), folder("msgraph", "drive", "fld-2")}
	if !reflect.DeepEqual(p.st.Mounts, want) || p.st.HostState["k"] != "v" || p.st.Phase != phaseIdle {
		t.Fatalf("mounts %+v, state %v, phase %q; want %+v, the state queued and no turn", p.st.Mounts, p.st.HostState, p.st.Phase, want)
	}
}

// TestAdvance_aCancelFailsAParkedOrWaitingTurnAndStopsAnIdleSessionsJobs:
// a cancel fails a parked turn and one that waits for credentials as
// cancelled; between turns it stops the jobs a failed turn left running.
func TestAdvance_aCancelFailsAParkedOrWaitingTurnAndStopsAnIdleSessionsJobs(t *testing.T) {
	t.Parallel()
	cancel := wake{Kind: wakeCancel}
	for name, p := range map[string]*probe{
		"a parked turn":                  asking().feed(reply("c1"), parked("c1")).post(cancel).feed(input{}),
		"a turn waiting for credentials": asking().feed(reply("c1"), input{Err: tacklr.ErrAuthExpired}).post(cancel).feed(input{}),
	} {
		if end := p.end(); end.Failure == nil || end.Failure.Kind != session.FailCancelled {
			t.Errorf("%s: end %+v; want the turn cancelled", name, end)
		}
	}
	idle := newState("s", identity{}, nil)
	idle.Jobs = []jobRef{{ID: "j1", Kind: jobQueued}}
	if p := drive(idle, cancel).feed(input{}); !reflect.DeepEqual(p.cancels, []session.ID{"j1"}) || p.end().Type != session.EventCancelled {
		t.Fatalf("an idle cancel stopped %v, then %+v; want j1 stopped and the cancel its event", p.cancels, p.end())
	}
}

// TestAdvance_aCloseEndsTheSessionOnceItsTurnDidAndClosesItsChildren: a
// close while the turn runs waits for it to end; then the session ends
// and closes its children.
func TestAdvance_aCloseEndsTheSessionOnceItsTurnDidAndClosesItsChildren(t *testing.T) {
	t.Parallel()
	// Act
	p := asking().post(wake{Kind: wakeClose}).feed(input{Round: &tacklr.Round{Result: "hi"}}).settle()

	// Assert
	types := make([]session.EventType, len(p.events))
	for i, ev := range p.events {
		types[i] = ev.Type
	}
	if want := []session.EventType{session.EventComplete, session.EventClosed, session.EventEnded}; !reflect.DeepEqual(types, want) || p.closes != 1 {
		t.Fatalf("events %v, %d child closes; want %v and its children closed", types, p.closes, want)
	}
}
