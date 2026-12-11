package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/harness"
	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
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

func said(text string) wake {
	return wake{Kind: wakePrompt, Prompt: session.Prompt{Text: text}}
}

// asking is a session whose turn asks the model for its reply.
func asking() *probe {
	return drive(newState("s", identity{}, nil), said("go")).to(reqInfer)
}

// reply is the model's reply with calls ids.
func reply(ids ...string) input {
	r := &harness.Round{}
	for _, id := range ids {
		r.Calls = append(r.Calls, harness.Call{In: harness.CallIn{Tool: message.ToolCall{ID: id, Name: id}}})
	}
	return input{Round: r}
}

// parked is call id asking its user a question.
func parked(id string) input {
	return input{Calls: []harness.Call{{In: harness.CallIn{Tool: message.ToolCall{ID: id, Name: id}}, Out: harness.CallOut{Ask: &session.Ask{CallID: id, Question: &session.QuestionAsk{Text: "?"}}}}}}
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
	auth := wake{Kind: wakeResume, Resume: session.Resume{Auth: session.AuthContext{Drop: []string{"local"}, Bindings: []mount.Binding{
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

// TestAdvance_anInterruptDoesWhatTheTurnsPhaseSays: a steer (a prompt
// that interrupts), a plain interrupt and a cancel, taken by a turn that
// runs (its step interrupted), one parked on an ask, one waiting for
// credentials, one the user interrupted, and a session between turns.
// A steer runs the turn on with its prompt, a plain interrupt parks only
// a running turn, and a cancel ends any turn.
func TestAdvance_anInterruptDoesWhatTheTurnsPhaseSays(t *testing.T) {
	t.Parallel()
	steer := wake{Kind: wakePrompt, Prompt: session.Prompt{Text: "now", Interrupt: true}}
	park := wake{Kind: wakeInterrupt}
	cancel := wake{Kind: wakeInterrupt, Interrupt: session.Interrupt{Cancel: true}}
	phases := map[string](func(wake) *probe){
		"running": func(w wake) *probe {
			return asking().post(w).feed(input{Err: harness.ErrInterrupted}, input{})
		},
		"parked": func(w wake) *probe {
			return asking().feed(reply("c1"), parked("c1")).post(w).feed(input{})
		},
		"waiting for credentials": func(w wake) *probe {
			return asking().feed(reply("c1"), input{Err: &credential.Expired{Credentials: []string{"crm"}}}).post(w).feed(input{})
		},
		"interrupted": func(w wake) *probe {
			return asking().post(park).feed(input{Err: harness.ErrInterrupted}, input{}).post(w).feed(input{})
		},
		"idle": func(w wake) *probe {
			return drive(newState("s", identity{}, nil), w).feed(input{})
		},
	}
	type want struct {
		phase     phase
		next      requestKind
		cancelled bool
	}
	cases := map[string]struct {
		w     wake
		wants map[string]want
	}{
		"steer": {steer, map[string]want{
			"running":                 {phaseRunning, reqCommit, false},
			"parked":                  {phaseRunning, reqCommit, false},
			"waiting for credentials": {phaseRunning, reqCommit, false},
			"interrupted":             {phaseRunning, reqCommit, false},
			"idle":                    {phaseRunning, reqCommit, false},
		}},
		"park": {park, map[string]want{
			"running":                 {phaseInterrupted, reqTake, false},
			"parked":                  {phaseParked, reqTake, false},
			"waiting for credentials": {phaseExpired, reqTake, false},
			"interrupted":             {phaseInterrupted, reqTake, false},
			"idle":                    {phaseIdle, reqTake, false},
		}},
		"cancel": {cancel, map[string]want{
			"running":                 {phaseIdle, reqTake, true},
			"parked":                  {phaseIdle, reqTake, true},
			"waiting for credentials": {phaseIdle, reqTake, true},
			"interrupted":             {phaseIdle, reqTake, true},
			"idle":                    {phaseIdle, reqTake, false},
		}},
	}
	for name, c := range cases {
		for phaseName, w := range c.wants {
			// Act
			p := phases[phaseName](c.w)

			// Assert
			cancelled := p.st.Err != nil && p.st.Err.Kind == session.FailCancelled
			if got := (want{p.st.Phase, p.st.Next.Kind, cancelled}); got != w {
				t.Errorf("%s while %s: %+v; want %+v", name, phaseName, got, w)
			}
		}
	}
}

// TestAdvance_aSteerCommitsItsPromptAfterTheCallsItInterrupted: a steer
// of a parked turn commits the round, whose asking call has no result,
// and then the prompt.
func TestAdvance_aSteerCommitsItsPromptAfterTheCallsItInterrupted(t *testing.T) {
	t.Parallel()
	// Act
	p := asking().feed(reply("c1"), parked("c1")).post(wake{Kind: wakePrompt, Prompt: session.Prompt{Text: "now", Interrupt: true}}).feed(input{})

	// Assert
	commit := p.st.Next.Commit
	if commit.Round == nil || commit.Round.Complete() || len(commit.Users) != 1 || commit.Users[0].Content != "now" {
		t.Fatalf("commit %+v; want the round with its asking call, then the prompt", commit)
	}
}

// TestAdvance_stopJobsStopsTheSessionsJobsAndSpecialists: an interrupt
// that stops jobs stops each job and specialist the session runs.
func TestAdvance_stopJobsStopsTheSessionsJobsAndSpecialists(t *testing.T) {
	t.Parallel()
	// Arrange
	idle := newState("s", identity{}, nil)
	idle.Jobs = []jobRef{{ID: "j1", Kind: jobQueued}, {ID: "sp1", Kind: jobSpecialist}}

	// Act
	p := drive(idle, wake{Kind: wakeInterrupt, Interrupt: session.Interrupt{StopJobs: true}}).feed(input{})

	// Assert
	if !reflect.DeepEqual(p.cancels, []session.ID{"j1", "sp1"}) || len(p.st.Jobs) != 0 {
		t.Fatalf("stopped %v, running %v; want j1 and sp1 stopped", p.cancels, p.st.Jobs)
	}
}

// TestAdvance_aCloseEndsTheRunningTurnAndTheSessionAtOnce: a close the
// running turn takes ends it, closes the session and its children, and,
// once the session's messages are forgotten, tells it closed and ends the
// session.
func TestAdvance_aCloseEndsTheRunningTurnAndTheSessionAtOnce(t *testing.T) {
	t.Parallel()
	// Act
	p := asking().post(wake{Kind: wakeClose}).feed(input{Err: harness.ErrInterrupted}, input{}, input{})

	// Assert
	types := make([]session.EventType, len(p.events))
	for i, ev := range p.events {
		types[i] = ev.Type
	}
	if want := []session.EventType{session.EventClosed, session.EventEnded}; !reflect.DeepEqual(types, want) || p.closes != 1 || p.st.outcome() != telemetry.OutcomeCancelled {
		t.Fatalf("events %v, %d child closes, outcome %s; want %v, its children closed and the turn cancelled", types, p.closes, p.st.outcome(), want)
	}
}

// TestAdvance_aStepWhoseHarnessLapsedRunsAgainOnceRenewed: a commit or a
// model step whose harness's credentials lapsed waits for them, and runs
// again once they are renewed, or once a prompt, which steers the turn
// even when it interrupts, renews them.
func TestAdvance_aStepWhoseHarnessLapsedRunsAgainOnceRenewed(t *testing.T) {
	t.Parallel()
	lapsed := input{Err: &credential.Expired{Credentials: []string{"mcp:kb"}}}
	renewed := wake{Kind: wakeRenewed, Renewed: []string{"mcp:kb"}}
	steer := wake{Kind: wakePrompt, Prompt: session.Prompt{Text: "now", Interrupt: true}}
	cases := map[string]struct {
		at    func() *probe
		renew wake
		inbox int
	}{
		"a commit":              {func() *probe { return drive(newState("s", identity{}, nil), said("go")).feed(input{}) }, renewed, 0},
		"a model step":          {asking, renewed, 0},
		"a commit, then steers": {func() *probe { return drive(newState("s", identity{}, nil), said("go")).feed(input{}) }, steer, 1},
	}
	for name, c := range cases {
		// Arrange
		p := c.at()
		want := p.st.Next

		// Act
		p.feed(lapsed).post(c.renew).feed(input{})

		// Assert
		if !reflect.DeepEqual(p.st.Next, want) || p.st.Phase != phaseRunning || len(p.st.Inbox) != c.inbox {
			t.Errorf("%s: next %+v, phase %q, inbox %d; want %+v run again, running, with %d queued", name, p.st.Next, p.st.Phase, len(p.st.Inbox), want, c.inbox)
		}
	}
}

// TestAdmit_aSessionTakesEachCommandOnce: a prompt whose Number the
// session took, an interrupt of an earlier prompt's turn and any wake
// after a close are commands delivered again, which it does not take; a
// prompt past the next is a *PromptError naming how many it took; a wake
// to an ended session is not found, but a close; a resume must answer
// the ask its turn waits on.
func TestAdmit_aSessionTakesEachCommandOnce(t *testing.T) {
	t.Parallel()
	open := newState("s", identity{}, nil)
	closing := drive(newState("s", identity{}, nil), wake{Kind: wakeClose}).st
	ended := newState("s", identity{}, nil)
	ended.Ended = true
	parkedOn := asking().feed(reply("c1"), parked("c1")).st
	numbered := func(n int) wake { return wake{Kind: wakePrompt, Prompt: session.Prompt{Number: n, Text: "hi"}} }
	cases := map[string]struct {
		st   *sessionState
		w    wake
		take bool
		err  string
	}{
		"the next prompt":                  {open, numbered(3), true, ""},
		"a prompt with no number":          {open, said("hi"), true, ""},
		"a prompt it took":                 {open, numbered(2), false, ""},
		"a prompt past the next":           {open, numbered(5), false, "engine: prompt 5 of session s is not its next: it took 2"},
		"an interrupt of an earlier turn":  {open, wake{Kind: wakeInterrupt, Interrupt: session.Interrupt{Prompt: 1}}, false, ""},
		"an interrupt of the latest turn":  {open, wake{Kind: wakeInterrupt, Interrupt: session.Interrupt{Prompt: 2}}, true, ""},
		"a wake after a close":             {closing, numbered(3), false, ""},
		"a wake to an ended session":       {ended, said("hi"), false, "session s ended"},
		"a close of an ended session":      {ended, wake{Kind: wakeClose}, true, ""},
		"a resume that answers its ask":    {parkedOn, wake{Kind: wakeResume, Resume: session.Resume{CallID: "c1", Answer: session.Answer{Text: "yes"}}}, true, ""},
		"a resume of a call that asks not": {parkedOn, wake{Kind: wakeResume, Resume: session.Resume{CallID: "c9", Answer: session.Answer{Text: "yes"}}}, false, "c9"},
	}
	for name, c := range cases {
		// Act
		take, err := c.st.admit(2, c.w)

		// Assert
		if take != c.take || (c.err == "") != (err == nil) || err != nil && !strings.Contains(err.Error(), c.err) {
			t.Errorf("%s: take %v, %v; want %v, %q", name, take, err, c.take, c.err)
		}
	}
	if _, err := open.admit(2, numbered(5)); !errors.As(err, new(*PromptError)) {
		t.Errorf("a prompt past the next %v; want a *PromptError", err)
	}
}

// TestAdvance_aTurnAsksItsScopeAtItsFirstStepOnly: a turn's first step
// asks its knowledge scope, which its later steps keep, and the next
// turn asks again.
func TestAdvance_aTurnAsksItsScopeAtItsFirstStepOnly(t *testing.T) {
	t.Parallel()
	// Arrange
	p := drive(newState("s", identity{}, nil), said("go")).feed(input{})
	first := p.st.AskScope

	// Act
	p.feed(input{Scoped: true})
	later := p.st.AskScope
	p.to(reqInfer).feed(input{Round: &harness.Round{Messages: []*message.Message{{Role: message.RoleAssistant, Content: "done"}}}}).settle().post(said("again")).feed(input{})

	// Assert
	if !first || later || !p.st.AskScope {
		t.Fatalf("the first step asks %v, a later one %v, the next turn's first %v; want the first steps of each turn to ask", first, later, p.st.AskScope)
	}
}

// TestAdvance_aPromptRenewsTheCredentialsAJobWaitsFor: a prompt renews
// the credentials a job waits for, as the host's renewal does: the job
// waits no more, and the session tells its subscribers they are renewed.
func TestAdvance_aPromptRenewsTheCredentialsAJobWaitsFor(t *testing.T) {
	t.Parallel()
	// Arrange
	idle := newState("s", identity{}, nil)
	idle.Jobs = []jobRef{{ID: "j1", Kind: jobQueued, Expired: &credential.Expired{Credentials: []string{"crm"}}}}

	// Act
	p := drive(idle, said("go")).feed(input{})

	// Assert
	renewed := slices.ContainsFunc(p.events, func(ev session.Event) bool { return ev.Type == session.EventRenewed })
	if p.st.Jobs[0].Expired != nil || !renewed {
		t.Fatalf("the job waits for %+v, renewed told %v; want it waiting no more, and told", p.st.Jobs[0].Expired, renewed)
	}
}

// TestFailure_isTheKindOfItsError: a step's error fails its turn by kind:
// cancelled, not found for what the agent host does not have, or the
// class of the model's stop.
func TestFailure_isTheKindOfItsError(t *testing.T) {
	t.Parallel()
	cases := map[error]session.FailKind{
		context.Canceled: session.FailCancelled,
		fmt.Errorf("agent support: %w", tacklr.ErrNotFound): session.FailNotFound,
		errors.New("the model stopped"):                     session.FailKind(model.StopClass(errors.New("the model stopped"))),
	}
	for err, want := range cases {
		// Act
		got := failure(err)

		// Assert
		if got.Kind != want {
			t.Errorf("%v failed %s; want %s", err, got.Kind, want)
		}
	}
}
