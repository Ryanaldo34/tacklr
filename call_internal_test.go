package tacklr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// TestAsk_asksOnceAndParksThenRunsAgainWithTheAnswer: a call's first run
// asks the engine its question and ends parked, with neither output nor
// error; a run with the user's answer gets it without asking.
func TestAsk_asksOnceAndParksThenRunsAgainWithTheAnswer(t *testing.T) {
	t.Parallel()
	// Arrange
	pick := NewTool(ToolConfig{Name: "pick", Handler: func(_ context.Context, cc *CallContext) (string, error) {
		ans, err := cc.Ask(session.QuestionAsk{Text: "Which?", Choices: []string{"Ops", "Sales"}})
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("picked %d", *ans.Choice), nil
	}})
	var asked []agenthost.Envelope
	answer := func(e agenthost.Envelope) (any, *agenthost.Error) {
		asked = append(asked, e)
		return struct{}{}, nil
	}
	w, r := engineSide(t, func(s *hostStream) { serveCall(t.Context(), map[string]*Tool{"pick": pick}, nil, s) })
	_ = agenthost.Write(w, agenthost.New(agenthost.TypeOpen, nil, agenthost.Open{Call: agenthost.Call{ID: "c1", Tool: "pick", Arguments: "{}"}, Answer: &agenthost.Answer{Choice: new(1)}}))

	// Act
	parked := endOf(t, pick, "{}", nil, answer)
	answered, err := agenthost.Read(r)

	// Assert
	var q agenthost.Question
	if len(asked) != 1 || asked[0].Type != agenthost.TypeAsk || asked[0].Decode(&q) != nil || q.Text != "Which?" || parked != (agenthost.End{}) {
		t.Fatalf("the first run sent %+v and ended %+v; want one ask, then parked", asked, parked)
	}
	var end agenthost.End
	if err != nil || answered.Type != agenthost.TypeEnd || answered.Decode(&end) != nil || end.Output != "picked 1" {
		t.Fatalf("the run with the answer ended %+v %v; want the answer, without asking", answered, err)
	}
}

// TestCallContext_readsWhatTheEngineAnswersItsHooks: a call's plan, its
// state, the children it starts and lists, and their cancel are each the
// engine's answer to its hook request; its plan and state writes are its
// requests; an error the engine answers is the hook's error, and a value
// JSON cannot hold fails its state write.
func TestCallContext_readsWhatTheEngineAnswersItsHooks(t *testing.T) {
	t.Parallel()
	// Arrange
	probe := NewTool(ToolConfig{Name: "probe", Handler: func(_ context.Context, cc *CallContext) (string, error) {
		plan := cc.Plan()
		value, found := cc.StateGet("tier")
		job, spawnErr := cc.Spawn(Spawn{Specialist: "researcher", Task: "dig", Block: true})
		children := cc.Children()
		cancelErr := cc.CancelChild("ghost")
		setErr := errors.Join(cc.SetPlan(Plan{Todos: []Todo{{Title: "a", Status: TodoStatusPending}}, Document: "ship"}, PlanEffectHandoff), cc.StateSet("tier", "max"))
		cc.StateDelete("trial")
		unencodable := cc.StateSet("feed", make(chan int))
		return fmt.Sprintf("%s %v %v %v %v %v %v %v", plan.Document, value, found, job, children, errors.Join(spawnErr, cancelErr), setErr, unencodable != nil), nil
	}})
	sent := map[string]json.RawMessage{}
	engine := func(e agenthost.Envelope) (any, *agenthost.Error) {
		sent[e.Type] = e.Body
		switch e.Type {
		case agenthost.TypePlanGet:
			return agenthost.Plan{Document: "ship"}, nil
		case agenthost.TypeStateGet:
			return agenthost.Value{Found: true, Value: json.RawMessage(`"pro"`)}, nil
		case agenthost.TypeChildrenSpawn:
			return agenthost.Child{ID: "s/j/researcher/1", Name: "researcher"}, nil
		case agenthost.TypeChildrenList:
			return agenthost.Children{Running: []agenthost.Child{{ID: "s/j/researcher/1", Name: "researcher"}}}, nil
		case agenthost.TypePlanSet, agenthost.TypeStateSet, agenthost.TypeStateDelete:
			return struct{}{}, nil
		}
		return nil, &agenthost.Error{Kind: "not_found", Text: "no child ghost"}
	}

	// Act
	end := endOf(t, probe, "{}", nil, engine)

	// Assert
	want := "ship pro true {s/j/researcher/1 researcher} [{s/j/researcher/1 researcher}] no child ghost <nil> true"
	wantSent := map[string]string{
		agenthost.TypeChildrenSpawn:  `{"specialist":"researcher","task":"dig","block":true}`,
		agenthost.TypeChildrenCancel: `{"id":"ghost"}`,
		agenthost.TypePlanSet:        `{"todos":[{"title":"a","status":"pending"}],"document":"ship","effect":"handoff"}`,
		agenthost.TypeStateSet:       `{"key":"tier","value":"max"}`,
		agenthost.TypeStateDelete:    `{"key":"trial"}`,
	}
	for typ, body := range wantSent {
		if string(sent[typ]) != body {
			t.Fatalf("the call sent %s %s; want %s", typ, sent[typ], body)
		}
	}
	if end.Output != want {
		t.Fatalf("the call ended %+v; want %q", end, want)
	}
}

// TestCallContext_isItsSessionsRootsAndMounts: a call's run reads the
// session it belongs to, the root of its tree, and the turn's mounts.
func TestCallContext_isItsSessionsRootsAndMounts(t *testing.T) {
	t.Parallel()
	// Arrange
	where := NewTool(ToolConfig{Name: "where", Handler: func(_ context.Context, cc *CallContext) (string, error) {
		return fmt.Sprintf("%s %s %v", cc.SessionID(), cc.RootID(), cc.Bindings()), nil
	}})
	w, r := engineSide(t, func(s *hostStream) { serveCall(t.Context(), map[string]*Tool{"where": where}, nil, s) })
	mounts := []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{"folder": "f1"}, Writable: true}}

	// Act
	_ = agenthost.Write(w, agenthost.New(agenthost.TypeOpen, nil, agenthost.Open{Session: agenthost.Session{ID: "child", Root: "root", Mounts: mounts}, Call: agenthost.Call{ID: "c1", Tool: "where", Arguments: "{}"}}))
	got, err := agenthost.Read(r)

	// Assert
	var end agenthost.End
	if err != nil || got.Decode(&end) != nil || end.Output != fmt.Sprintf("child root %v", mounts) {
		t.Fatalf("the call ended %+v %v; want its session, root and mounts", got, err)
	}
}
