package tacklr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/session"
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
// engine's answer to its hook request; an error the engine answers is
// the hook's error.
func TestCallContext_readsWhatTheEngineAnswersItsHooks(t *testing.T) {
	t.Parallel()
	// Arrange
	probe := NewTool(ToolConfig{Name: "probe", Handler: func(_ context.Context, cc *CallContext) (string, error) {
		plan := cc.Plan()
		value, found := cc.StateGet("tier")
		job, spawnErr := cc.Spawn(Spawn{Specialist: "researcher", Task: "dig", Block: true})
		children := cc.Children()
		cancelErr := cc.CancelChild("ghost")
		return fmt.Sprintf("%s %v %v %v %v %v", plan.Document, value, found, job, children, errors.Join(spawnErr, cancelErr)), nil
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
		}
		return nil, &agenthost.Error{Kind: "not_found", Text: "no child ghost"}
	}

	// Act
	end := endOf(t, probe, "{}", nil, engine)

	// Assert
	want := "ship pro true {s/j/researcher/1 researcher} [{s/j/researcher/1 researcher}] no child ghost"
	if end.Output != want || string(sent[agenthost.TypeChildrenSpawn]) != `{"specialist":"researcher","task":"dig","block":true}` || string(sent[agenthost.TypeChildrenCancel]) != `{"id":"ghost"}` {
		t.Fatalf("the call ended %+v after sending %s; want %q", end, sent, want)
	}
}
