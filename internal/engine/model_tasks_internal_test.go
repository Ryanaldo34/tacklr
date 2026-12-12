package engine

import (
	"net/http"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// TestHandoff_fallsBackToThePlanWhenTheModelGivesNoHandoff: a handoff
// request that fails installs a handoff written from the plan.
func TestHandoff_fallsBackToThePlanWhenTheModelGivesNoHandoff(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t, []openaitest.Chunk{openaitest.Fail(http.StatusBadGateway, "handoff stream failed")})
	first := agenthost.Todo{Title: "First", Status: agenthost.TodoInProgress}
	ship := agenthost.Todo{Title: "Ship", Description: "finish", Status: agenthost.TodoPending}
	h, st := planned(t, "fallback", agent{profile: modelSpec{Model: model, Retry: fault.Retry{Attempts: 1}}}, state{}, first, ship)
	first.Status, ship.Status = agenthost.TodoCompleted, agenthost.TodoInProgress
	r := roundOf(t, h, st, planning("c1", agenthost.EffectHandoff, "ship", first, ship))

	st, _, err := h.commit(t.Context(), st, commitIn{Round: r}, newStream(t).out)

	if window := st.Window; err != nil || len(window) != 4 || !strings.Contains(window[2].Content, "2. [in_progress] Ship\n   Description: finish") {
		t.Fatalf("handoff = %v, window %q, want the goal, the plan, the fallback handoff and the nudge", err, contents(window))
	}
}
