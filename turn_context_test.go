package tacklr_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/harness"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// turnView is what the probe tool saw of its call.
type turnView struct {
	Session  string          `json:"session"`
	Root     string          `json:"root"`
	Bindings []mount.Binding `json:"bindings"`
	Plan     []tacklr.Todo   `json:"plan"`
}

// probe is a read tool that reports its call's session, its root, its
// mounts and plan, then changes its copy of the mounts.
func probe() *tacklr.Tool {
	return tacklr.NewTool(tacklr.ToolConfig{
		Name: "probe", Description: "Report the turn.", Access: tacklr.ToolReadAccess,
		Handler: func(_ context.Context, _ struct{}, cc *tacklr.CallContext) (string, error) {
			v := turnView{Session: cc.SessionID(), Root: cc.RootID(), Bindings: cc.Bindings(), Plan: cc.Plan().Todos}
			raw, _ := json.Marshal(v)
			for _, b := range v.Bindings {
				b.Params[mount.ParamName] = "changed"
			}
			return string(raw), nil
		},
	})
}

// TestCallContext_givesAToolItsSessionMountsAndPlan: a tool reads the
// session's id and its root's, the turn's mounts and the session's plan.
// Its copy of the mounts is its own: changing it changes no later call's.
func TestCallContext_givesAToolItsSessionMountsAndPlan(t *testing.T) {
	t.Parallel()
	bindings := []mount.Binding{{Provider: "google", Params: map[string]string{mount.ParamName: "mail"}}}
	r := linked(t, agent{profile: profile{Window: 8192}, tools: []*tacklr.Tool{probe()}}, harness.Turn{ID: "sess-7", Root: "sess-1"})
	st := harness.State{Todos: []agenthost.Todo{{Title: "read mail", Status: agenthost.TodoInProgress}}}

	var first, second turnView
	for _, v := range []*turnView{&first, &second} {
		out, _, err := r.RunCall(t.Context(), st, bindings, harness.CallIn{Tool: call("p", "probe", `{}`)}, harness.Effects{}, newStream(t).out)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(text(out)), v); err != nil {
			t.Fatal(err)
		}
	}

	if first.Session != "sess-7" || first.Root != "sess-1" {
		t.Errorf("session = %q of %q, want sess-7 of sess-1", first.Session, first.Root)
	}
	if len(first.Bindings) != 1 || first.Bindings[0].Provider != "google" || first.Bindings[0].Alias() != "mail" {
		t.Errorf("bindings = %+v, want the turn's mail folder", first.Bindings)
	}
	if len(second.Bindings) != 1 || second.Bindings[0].Alias() != "mail" || bindings[0].Alias() != "mail" {
		t.Errorf("second call's bindings = %+v, turn's = %+v; want neither changed by the first call", second.Bindings, bindings)
	}
	if len(first.Plan) != 1 || first.Plan[0].Title != "read mail" {
		t.Errorf("plan = %+v, want the committed todo", first.Plan)
	}
}
