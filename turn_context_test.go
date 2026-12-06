package tacklr_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/brain/storetest"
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
			v := turnView{Session: cc.SessionID(), Root: cc.RootID(), Bindings: cc.Bindings(), Plan: cc.Plan()}
			raw, _ := json.Marshal(v)
			for _, b := range v.Bindings {
				b.Params[mount.ParamName] = "changed"
			}
			return string(raw), nil
		},
	})
}

// TestCallContext_givesAToolItsSessionMountsAndPlan: a tool reads the
// session's id and its root's, the turn's mounts and the committed plan.
// Its copy of the mounts is its own: changing it changes no later call's.
func TestCallContext_givesAToolItsSessionMountsAndPlan(t *testing.T) {
	t.Parallel()
	model, _ := scripted(t)
	bindings := []mount.Binding{{Provider: "google", Params: map[string]string{mount.ParamName: "mail"}}}
	h := harnessFor(t, tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{probe()}}, tacklr.Turn{ID: "sess-7", Root: "sess-1"})
	prompt(t, h, "goal")
	if _, err := runRound(t, h, call("plan", "create_plan", `{"plan":"ship","todos":[{"title":"read mail","status":"in_progress","description":"find the deal"}]}`)); err != nil {
		t.Fatal(err)
	}

	var first, second turnView
	for _, v := range []*turnView{&first, &second} {
		out, err := h.Harness.RunCall(t.Context(), h.st, bindings, tacklr.CallIn{Tool: call("p", "probe", `{}`)}, tacklr.Effects{}, newStream(t).out)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(out.Text()), v); err != nil {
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

// TestBrainTools_linkFollowsTheHostSchema: link keeps a link's role and
// note, and refuses another relation, a link between other kinds, or one
// to or from a record that does not exist.
func TestBrainTools_linkFollowsTheHostSchema(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithGraph(brain.NewMemoryGraph(brain.MemoryGraphOptions{})), brain.WithRelations(
		brain.RelationSpec{Relation: "stakeholder", Description: "a person on the deal", From: []string{"Deal"}, To: []string{"Person"}},
		brain.RelationSpec{Relation: "mentions"},
	))
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.ApplyKinds(ctx,
		brain.KindSpec{Kind: "Deal", Description: "An open opportunity.", IsParent: true, Fields: []brain.FieldSpec{
			{Name: "status", Type: brain.FieldTypeString, Required: true, Enum: []string{"open", "closed"}, Description: "Where it stands."},
		}},
		brain.KindSpec{Kind: "Person", IsParent: true},
	); err != nil {
		t.Fatal(err)
	}
	ns := storetest.Namespace(t, "org", uuid.NewString())
	model, _ := scripted(t)
	h := planned(t, "schema", tacklr.AgentOptions{
		Model: model, MaxWindowSize: 100000, Brain: eng, SearchNamespace: ns,
		BrainWriteKinds: []string{"Deal", "Person", "Memory"},
	}, tacklr.Todo{Title: "record"})
	run := func(name, args string) string { return result(t, h, call("s", name, args)) }
	id := func(out string) string {
		var obj struct{ ID string }
		if err := json.Unmarshal([]byte(out), &obj); err != nil {
			t.Fatalf("saved %q: %v", out, err)
		}
		return obj.ID
	}
	deal := id(committedResult(t, h, "save", `{"kind":"Deal","title":"Acme","properties":{"status":"open"}}`))
	person := id(committedResult(t, h, "save", `{"kind":"Person","title":"Sam"}`))
	link := func(from, to, relation, extra string) string {
		return run("link", `{"from":"`+from+`","to":"`+to+`","relation":"`+relation+`"`+extra+`}`)
	}

	linked := link(deal, person, "stakeholder", `,"role":"champion","note":"pushes it internally"`)
	related := run("related", `{"ref":"`+deal+`","relations":["stakeholder"]}`)
	backwards := link(person, deal, "stakeholder", "")
	unknown := link(deal, person, "about", "")
	anyEnds := link(person, deal, "mentions", "")
	removeBackwards := link(person, deal, "stakeholder", `,"remove":true`)
	missingTo := link(deal, uuid.NewString(), "stakeholder", "")
	missingFrom := link(uuid.NewString(), person, "stakeholder", "")

	if !containsAll(linked, `"linked": true`, `"role": "champion"`) || !containsAll(related, `"role": "champion"`, "pushes it internally") {
		t.Errorf("link = %s, related = %s; want the link kept with its role and note", linked, related)
	}
	if !strings.Contains(backwards, "stakeholder links from Deal, not Person") {
		t.Errorf("a stakeholder link from a person = %q, want it refused for its ends", backwards)
	}
	if !strings.Contains(unknown, `relation "about"; relations: stakeholder, mentions`) {
		t.Errorf("an unknown relation = %q, want it refused with the relations", unknown)
	}
	if !strings.Contains(anyEnds, `"linked": true`) || !strings.Contains(removeBackwards, `"linked": false`) {
		t.Errorf("a relation with any ends = %q, a remove = %q; want both to go", anyEnds, removeBackwards)
	}
	if !strings.Contains(missingTo, "link to: ") || !strings.Contains(missingFrom, "link from: ") {
		t.Errorf("a link to a missing record = %q, from one = %q; want both refused", missingTo, missingFrom)
	}
}
