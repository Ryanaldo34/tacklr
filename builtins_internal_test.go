package tacklr

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/tlstest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/skills"
)

// TestPlanChanges_refuseWhatTheyCannotApply: a plan with no document or
// no todos, an edit with no plan, an unchanged document, an order out of
// bounds, a title not in the plan or a completed todo to delete, and a
// completion of a title not in the plan or of a completed todo name what
// is wrong.
func TestPlanChanges_refuseWhatTheyCannotApply(t *testing.T) {
	t.Parallel()
	plan := []Todo{{Title: "a"}, {Title: "b", Status: TodoStatusCompleted}}
	for want, tc := range map[string]struct {
		plan   []Todo
		change planChange
	}{
		"plan document text is required":    {nil, createPlanChange(createTodosArgs{Plan: "  ", Todos: []Todo{{Title: "a"}}})},
		"at least one todo":                 {nil, createPlanChange(createTodosArgs{Plan: "valid"})},
		"no plan exists":                    {nil, editPlanChange(editTodosArgs{ToDelete: []string{"a"}})},
		"plan document is unchanged":        {plan, editPlanChange(editTodosArgs{Plan: " doc "})},
		"order 3 is out of bounds":          {plan, editPlanChange(editTodosArgs{ToAdd: []todoEdit{{Todo: Todo{Title: "x"}, Order: 3}}})},
		`todo "x" not found`:                {plan, editPlanChange(editTodosArgs{ToDelete: []string{"x"}})},
		`cannot delete completed todo: "b"`: {plan, editPlanChange(editTodosArgs{ToDelete: []string{"a", "b"}})},
		`todo "z" not found`:                {plan, completeTodoChange(completeTodoArgs{Title: "z"})},
		`todo "b" is already completed`:     {plan, completeTodoChange(completeTodoArgs{Title: "b"})},
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()

			_, _, _, _, err := tc.change(slices.Clone(tc.plan), "doc")

			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("change = %v, want %q", err, want)
			}
		})
	}
}

// TestBuiltins_aCallTheyCannotServeIsTheModelsToCorrect: a built-in's
// arguments that do not decode, run_command without a command, and save
// without a title fail the call naming what is wrong.
func TestBuiltins_aCallTheyCannotServeIsTheModelsToCorrect(t *testing.T) {
	t.Parallel()
	ca := tlstest.NewAuthority(t)
	cert, key := ca.ClientPEM(t)
	k := &Knowledge{Store: KnowledgeBackend{Kind: "memory"}, Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}}, Kinds: knowledge.KindCatalog{"note": {Kind: "note"}}, WriteKinds: []string{"note"}}
	for want, tc := range map[string]struct {
		host       AgentHost
		tool, args string
	}{
		"the arguments do not fit the tool's schema": {AgentHost{}, "ask_user", `{"question":3}`},
		"command is required":                        {AgentHost{Sandbox: &Sandbox{Address: "sbx-1:7443", CA: ca.PEM(), Cert: cert, Key: key}}, "run_command", `{"command":" "}`},
		"title is required":                          {AgentHost{Knowledge: k}, "save", `{"kind":"note","title":" "}`},
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()

			got := called(t, tc.host, message.ToolCall{ID: "c1", Name: tc.tool, Arguments: tc.args})

			if !strings.HasPrefix(got, want) {
				t.Fatalf("call = %q, want %q", got, want)
			}
		})
	}
}

// TestReadSkill_readsTheSkillsInstructions: read_skill is the
// instructions of the skill it names.
func TestReadSkill_readsTheSkillsInstructions(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "research"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "research", "SKILL.md"), []byte("---\nname: research\ndescription: Research carefully\n---\n\nVerify claims.\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	got := called(t, AgentHost{Skills: skills.Dir{Root: root}}, message.ToolCall{ID: "c1", Name: "read_skill", Arguments: `{"name":"research"}`})

	if !strings.Contains(got, "Verify claims.") {
		t.Fatalf("read_skill = %q, want the instructions", got)
	}
}

// TestPlanChanges_applyWhatTheyAreAsked: create_plan starts the first open
// todo and leaves the rest pending, installing the plan; edit_plan inserts
// a todo at its order, pending when it has no status, and deletes another;
// complete_todo completes a todo and starts the next open one, handing
// off, or ends the plan.
func TestPlanChanges_applyWhatTheyAreAsked(t *testing.T) {
	t.Parallel()
	created, _, createEffect, _, createErr := createPlanChange(createTodosArgs{Plan: "doc", Todos: []Todo{{Title: "done", Status: TodoStatusCompleted}, {Title: "next"}, {Title: "later"}}})(nil, "")
	edited, editDoc, editEffect, _, editErr := editPlanChange(editTodosArgs{ToAdd: []todoEdit{{Todo: Todo{Title: "c"}, Order: 1}}, ToDelete: []string{"a"}})([]Todo{{Title: "a"}, {Title: "b", Status: TodoStatusCompleted}}, "doc")
	completed, _, completeEffect, out, completeErr := completeTodoChange(completeTodoArgs{Title: "a"})([]Todo{{Title: "a", Status: TodoStatusInProgress}, {Title: "b"}}, "doc")

	if createErr != nil || createEffect != PlanEffectInstall || !slices.Equal(created, []Todo{{Title: "done", Status: TodoStatusCompleted}, {Title: "next", Status: TodoStatusInProgress}, {Title: "later", Status: TodoStatusPending}}) {
		t.Fatalf("create = %+v %v %v; want the first open todo started and the plan installed", created, createEffect, createErr)
	}
	if editErr != nil || editDoc != "doc" || editEffect != PlanEffectNone || !slices.Equal(edited, []Todo{{Title: "c", Status: TodoStatusPending}, {Title: "b", Status: TodoStatusCompleted}}) {
		t.Fatalf("edit = %+v %v; want c added pending and a deleted", edited, editErr)
	}
	if completeErr != nil || completeEffect != PlanEffectHandoff || completed[1].Status != TodoStatusInProgress || !strings.Contains(out, `now starting "b"`) {
		t.Fatalf("complete = %+v %v %q %v; want b started and a handoff", completed, completeEffect, out, completeErr)
	}
}

// TestChildren_sayWhatTheEngineAnswered: spawn_specialist that does not
// block names the child it started, list_children lists the running
// children or says there are none, and cancel_child names the child it
// stopped.
func TestChildren_sayWhatTheEngineAnswered(t *testing.T) {
	t.Parallel()
	_, _, tools := manifestOf(t, AgentHost{
		Agents:      []HostedAgent{{Name: "support", Default: true, Model: "main", Specialists: []string{"researcher"}}},
		Specialists: []HostedSpecialist{{Name: "researcher", Model: "main"}},
	})
	engine := func(running []agenthost.Child) func(agenthost.Envelope) (any, *agenthost.Error) {
		return func(e agenthost.Envelope) (any, *agenthost.Error) {
			switch e.Type {
			case agenthost.TypeChildrenSpawn:
				return agenthost.Child{ID: "s/c1", Name: "researcher"}, nil
			case agenthost.TypeChildrenList:
				return agenthost.Children{Running: running}, nil
			}
			return struct{}{}, nil
		}
	}

	spawned := endOf(t, tools["spawn_specialist"], `{"specialist":"researcher","task_description_and_context":"dig","block":false}`, nil, engine(nil))
	none := endOf(t, tools["list_children"], `{}`, nil, engine(nil))
	listed := endOf(t, tools["list_children"], `{}`, nil, engine([]agenthost.Child{{ID: "s/c1", Name: "researcher"}}))
	cancelled := endOf(t, tools["cancel_child"], `{"child_id":"s/c1"}`, nil, engine(nil))

	if !strings.HasPrefix(spawned.Output, "Specialist s/c1 started (name=researcher)") || none.Output != "No jobs." ||
		!strings.Contains(listed.Output, "- id=s/c1 name=researcher") || cancelled.Output != "Job s/c1 cancelled and removed." {
		t.Fatalf("outputs %q, %q, %q, %q; want each naming what the engine answered", spawned.Output, none.Output, listed.Output, cancelled.Output)
	}
}

// TestAskUser_isTheUsersAnswer: ask_user run again with the user's answer
// is the choice it names, or the text the user gave.
func TestAskUser_isTheUsersAnswer(t *testing.T) {
	t.Parallel()
	_, _, tools := manifestOf(t, AgentHost{Agents: []HostedAgent{{Name: "support", Model: "main"}}})
	one := 1
	for want, answer := range map[string]session.Answer{
		`The user chose "no"`:         {Choice: &one},
		"The user answered: tomorrow": {Text: "tomorrow"},
	} {
		cc := &CallContext{runContext: runContext{ctx: t.Context()}, answer: &answer}

		got, err := tools["ask_user"].handler(t.Context(), []byte(`{"question":"Ship?","choices":["yes"," no "]}`), cc)

		if err != nil || got != want {
			t.Fatalf("ask_user = %q %v; want %q", got, err, want)
		}
	}
}
