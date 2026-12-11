package tacklr

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/testtls"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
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
// without a title name what is wrong.
func TestBuiltins_aCallTheyCannotServeIsTheModelsToCorrect(t *testing.T) {
	t.Parallel()
	ca := testtls.NewAuthority(t)
	cert, key := ca.ClientPEM(t)
	k := &Knowledge{Store: KnowledgeBackend{Kind: "memory"}, Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}}, Kinds: knowledge.KindCatalog{"note": {Kind: "note"}}, WriteKinds: []string{"note"}}
	for want, tc := range map[string]struct {
		host       AgentHost
		tool, args string
	}{
		"ask_user: the arguments do not fit the tool's schema": {AgentHost{}, "ask_user", `{"question":3}`},
		"run_command: command is required":                     {AgentHost{Sandbox: &Sandbox{Supervisors: []SandboxSupervisor{{Address: "sbx-1:7443", CA: ca.PEM(), Cert: cert, Key: key}}}}, "run_command", `{"command":" "}`},
		"save: title is required":                              {AgentHost{Knowledge: k}, "save", `{"kind":"note","title":" "}`},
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

// TestFormatPlan_numbersEachTodoWithItsStatusAndDescription: list_plan
// lists the plan numbered, each todo with its status, and its
// description when it has one.
func TestFormatPlan_numbersEachTodoWithItsStatusAndDescription(t *testing.T) {
	t.Parallel()

	got := formatPlan([]Todo{{Title: "Look", Status: TodoStatusCompleted}, {Title: "Ship", Status: TodoStatusInProgress, Description: "finish"}})

	if want := "Active plan (2 todos):\n1. [completed] Look\n2. [in_progress] Ship\n   Description: finish"; got != want {
		t.Fatalf("plan = %q, want %q", got, want)
	}
}
