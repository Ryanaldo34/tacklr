package tacklr

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ryanaldo34/tacklr/internal/tlstest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/frame"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/skills"
)

// TestLoadBuiltins_givesEveryToolAndSectionItsDefinition: builtins.json
// has no field the SDK does not know, every tool and section a group
// names is defined, every section is in the prompt's order, and every
// tool's schema is a strict object.
func TestLoadBuiltins_givesEveryToolAndSectionItsDefinition(t *testing.T) {
	d := loadBuiltins()

	require.NoError(t, frame.Decode(builtinsJSON, new(builtinData)))

	for name, g := range d.Groups {
		for _, tool := range g.Tools {
			require.Contains(t, d.Tools, tool, "group %s", name)
		}
		for _, s := range g.Sections {
			require.Contains(t, d.Sections, s, "group %s", name)
		}
	}
	require.ElementsMatch(t, d.Order, slices.Collect(maps.Keys(d.Sections)))
	for name, tool := range d.Tools {
		properties, _ := tool.Schema["properties"].(map[string]any)
		require.Equal(t, "object", tool.Schema["type"], name)
		require.Equal(t, false, tool.Schema["additionalProperties"], name)
		require.ElementsMatch(t, slices.Collect(maps.Keys(properties)), tool.Schema["required"], name)
	}
}

// TestPlanChanges_refuseWhatTheyCannotApply: a plan with no document or
// no todos, an edit with no plan, an unchanged document, an order out of
// bounds, a title not in the plan or a completed todo to delete, and a
// completion of a title not in the plan or of a completed todo name what
// is wrong.
func TestPlanChanges_refuseWhatTheyCannotApply(t *testing.T) {
	t.Parallel()
	plan := Plan{Todos: []Todo{{Title: "a"}, {Title: "b", Status: TodoStatusCompleted}}, Document: "doc"}
	for want, tc := range map[string]struct {
		plan     Plan
		create   *createTodosArgs
		edit     *editTodosArgs
		complete *completeTodoArgs
	}{
		"plan document text is required":    {create: &createTodosArgs{Plan: "  ", Todos: []Todo{{Title: "a"}}}},
		"an active plan already exists":     {plan: plan, create: &createTodosArgs{Plan: "valid", Todos: []Todo{{Title: "c"}}}},
		"at least one todo":                 {create: &createTodosArgs{Plan: "valid"}},
		"no plan exists":                    {edit: &editTodosArgs{ToDelete: []string{"a"}}},
		"plan document is unchanged":        {plan: plan, edit: &editTodosArgs{Plan: " doc "}},
		"order 3 is out of bounds":          {plan: plan, edit: &editTodosArgs{ToAdd: []todoEdit{{Todo: Todo{Title: "x"}, Order: 3}}}},
		`todo "x" not found`:                {plan: plan, edit: &editTodosArgs{ToDelete: []string{"x"}}},
		`cannot delete completed todo: "b"`: {plan: plan, edit: &editTodosArgs{ToDelete: []string{"a", "b"}}},
		`todo "z" not found`:                {plan: plan, complete: &completeTodoArgs{Title: "z"}},
		`todo "b" is already completed`:     {plan: plan, complete: &completeTodoArgs{Title: "b"}},
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()

			var err error
			switch {
			case tc.create != nil:
				_, _, _, err = createPlan(*tc.create, tc.plan)
			case tc.edit != nil:
				_, _, _, err = editPlan(*tc.edit, tc.plan)
			default:
				_, _, _, err = completeTodo(*tc.complete, tc.plan)
			}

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
		"command is required": {AgentHost{Sandbox: &Sandbox{
			Supervisor: SandboxServer{Address: "sbx-1:7443", CA: ca.PEM(), Cert: cert, Key: key},
			Gateway:    SandboxServer{Address: "gateway:7443", CA: ca.PEM(), Cert: cert, Key: key},
		}}, "run_command", `{"command":" "}`},
		"title is required": {AgentHost{Knowledge: k}, "save", `{"kind":"note","title":" "}`},
	} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()

			got, _ := called(t, tc.host, message.ToolCall{ID: "c1", Name: tc.tool, Arguments: tc.args}, nil)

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

	got, _ := called(t, AgentHost{Skills: skills.Dir{Root: root}}, message.ToolCall{ID: "c1", Name: "read_skill", Arguments: `{"name":"research"}`}, nil)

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
	created, createEffect, _, createErr := createPlan(createTodosArgs{Plan: "doc", Todos: []Todo{{Title: "done", Status: TodoStatusCompleted}, {Title: "next"}, {Title: "later"}}}, Plan{})
	edited, editEffect, _, editErr := editPlan(editTodosArgs{ToAdd: []todoEdit{{Todo: Todo{Title: "c"}, Order: 1}}, ToDelete: []string{"a"}}, Plan{Todos: []Todo{{Title: "a"}, {Title: "b", Status: TodoStatusCompleted}}, Document: "doc"})
	completed, completeEffect, out, completeErr := completeTodo(completeTodoArgs{Title: "a"}, Plan{Todos: []Todo{{Title: "a", Status: TodoStatusInProgress}, {Title: "b"}}, Document: "doc"})

	if createErr != nil || createEffect != PlanEffectInstall || created.Document != "doc" || !slices.Equal(created.Todos, []Todo{{Title: "done", Status: TodoStatusCompleted}, {Title: "next", Status: TodoStatusInProgress}, {Title: "later", Status: TodoStatusPending}}) {
		t.Fatalf("create = %+v %v %v; want the first open todo started and the plan installed", created, createEffect, createErr)
	}
	if editErr != nil || edited.Document != "doc" || editEffect != PlanEffectNone || !slices.Equal(edited.Todos, []Todo{{Title: "c", Status: TodoStatusPending}, {Title: "b", Status: TodoStatusCompleted}}) {
		t.Fatalf("edit = %+v %v; want c added pending and a deleted", edited, editErr)
	}
	if completeErr != nil || completeEffect != PlanEffectHandoff || completed.Todos[1].Status != TodoStatusInProgress || !strings.Contains(out, `now starting "b"`) {
		t.Fatalf("complete = %+v %v %q %v; want b started and a handoff", completed, completeEffect, out, completeErr)
	}
}

// TestChildren_sayWhatTheEngineAnswered: spawn_specialist that does not
// block names the child it started, list_children lists the running
// children or says there are none, and cancel_child names the child it
// stopped; a spawn or a cancel the engine refuses is its error.
func TestChildren_sayWhatTheEngineAnswered(t *testing.T) {
	t.Parallel()
	_, _, tools := manifestOf(t, AgentHost{
		Agents:      []HostedAgent{{Name: "support", Default: true, Model: "main", Specialists: []string{"researcher"}}},
		Specialists: []HostedSpecialist{{Name: "researcher", Model: "main"}},
	})
	engine := func(running []Job) func(agenthost.Envelope) (any, *agenthost.Error) {
		return func(e agenthost.Envelope) (any, *agenthost.Error) {
			switch e.Type {
			case agenthost.TypeChildrenSpawn:
				return Job{ID: "s/c1", Name: "researcher"}, nil
			case agenthost.TypeChildrenList:
				return agenthost.Children{Running: running}, nil
			}
			return struct{}{}, nil
		}
	}

	spawned := endOf(t, tools["spawn_specialist"], `{"specialist":"researcher","task_description_and_context":"dig","block":false}`, nil, engine(nil))
	none := endOf(t, tools["list_children"], `{}`, nil, engine(nil))
	listed := endOf(t, tools["list_children"], `{}`, nil, engine([]Job{{ID: "s/c1", Name: "researcher"}}))
	cancelled := endOf(t, tools["cancel_child"], `{"child_id":"s/c1"}`, nil, engine(nil))
	refuse := func(agenthost.Envelope) (any, *agenthost.Error) {
		return nil, &agenthost.Error{Kind: agenthost.KindInvalid, Text: "no such child"}
	}
	spawnRefused := endOf(t, tools["spawn_specialist"], `{"specialist":"researcher","task_description_and_context":"dig"}`, nil, refuse)
	cancelRefused := endOf(t, tools["cancel_child"], `{"child_id":"ghost"}`, nil, refuse)

	if !strings.HasPrefix(spawned.Output, "Specialist s/c1 started (name=researcher)") || none.Output != "No jobs." ||
		!strings.Contains(listed.Output, "- id=s/c1 name=researcher") || cancelled.Output != "Job s/c1 cancelled and removed." {
		t.Fatalf("outputs %q, %q, %q, %q; want each naming what the engine answered", spawned.Output, none.Output, listed.Output, cancelled.Output)
	}
	if spawnRefused.Error == nil || spawnRefused.Error.Text != "no such child" || cancelRefused.Error == nil || cancelRefused.Error.Text != "no such child" {
		t.Fatalf("refused spawn %+v and cancel %+v; want the engine's error", spawnRefused.Error, cancelRefused.Error)
	}
}

// TestAskUser_isTheUsersAnswer: ask_user's first run asks the question and
// parks; run again with the user's answer it is the choice it names, or
// the text the user gave.
func TestAskUser_isTheUsersAnswer(t *testing.T) {
	t.Parallel()
	_, _, tools := manifestOf(t, AgentHost{Agents: []HostedAgent{{Name: "support", Model: "main"}}})
	var asked string
	parked := endOf(t, tools["ask_user"], `{"question":"Ship?","choices":["yes","no"]}`, nil, func(e agenthost.Envelope) (any, *agenthost.Error) {
		asked = string(e.Body)
		return struct{}{}, nil
	})
	if parked != (agenthost.End{}) || asked != `{"text":"Ship?","choices":["yes","no"]}` {
		t.Fatalf("the first run asked %s and ended %+v; want the question asked and the call parked", asked, parked)
	}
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

// TestPlanTools_leaveThePlanTheirChangeMakes: each plan tool reads the
// session's plan, leaves the plan its change makes with the window effect
// it asks for, and says what it did; list_plan lists the plan, or says
// there is none; a plan the engine refuses is the tool's error.
func TestPlanTools_leaveThePlanTheirChangeMakes(t *testing.T) {
	t.Parallel()
	_, _, tools := manifestOf(t, AgentHost{Agents: []HostedAgent{{Name: "support", Default: true, Model: "main"}}})
	open := agenthost.Plan{Document: "doc", Todos: []agenthost.Todo{{Title: "a", Status: agenthost.TodoInProgress, Description: "first"}}}
	for name, tc := range map[string]struct {
		tool, args string
		plan       agenthost.Plan
		refuse     bool
		set, out   string
	}{
		"create_plan installs the plan it creates": {"create_plan", `{"plan":"doc","todos":[{"title":"a"}]}`, agenthost.Plan{}, false,
			`{"todos":[{"title":"a","status":"in_progress"}],"document":"doc","effect":"install"}`, "Plan created successfully"},
		"complete_todo of the last open todo completes the plan": {"complete_todo", `{"title":"a"}`, open, false,
			`{"todos":[{"title":"a","status":"completed","description":"first"}],"document":"doc","effect":"none"}`, "All todos completed successfully"},
		"edit_plan with a revised document hands off": {"edit_plan", `{"plan":"new doc"}`, open, false,
			`{"todos":[{"title":"a","status":"in_progress","description":"first"}],"document":"new doc","effect":"handoff"}`, "Plan edited successfully"},
		"list_plan lists the plan":                   {"list_plan", `{}`, open, false, "", agenthost.FormatPlan(open.Todos)},
		"list_plan of no plan says to create one":    {"list_plan", `{}`, agenthost.Plan{}, false, "", "no plan exists yet; call create_plan first"},
		"a change the plan cannot take is the error": {"complete_todo", `{"title":"z"}`, open, false, "", `todo "z" not found in plan; call list_plan and use an exact title`},
		"a plan the engine refuses is the error":     {"create_plan", `{"plan":"doc","todos":[{"title":"a"}]}`, agenthost.Plan{}, true, "", "todo status is invalid"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var set string

			end := endOf(t, tools[tc.tool], tc.args, nil, func(e agenthost.Envelope) (any, *agenthost.Error) {
				switch {
				case e.Type == agenthost.TypePlanGet:
					return tc.plan, nil
				case tc.refuse:
					return nil, &agenthost.Error{Kind: agenthost.KindInvalid, Text: "todo status is invalid"}
				}
				set = string(e.Body)
				return struct{}{}, nil
			})

			got := end.Output
			if end.Error != nil {
				got = end.Error.Text
			}
			if set != tc.set || got != tc.out {
				t.Fatalf("%s left %s and answered %q; want %s and %q", tc.tool, set, got, tc.set, tc.out)
			}
		})
	}
}

// TestRunCommand_isTheScriptsExitAndOutput: run_command runs its command,
// trimmed, as the script of one side effect, and is the script's exit,
// whether its output was cut, and its stdout, ended by a newline, and
// stderr; a script the sandbox cannot run fails the call with its error.
func TestRunCommand_isTheScriptsExitAndOutput(t *testing.T) {
	t.Parallel()
	host := AgentHost{Sandbox: sandboxOf(t)}
	for name, tc := range map[string]struct {
		answer any
		want   string
	}{
		"a script that ran":               {agenthost.Ran{Exit: 2, Truncated: true, Stdout: "a", Stderr: "e\n"}, "exit=2 truncated=true\n--- stdout ---\na\n--- stderr ---\ne\n"},
		"a script the sandbox cannot run": {&agenthost.Error{Kind: agenthost.KindInvalid, Text: "no worker"}, "no worker"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got, sent := called(t, host, message.ToolCall{ID: "c1", Name: "run_command", Arguments: `{"command":" ls work "}`}, map[string]any{agenthost.TypeSandboxRun: tc.answer})

			if sent[agenthost.TypeSandboxRun] != `{"script":"ls work"}` || !strings.Contains(got, tc.want) {
				t.Fatalf("run_command sent %s and answered %q; want the script and %q", sent[agenthost.TypeSandboxRun], got, tc.want)
			}
		})
	}
}
