package tacklr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/internal/builtins"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/skills"
)

// TodoStatus is where a todo of the plan stands.
type TodoStatus string

const (
	TodoStatusPending    TodoStatus = agenthost.TodoPending
	TodoStatusCompleted  TodoStatus = agenthost.TodoCompleted
	TodoStatusInProgress TodoStatus = agenthost.TodoInProgress
)

// Todo is one item of the session's plan.
type Todo struct {
	Title       string     `json:"title"`
	Status      TodoStatus `json:"status"`
	Description string     `json:"description"`
}

// builtin is the built-in tool name of d, as d defines it, whose calls run
// run on their arguments decoded as an A.
func builtin[A any](d builtins.Data, name string, run func(ctx context.Context, args A, cc *CallContext) (string, error)) *Tool {
	def := d.Tools[name]
	t := &Tool{
		name: name, displayName: def.Title, description: def.Description, category: message.ToolCategory(def.Category),
		access: accessOf(def.Access), timeout: agenthost.Duration(def.TimeoutMS), alone: !def.Parallel, parameters: def.Schema, strict: def.Strict,
	}
	t.handler = func(ctx context.Context, raw json.RawMessage, cc *CallContext) (string, error) {
		var args A
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &args); err != nil {
				return "", badArguments(err)
			}
		}
		return run(ctx, args, cc)
	}
	return t
}

// builtinTools are the built-in tools of d that b turns on, by name: each
// tool of a group whose requires b has, unless the tool's own
// tool_requires b lacks. specialists is on when b has specialists; a
// session's own specialists decide its spawn_specialist
// (sessionBuiltins). catalog is b's skills.
func (b AgentHost) builtinTools(d builtins.Data, catalog []skills.Summary) map[string]*Tool {
	k := b.Knowledge
	has := map[string]bool{
		"knowledge":   k != nil,
		"graph":       k != nil && k.Graph != nil,
		"write_kinds": k != nil && len(k.WriteKinds) > 0,
		"sandbox":     b.Sandbox != nil,
		"exa":         b.Exa != nil,
		"skills":      len(catalog) > 0,
		"specialists": len(b.Specialists) > 0,
	}
	build := map[string]func() *Tool{
		"create_plan":      func() *Tool { return createPlanTool(d) },
		"edit_plan":        func() *Tool { return editPlanTool(d) },
		"complete_todo":    func() *Tool { return completeTodoTool(d) },
		"list_plan":        func() *Tool { return listPlanTool(d) },
		"ask_user":         func() *Tool { return askUserTool(d) },
		"list_children":    func() *Tool { return listChildrenTool(d) },
		"cancel_child":     func() *Tool { return cancelChildTool(d) },
		"spawn_specialist": func() *Tool { return spawnTool(d) },
		"search":           func() *Tool { return searchTool(d, k) },
		"open":             func() *Tool { return openTool(d) },
		"related":          func() *Tool { return relatedTool(d, k) },
		"save":             func() *Tool { return saveTool(d, k) },
		"link":             func() *Tool { return linkTool(d, k) },
		"run_command":      func() *Tool { return runCommandTool(d) },
		"web_search":       func() *Tool { return webSearchTool(d, b.Exa) },
		"web_fetch":        func() *Tool { return webFetchTool(d, b.Exa) },
		"read_skill":       func() *Tool { return readSkillTool(d, b.Skills) },
	}
	tools := map[string]*Tool{}
	for _, g := range d.Groups {
		for _, name := range g.Tools {
			if !slices.ContainsFunc(slices.Concat(g.Requires, g.ToolRequires[name]), func(need string) bool { return !has[need] }) {
				tools[name] = build[name]()
			}
		}
	}
	return tools
}

// sessionBuiltins are the names of the built-in tools of tools that a
// session of an agent or specialist with specialists has, which disabled
// turns off by tool or group name, in d's group and tool order, and the
// groups they turn on. A session with no specialists has no
// spawn_specialist.
func sessionBuiltins(d builtins.Data, tools map[string]*Tool, specialists, disabled []string) ([]string, map[string]bool) {
	var names []string
	on := map[string]bool{}
	for _, group := range slices.Sorted(maps.Keys(d.Groups)) {
		if slices.Contains(disabled, group) || group == "specialists" && len(specialists) == 0 {
			continue
		}
		for _, name := range d.Groups[group].Tools {
			if tools[name] != nil && !slices.Contains(disabled, name) {
				names = append(names, name)
				on[group] = true
			}
		}
	}
	return names, on
}

type askUserArgs struct {
	Question string   `json:"question"`
	Choices  []string `json:"choices"`
}

// askUserTool is ask_user: a call asks its user the question, and runs
// again with the answer, which is its result.
func askUserTool(d builtins.Data) *Tool {
	return builtin(d, "ask_user", func(_ context.Context, args askUserArgs, cc *CallContext) (string, error) {
		ans, err := cc.Ask(session.QuestionAsk{Text: args.Question, Choices: args.Choices})
		switch {
		case err != nil:
			return "", err
		case ans.Choice != nil:
			return fmt.Sprintf("The user chose %q", strings.TrimSpace(args.Choices[*ans.Choice])), nil
		}
		return "The user answered: " + ans.Text, nil
	})
}

type createTodosArgs struct {
	Plan  string `json:"plan"`
	Todos []Todo `json:"todos"`
}

type todoEdit struct {
	Todo  Todo `json:"todo"`
	Order int  `json:"order"`
}

type editTodosArgs struct {
	ToDelete []string   `json:"toDelete"`
	ToAdd    []todoEdit `json:"toAdd"`
	Plan     string     `json:"plan"`
}

type completeTodoArgs struct {
	Title string `json:"title"`
}

func createPlanTool(d builtins.Data) *Tool {
	return builtin(d, "create_plan", func(_ context.Context, args createTodosArgs, cc *CallContext) (string, error) {
		return changePlan(cc, createPlanChange(args))
	})
}

func listPlanTool(d builtins.Data) *Tool {
	return builtin(d, "list_plan", func(_ context.Context, _ struct{}, cc *CallContext) (string, error) {
		plan := cc.Plan().Todos
		if len(plan) == 0 {
			return "", errors.New("no plan exists yet; call create_plan first")
		}
		return formatPlan(plan), nil
	})
}

// formatPlan is todos as list_plan returns them: numbered, each todo
// with its status and description.
func formatPlan(todos []Todo) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Active plan (%d todos):\n", len(todos))
	for i, todo := range todos {
		fmt.Fprintf(&b, "%d. [%s] %s\n", i+1, todo.Status, todo.Title)
		if todo.Description != "" {
			fmt.Fprintf(&b, "   Description: %s\n", todo.Description)
		}
	}
	return strings.TrimRight(b.String(), "\n")
}

func completeTodoTool(d builtins.Data) *Tool {
	return builtin(d, "complete_todo", func(_ context.Context, args completeTodoArgs, cc *CallContext) (string, error) {
		return changePlan(cc, completeTodoChange(args))
	})
}

func editPlanTool(d builtins.Data) *Tool {
	return builtin(d, "edit_plan", func(_ context.Context, args editTodosArgs, cc *CallContext) (string, error) {
		return changePlan(cc, editPlanChange(args))
	})
}

// planChange maps the plan to the new plan, the window effect it asks
// for, and the tool's output.
type planChange func(todos []Todo, doc string) ([]Todo, string, PlanEffect, string, error)

// changePlan applies a plan tool's change to the plan cc's call sees, and
// leaves the plan it makes, with the window effect it asks for (SetPlan).
func changePlan(cc *CallContext, change planChange) (string, error) {
	p := cc.Plan()
	todos, doc, effect, out, err := change(slices.Clone(p.Todos), p.Document)
	if err == nil {
		err = cc.SetPlan(Plan{Todos: todos, Document: doc}, effect)
	}
	return out, err
}

func createPlanChange(args createTodosArgs) planChange {
	return func(existing []Todo, _ string) ([]Todo, string, PlanEffect, string, error) {
		if strings.TrimSpace(args.Plan) == "" {
			return nil, "", PlanEffectNone, "", errors.New("plan document text is required")
		}
		if len(args.Todos) == 0 {
			return nil, "", PlanEffectNone, "", errors.New("plan must include at least one todo")
		}
		if len(existing) > 0 {
			return nil, "", PlanEffectNone, "", fmt.Errorf("an active plan already exists (%d todos); use edit_plan to modify it or complete_todo to progress — do not call create_plan again", len(existing))
		}
		todos := slices.Clone(args.Todos)
		started := false
		for i := range todos {
			if todos[i].Status == TodoStatusCompleted {
				continue
			}
			if !started {
				todos[i].Status = TodoStatusInProgress
				started = true
			} else if todos[i].Status == "" {
				todos[i].Status = TodoStatusPending
			}
		}
		return todos, args.Plan, PlanEffectInstall, "Plan created successfully", nil
	}
}

func completeTodoChange(args completeTodoArgs) planChange {
	return func(plan []Todo, doc string) ([]Todo, string, PlanEffect, string, error) {
		i := slices.IndexFunc(plan, func(t Todo) bool { return t.Title == args.Title })
		if i < 0 {
			return nil, "", PlanEffectNone, "", fmt.Errorf("todo %q not found in plan; call list_plan and use an exact title", args.Title)
		}
		if plan[i].Status == TodoStatusCompleted {
			return nil, "", PlanEffectNone, "", fmt.Errorf("todo %q is already completed; call list_plan and pick a pending title", args.Title)
		}
		plan[i].Status = TodoStatusCompleted
		for j := i + 1; j < len(plan); j++ {
			if plan[j].Status != TodoStatusCompleted {
				plan[j].Status = TodoStatusInProgress
				return plan, doc, PlanEffectHandoff, fmt.Sprintf("Todo completed successfully, now starting %q with description: %q", plan[j].Title, plan[j].Description), nil
			}
		}
		return plan, doc, PlanEffectNone, "All todos completed successfully", nil
	}
}

func editPlanChange(args editTodosArgs) planChange {
	revised := strings.TrimSpace(args.Plan)
	return func(plan []Todo, doc string) ([]Todo, string, PlanEffect, string, error) {
		if plan == nil {
			return nil, "", PlanEffectNone, "", errors.New("no plan exists yet; call create_plan first")
		}
		if revised != "" && revised == strings.TrimSpace(doc) {
			return nil, "", PlanEffectNone, "", errors.New("plan document is unchanged; omit plan or provide a revised full plan")
		}
		for _, todo := range args.ToAdd {
			if todo.Order < 0 || todo.Order > len(plan) {
				return nil, "", PlanEffectNone, "", fmt.Errorf("order %d is out of bounds (plan has %d items)", todo.Order, len(plan))
			}
			if todo.Todo.Status == "" {
				todo.Todo.Status = TodoStatusPending
			}
			plan = slices.Insert(plan, todo.Order, todo.Todo)
		}
		for _, title := range args.ToDelete {
			i := slices.IndexFunc(plan, func(t Todo) bool { return t.Title == title })
			if i < 0 {
				return nil, "", PlanEffectNone, "", fmt.Errorf("todo %q not found in plan", title)
			}
			if plan[i].Status == TodoStatusCompleted {
				return nil, "", PlanEffectNone, "", fmt.Errorf("cannot delete completed todo: %q", title)
			}
			plan = slices.Delete(plan, i, i+1)
		}
		if revised == "" {
			return plan, doc, PlanEffectNone, "Plan edited successfully", nil
		}
		return plan, args.Plan, PlanEffectHandoff, "Plan edited successfully", nil
	}
}

// specialistList is the specialists, in name order, as the system prompt
// lists them.
func specialistList(specs []HostedSpecialist) string {
	var b strings.Builder
	for _, spec := range slices.SortedFunc(slices.Values(specs), func(x, y HostedSpecialist) int { return strings.Compare(x.Name, y.Name) }) {
		if spec.Description != "" {
			fmt.Fprintf(&b, " - %s: %s\n", spec.Name, spec.Description)
		} else {
			fmt.Fprintf(&b, " - %s\n", spec.Name)
		}
	}
	return b.String()
}

type spawnSpecialistArgs struct {
	TaskDescriptionAndContext string `json:"task_description_and_context"`
	Specialist                string `json:"specialist"`
	Block                     *bool  `json:"block"`
	Fork                      bool   `json:"fork"`
}

func spawnTool(d builtins.Data) *Tool {
	return builtin(d, "spawn_specialist", func(_ context.Context, args spawnSpecialistArgs, cc *CallContext) (string, error) {
		wait := args.Block == nil || *args.Block
		job, err := cc.Spawn(Spawn{Specialist: args.Specialist, Task: args.TaskDescriptionAndContext, Block: wait, Fork: args.Fork})
		if err != nil || wait {
			return "", err
		}
		return fmt.Sprintf("Specialist %s started (name=%s). The result arrives as a later message. Use list_children to inspect, or cancel_child to stop it.", job.ID, job.Name), nil
	})
}

func listChildrenTool(d builtins.Data) *Tool {
	return builtin(d, "list_children", func(_ context.Context, _ struct{}, cc *CallContext) (string, error) {
		running := cc.Children()
		if len(running) == 0 {
			return "No jobs.", nil
		}
		var b strings.Builder
		b.WriteString("Running jobs:\n")
		for _, j := range running {
			fmt.Fprintf(&b, "- id=%s name=%s\n", j.ID, j.Name)
		}
		b.WriteString("Results arrive as later messages. Use cancel_child to stop a job.")
		return b.String(), nil
	})
}

func cancelChildTool(d builtins.Data) *Tool {
	return builtin(d, "cancel_child", func(_ context.Context, args struct {
		ChildID string `json:"child_id"`
	}, cc *CallContext) (string, error) {
		if err := cc.CancelChild(args.ChildID); err != nil {
			return "", err
		}
		return fmt.Sprintf("Job %s cancelled and removed.", args.ChildID), nil
	})
}

// runCommandTool is run_command: the model's bash script runs on the
// session's sandbox worker (sandbox.run), as one side effect that never
// runs again on its own, since its script may have written to the
// workspace: a call that runs again after a crash gets the logged output
// back. A script that hit a folder whose credentials lapsed ends the call
// with a *credential.Expired naming them, and its session waits until the
// host renews them. It asks no permission itself: a host that wants one
// disables it and defines its own.
func runCommandTool(d builtins.Data) *Tool {
	t := builtin(d, "run_command", func(_ context.Context, args struct {
		Command string `json:"command"`
	}, cc *CallContext) (string, error) {
		command := strings.TrimSpace(args.Command)
		if command == "" {
			return "", Correctionf(ErrInvalid, "command is required. Pass a bash script, for example ls work")
		}
		cc.EmitUpdate("Running " + command)
		out, err := SideEffect(cc, "run", Retry{RetryOn: []ErrorKind{}}, func(ctx context.Context, _ Attempt) (ScriptOutput, error) {
			return cc.RunScript(ctx, command)
		})
		if err != nil {
			return "", err
		}
		stdout := out.Stdout
		if stdout != "" && !strings.HasSuffix(stdout, "\n") {
			stdout += "\n"
		}
		return fmt.Sprintf("exit=%d truncated=%v\n--- stdout ---\n%s--- stderr ---\n%s", out.Exit, out.Truncated, stdout, out.Stderr), nil
	})
	t.sandbox = true
	return t
}

// readSkillTool is read_skill, which reads a skill of the catalog from p.
func readSkillTool(d builtins.Data, p skills.Provider) *Tool {
	return builtin(d, "read_skill", func(ctx context.Context, args struct {
		Name string `json:"name"`
	}, _ *CallContext) (string, error) {
		skill, err := p.Read(ctx, args.Name)
		return skill.Instructions, err
	})
}
