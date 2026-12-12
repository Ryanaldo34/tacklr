package tacklr

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/skills"
)

// builtinsJSON is the built-in tools' definitions, the language-neutral
// data of every SDK: the groups an SDK turns on, each tool's definition,
// and the system prompt sections.
//
//go:embed builtins.json
var builtinsJSON []byte

// builtinData is builtins.json. Order is the order of a system prompt's
// sections.
type builtinData struct {
	Groups   map[string]builtinGroup   `json:"groups"`
	Tools    map[string]agenthost.Tool `json:"tools"`
	Sections map[string]builtinSection `json:"sections"`
	Order    []string                  `json:"order"`
}

// builtinGroup is a set of built-in tools turned on together, and the
// prompt sections that come with them. Requires names the agent host config
// the group needs: manifest fields (knowledge, graph, sandbox, specialists,
// write_kinds) or SDK-only config (exa, skills); ToolRequires names what
// one tool of it needs besides. PlanLock is whether the group's tools lock
// write tools until a plan exists.
type builtinGroup struct {
	Requires     []string            `json:"requires,omitempty"`
	Tools        []string            `json:"tools"`
	Sections     []string            `json:"sections,omitempty"`
	PlanLock     bool                `json:"plan_lock,omitempty"`
	ToolRequires map[string][]string `json:"tool_requires,omitempty"`
}

// builtinSection is a system prompt section. Its text holds slots:
// {group}, filled with With[group] when the group is on and else empty,
// and {Value}, filled with the value the SDK gives for it. A section with
// a Value is left out when that value is empty.
type builtinSection struct {
	Text  string            `json:"text"`
	With  map[string]string `json:"with,omitempty"`
	Value string            `json:"value,omitempty"`
}

// loadBuiltins decodes builtins.json. The file is embedded, and this
// package's tests decode it strictly.
func loadBuiltins() builtinData {
	var d builtinData
	_ = json.Unmarshal(builtinsJSON, &d)
	return d
}

// prompt is the system prompt sections of an agent whose groups on are on,
// with values for the sections' value slots, in Order. A section of a
// group that is off is left out.
func (d builtinData) prompt(on map[string]bool, values map[string]string) []agenthost.Section {
	owner := map[string]string{}
	for name, g := range d.Groups {
		for _, s := range g.Sections {
			owner[s] = name
		}
	}
	var sections []agenthost.Section
	for _, name := range d.Order {
		s := d.Sections[name]
		if g, ok := owner[name]; ok && !on[g] || s.Value != "" && values[s.Value] == "" {
			continue
		}
		text := s.Text
		for g, with := range s.With {
			if !on[g] {
				with = ""
			}
			text = strings.ReplaceAll(text, "{"+g+"}", with)
		}
		if s.Value != "" {
			text = strings.ReplaceAll(text, "{"+s.Value+"}", values[s.Value])
		}
		sections = append(sections, agenthost.Section{Name: name, Text: text})
	}
	return sections
}

// The statuses of a todo of the plan.
const (
	TodoStatusPending    = agenthost.TodoPending
	TodoStatusCompleted  = agenthost.TodoCompleted
	TodoStatusInProgress = agenthost.TodoInProgress
)

// Todo is one item of the session's plan.
type Todo = agenthost.Todo

// builtin is the built-in tool name of d, as d defines it, whose calls run
// run on their arguments decoded as an A.
func builtin[A any](d builtinData, name string, run func(ctx context.Context, args A, cc *CallContext) (string, error)) *Tool {
	t := &Tool{def: d.Tools[name]}
	t.def.Name = name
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
func (b AgentHost) builtinTools(d builtinData, catalog []skills.Summary) map[string]*Tool {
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
func sessionBuiltins(d builtinData, tools map[string]*Tool, specialists, disabled []string) ([]string, map[string]bool) {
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
func askUserTool(d builtinData) *Tool {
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

func createPlanTool(d builtinData) *Tool {
	return builtin(d, "create_plan", func(_ context.Context, args createTodosArgs, cc *CallContext) (string, error) {
		return changePlan(cc, args, createPlan)
	})
}

func listPlanTool(d builtinData) *Tool {
	return builtin(d, "list_plan", func(_ context.Context, _ struct{}, cc *CallContext) (string, error) {
		plan := cc.Plan().Todos
		if len(plan) == 0 {
			return "", errors.New("no plan exists yet; call create_plan first")
		}
		return agenthost.FormatPlan(plan), nil
	})
}

func completeTodoTool(d builtinData) *Tool {
	return builtin(d, "complete_todo", func(_ context.Context, args completeTodoArgs, cc *CallContext) (string, error) {
		return changePlan(cc, args, completeTodo)
	})
}

func editPlanTool(d builtinData) *Tool {
	return builtin(d, "edit_plan", func(_ context.Context, args editTodosArgs, cc *CallContext) (string, error) {
		return changePlan(cc, args, editPlan)
	})
}

// changePlan applies change, a plan tool's, with args to the plan cc's
// call sees, and leaves the plan it makes, with the window effect it asks
// for (SetPlan). Its output is the tool's.
func changePlan[A any](cc *CallContext, args A, change func(A, Plan) (Plan, PlanEffect, string, error)) (string, error) {
	p, effect, out, err := change(args, cc.Plan())
	if err != nil {
		return "", err
	}
	return out, cc.SetPlan(p, effect)
}

// createPlan is the plan create_plan makes in place of p, which must have
// no todos, the window effect it asks for (SetPlan), and its output: the
// first todo not completed is in progress, and the others with no status
// pending.
func createPlan(args createTodosArgs, p Plan) (Plan, PlanEffect, string, error) {
	switch {
	case strings.TrimSpace(args.Plan) == "":
		return Plan{}, PlanEffectNone, "", errors.New("plan document text is required")
	case len(args.Todos) == 0:
		return Plan{}, PlanEffectNone, "", errors.New("plan must include at least one todo")
	case len(p.Todos) > 0:
		return Plan{}, PlanEffectNone, "", fmt.Errorf("an active plan already exists (%d todos); use edit_plan to modify it or complete_todo to progress — do not call create_plan again", len(p.Todos))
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
	return Plan{Todos: todos, Document: args.Plan}, PlanEffectInstall, "Plan created successfully", nil
}

// completeTodo is p once complete_todo completed its todo and started the
// next open one, the window effect it asks for (SetPlan), and its output.
func completeTodo(args completeTodoArgs, p Plan) (Plan, PlanEffect, string, error) {
	plan := slices.Clone(p.Todos)
	i := slices.IndexFunc(plan, func(t Todo) bool { return t.Title == args.Title })
	switch {
	case i < 0:
		return Plan{}, PlanEffectNone, "", fmt.Errorf("todo %q not found in plan; call list_plan and use an exact title", args.Title)
	case plan[i].Status == TodoStatusCompleted:
		return Plan{}, PlanEffectNone, "", fmt.Errorf("todo %q is already completed; call list_plan and pick a pending title", args.Title)
	}
	plan[i].Status = TodoStatusCompleted
	for j := i + 1; j < len(plan); j++ {
		if plan[j].Status != TodoStatusCompleted {
			plan[j].Status = TodoStatusInProgress
			return Plan{Todos: plan, Document: p.Document}, PlanEffectHandoff, fmt.Sprintf("Todo completed successfully, now starting %q with description: %q", plan[j].Title, plan[j].Description), nil
		}
	}
	return Plan{Todos: plan, Document: p.Document}, PlanEffectNone, "All todos completed successfully", nil
}

// editPlan is p once edit_plan added and deleted its todos and revised its
// document, the window effect it asks for (SetPlan), and its output.
func editPlan(args editTodosArgs, p Plan) (Plan, PlanEffect, string, error) {
	revised := strings.TrimSpace(args.Plan)
	switch {
	case p.Todos == nil:
		return Plan{}, PlanEffectNone, "", errors.New("no plan exists yet; call create_plan first")
	case revised != "" && revised == strings.TrimSpace(p.Document):
		return Plan{}, PlanEffectNone, "", errors.New("plan document is unchanged; omit plan or provide a revised full plan")
	}
	plan := slices.Clone(p.Todos)
	for _, todo := range args.ToAdd {
		if todo.Order < 0 || todo.Order > len(plan) {
			return Plan{}, PlanEffectNone, "", fmt.Errorf("order %d is out of bounds (plan has %d items)", todo.Order, len(plan))
		}
		if todo.Todo.Status == "" {
			todo.Todo.Status = TodoStatusPending
		}
		plan = slices.Insert(plan, todo.Order, todo.Todo)
	}
	for _, title := range args.ToDelete {
		i := slices.IndexFunc(plan, func(t Todo) bool { return t.Title == title })
		switch {
		case i < 0:
			return Plan{}, PlanEffectNone, "", fmt.Errorf("todo %q not found in plan", title)
		case plan[i].Status == TodoStatusCompleted:
			return Plan{}, PlanEffectNone, "", fmt.Errorf("cannot delete completed todo: %q", title)
		}
		plan = slices.Delete(plan, i, i+1)
	}
	if revised == "" {
		return Plan{Todos: plan, Document: p.Document}, PlanEffectNone, "Plan edited successfully", nil
	}
	return Plan{Todos: plan, Document: args.Plan}, PlanEffectHandoff, "Plan edited successfully", nil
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

func spawnTool(d builtinData) *Tool {
	return builtin(d, "spawn_specialist", func(_ context.Context, args spawnSpecialistArgs, cc *CallContext) (string, error) {
		wait := args.Block == nil || *args.Block
		job, err := cc.Spawn(Spawn{Specialist: args.Specialist, Task: args.TaskDescriptionAndContext, Block: wait, Fork: args.Fork})
		if err != nil || wait {
			return "", err
		}
		return fmt.Sprintf("Specialist %s started (name=%s). The result arrives as a later message. Use list_children to inspect, or cancel_child to stop it.", job.ID, job.Name), nil
	})
}

func listChildrenTool(d builtinData) *Tool {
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

func cancelChildTool(d builtinData) *Tool {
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
// app renews them. It asks no permission itself: a host that wants one
// disables it and defines its own.
func runCommandTool(d builtinData) *Tool {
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
	t.def.Sandbox = true
	return t
}

// readSkillTool is read_skill, which reads a skill of the catalog from p.
func readSkillTool(d builtinData, p skills.Provider) *Tool {
	return builtin(d, "read_skill", func(ctx context.Context, args struct {
		Name string `json:"name"`
	}, _ *CallContext) (string, error) {
		skill, err := p.Read(ctx, args.Name)
		return skill.Instructions, err
	})
}
