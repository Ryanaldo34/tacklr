package tacklr

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

type TodoStatus string

const (
	TodoStatusPending    TodoStatus = "pending"
	TodoStatusCompleted  TodoStatus = "completed"
	TodoStatusInProgress TodoStatus = "in_progress"
)

// Todo is one item of the session's plan.
type Todo struct {
	Title       string     `json:"title" desc:"Todo title. Must be unique in the list."`
	Status      TodoStatus `json:"status" desc:"pending, in_progress, or completed."`
	Description string     `json:"description" desc:"Objective, expected outcomes, and acceptance criteria."`
}

type createTodosArgs struct {
	Plan  string `json:"plan" desc:"Full plaintext project plan (CoS, POS, WBS, scope, requirements). Required."`
	Todos []Todo `json:"todos" desc:"Linear todo list derived from the plan. At least one item."`
}

type todoEdit struct {
	Todo  Todo `json:"todo" desc:"Todo to insert."`
	Order int  `json:"order" desc:"0-based insertion index (0..len(plan))."`
}

type editTodosArgs struct {
	ToDelete []string   `json:"toDelete" desc:"Titles of incomplete todos to remove."`
	ToAdd    []todoEdit `json:"toAdd" desc:"Todos to insert at the given order."`
	Plan     string     `json:"plan" desc:"Optional. Full revised plaintext project plan. Omit or empty to leave the plan document unchanged. Must differ from the current plan when provided."`
}

type completeTodoArgs struct {
	Title string `json:"title" desc:"Exact todo title as stored in the plan list."`
}

type askUserArgs struct {
	Question string   `json:"question" desc:"What to ask the user"`
	Choices  []string `json:"choices,omitempty" desc:"Optional distinct answers to offer. The user may answer in their own words instead."`
}

// askUserTool is ask_user: a call asks its user the question, and runs
// again with the answer, which is its result.
func askUserTool() *Tool {
	return NewTool(ToolConfig{
		Name:        "ask_user",
		DisplayName: "Ask: {question}",
		Description: "Ask the user a question and wait for the answer, when you need a decision or information only the user has before continuing. Offer choices when the answer is one of a few options; the user may still answer in their own words. Returns the user's choice or answer. Fails if the question is empty or a choice is empty or repeated.",
		Category:    message.ToolCategoryThink,
		Handler: func(_ context.Context, args askUserArgs, cc *CallContext) (string, error) {
			q := &session.QuestionAsk{Text: strings.TrimSpace(args.Question)}
			if q.Text == "" {
				return "", Correctionf(ErrInvalid, "question is required. Pass what to ask the user")
			}
			for _, c := range args.Choices {
				if c = strings.TrimSpace(c); c == "" || slices.Contains(q.Choices, c) {
					return "", Correctionf(ErrInvalid, "choice %q is empty or repeated. Pass distinct, non-empty choices", c)
				}
				q.Choices = append(q.Choices, c)
			}
			switch ans := cc.in.Answer; {
			case ans == nil:
				cc.mu.Lock()
				cc.out.Ask = &session.Ask{Question: q}
				cc.mu.Unlock()
				return "", nil
			case ans.Choice != nil:
				return fmt.Sprintf("The user chose %q", q.Choices[*ans.Choice]), nil
			default:
				return "The user answered: " + ans.Text, nil
			}
		},
	})
}

func newCreatePlanTool() *Tool {
	return NewTool(ToolConfig{
		Name:          "create_plan",
		DisplayName:   "Create Plan",
		Description:   "Install the project's plan and the linear todo list derived from it. Call once at the start of multi-step work. On success returns \"Plan created successfully\", installs the plan in context, marks the first incomplete todo in-progress, and unlocks write and command tools. Fails if a plan already exists, plan text is empty, or todos is empty.",
		Category:      message.ToolCategoryThink,
		AllowParallel: new(false),
		Handler: func(_ context.Context, args createTodosArgs, cc *CallContext) (string, error) {
			return cc.changePlan(createPlanChange(args))
		},
	})
}

func newListPlanTool() *Tool {
	return NewTool(ToolConfig{
		Name:        "list_plan",
		DisplayName: "List Plan",
		Description: "Return the active todo list exactly as stored: titles, statuses, and descriptions, in order. Call after a handoff or whenever titles or statuses are unclear so later plan edits match exactly. Returns the numbered list. Fails if no plan exists yet.",
		Category:    message.ToolCategoryRead,
		Handler: func(_ context.Context, cc *CallContext) (string, error) {
			plan := cc.view().Todos
			if len(plan) == 0 {
				return "", fmt.Errorf("no plan exists yet; call create_plan first")
			}
			return formatPlan(plan), nil
		},
	})
}

// formatPlan is plan as list_plan returns it: numbered, each todo with its
// status and description.
func formatPlan(plan []Todo) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Active plan (%d todos):\n", len(plan))
	for i, todo := range plan {
		fmt.Fprintf(&b, "%d. [%s] %s\n", i+1, todo.Status, todo.Title)
		if todo.Description != "" {
			fmt.Fprintf(&b, "   Description: %s\n", todo.Description)
		}
	}
	return strings.TrimRight(b.String(), "\n")
}

func newCompleteTodoTool() *Tool {
	return NewTool(ToolConfig{
		Name:          "complete_todo",
		DisplayName:   "Complete {title}",
		Description:   "Mark a todo completed when its acceptance criteria are met. Before closing a research or discovery todo, durable findings and indexed files should already be saved so later work can find them. If open todos remain, the next incomplete item is marked in-progress, a handoff is written into context, and the return names the todo now starting. If this was the last open todo, returns that all todos completed and leaves context intact so you can give the user-facing answer. Fails if no plan exists, the title is missing from the plan, or the todo is already completed. If the handoff cannot save the current window as session messages, the todo stays completed and the current window stays in place.",
		Category:      message.ToolCategoryEdit,
		AllowParallel: new(false),
		Handler: func(_ context.Context, args completeTodoArgs, cc *CallContext) (string, error) {
			return cc.changePlan(completeTodoChange(args))
		},
	})
}

func newEditPlanTool() *Tool {
	return NewTool(ToolConfig{
		Name:          "edit_plan",
		DisplayName:   "Edit Plan",
		Description:   "Change an existing plan's todos and, when needed, the plan document. On success returns \"Plan edited successfully\". If the plan document text changed, a handoff is written into context for remaining work. Fails if no plan exists, the plan document is unchanged, a delete title is missing, a completed todo is deleted, or order is out of bounds.",
		Category:      message.ToolCategoryEdit,
		AllowParallel: new(false),
		Handler: func(_ context.Context, args editTodosArgs, cc *CallContext) (string, error) {
			return cc.changePlan(editPlanChange(args))
		},
	})
}

// planChange maps the plan to the new plan, the window effect it asks
// for, and the tool's output.
type planChange func(todos []Todo, doc string) ([]Todo, string, windowEffect, string, error)

func createPlanChange(args createTodosArgs) planChange {
	return func(existing []Todo, _ string) ([]Todo, string, windowEffect, string, error) {
		if strings.TrimSpace(args.Plan) == "" {
			return nil, "", effectNone, "", fmt.Errorf("plan document text is required")
		}
		if len(args.Todos) == 0 {
			return nil, "", effectNone, "", fmt.Errorf("plan must include at least one todo")
		}
		if len(existing) > 0 {
			return nil, "", effectNone, "", fmt.Errorf("an active plan already exists (%d todos); use edit_plan to modify it or complete_todo to progress — do not call create_plan again", len(existing))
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
		return todos, args.Plan, effectInstallPlan, "Plan created successfully", nil
	}
}

func completeTodoChange(args completeTodoArgs) planChange {
	return func(plan []Todo, doc string) ([]Todo, string, windowEffect, string, error) {
		if plan == nil {
			return nil, "", effectNone, "", fmt.Errorf("no plan exists yet; call create_plan first")
		}
		i := slices.IndexFunc(plan, func(t Todo) bool { return t.Title == args.Title })
		if i < 0 {
			return nil, "", effectNone, "", fmt.Errorf("todo %q not found in plan; call list_plan and use an exact title", args.Title)
		}
		if plan[i].Status == TodoStatusCompleted {
			return nil, "", effectNone, "", fmt.Errorf("todo %q is already completed; call list_plan and pick a pending title", args.Title)
		}
		plan[i].Status = TodoStatusCompleted
		for j := i + 1; j < len(plan); j++ {
			if plan[j].Status != TodoStatusCompleted {
				plan[j].Status = TodoStatusInProgress
				return plan, doc, effectHandoff, fmt.Sprintf("Todo completed successfully, now starting %q with description: %q", plan[j].Title, plan[j].Description), nil
			}
		}
		return plan, doc, effectNone, "All todos completed successfully", nil
	}
}

func editPlanChange(args editTodosArgs) planChange {
	revised := strings.TrimSpace(args.Plan)
	return func(plan []Todo, doc string) ([]Todo, string, windowEffect, string, error) {
		if plan == nil {
			return nil, "", effectNone, "", fmt.Errorf("no plan exists yet; call create_plan first")
		}
		if revised != "" && revised == strings.TrimSpace(doc) {
			return nil, "", effectNone, "", fmt.Errorf("plan document is unchanged; omit plan or provide a revised full plan")
		}
		for _, todo := range args.ToAdd {
			if todo.Order < 0 || todo.Order > len(plan) {
				return nil, "", effectNone, "", fmt.Errorf("order %d is out of bounds (plan has %d items)", todo.Order, len(plan))
			}
			plan = slices.Insert(plan, todo.Order, todo.Todo)
		}
		for _, title := range args.ToDelete {
			i := slices.IndexFunc(plan, func(t Todo) bool { return t.Title == title })
			if i < 0 {
				return nil, "", effectNone, "", fmt.Errorf("todo %q not found in plan", title)
			}
			if plan[i].Status == TodoStatusCompleted {
				return nil, "", effectNone, "", fmt.Errorf("cannot delete completed todo: %q", title)
			}
			plan = slices.Delete(plan, i, i+1)
		}
		if revised == "" {
			return plan, doc, effectNone, "Plan edited successfully", nil
		}
		return plan, args.Plan, effectHandoff, "Plan edited successfully", nil
	}
}
