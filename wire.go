package tacklr

import (
	"slices"
	"time"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
)

// accesses are the names of the tool accesses on the agent host link.
var accesses = []struct {
	name string
	a    ToolAccess
}{{agenthost.AccessRead, ToolReadAccess}, {agenthost.AccessWrite, ToolWriteAccess}, {agenthost.AccessExecute, ToolExecuteAccess}}

// accessOf is the access names grant.
func accessOf(names []string) ToolAccess {
	var a ToolAccess
	for _, access := range accesses {
		if slices.Contains(names, access.name) {
			a |= access.a
		}
	}
	return a
}

// accessNames are the names of the accesses a grants.
func accessNames(a ToolAccess) []string {
	names := []string{}
	for _, access := range accesses {
		if a&access.a != 0 {
			names = append(names, access.name)
		}
	}
	return names
}

// wirePlan is p as the agent host link carries it.
func wirePlan(p Plan) agenthost.Plan {
	w := agenthost.Plan{Todos: make([]agenthost.Todo, len(p.Todos)), Document: p.Document}
	for i, t := range p.Todos {
		w.Todos[i] = agenthost.Todo{Title: t.Title, Status: string(t.Status), Description: t.Description}
	}
	return w
}

// planOf is the Plan w carries.
func planOf(w agenthost.Plan) Plan {
	return Plan{Todos: todosOf(w.Todos), Document: w.Document}
}

// todosOf are the todos w carries.
func todosOf(w []agenthost.Todo) []Todo {
	var todos []Todo
	for _, t := range w {
		todos = append(todos, Todo{Title: t.Title, Status: TodoStatus(t.Status), Description: t.Description})
	}
	return todos
}

// wireMiddleware says whether any of mws has a Before, and any an After.
func wireMiddleware(mws []Middleware) agenthost.Middleware {
	var w agenthost.Middleware
	for _, m := range mws {
		w.Before, w.After = w.Before || m.Before != nil, w.After || m.After != nil
	}
	return w
}

// wireTool is t's definition as the agent host link carries it.
func wireTool(t *Tool) agenthost.Tool {
	return agenthost.Tool{
		Name: t.name, Namespace: t.namespace, Title: t.displayName, Description: t.description,
		Category: string(t.category), Access: accessNames(t.access), TimeoutMS: int(t.timeout / time.Millisecond),
		Parallel: !t.alone, Strict: t.strict, Schema: t.parameters, Middleware: wireMiddleware(t.middleware), Sandbox: t.sandbox,
	}
}

// wireRetry is r as the agent host link carries it.
func wireRetry(r Retry) agenthost.Retry {
	ms := func(d time.Duration) int { return int(d / time.Millisecond) }
	return agenthost.Retry{
		Attempts: r.Attempts, BackoffMS: ms(r.Backoff), MaxBackoffMS: ms(r.MaxBackoff), TimeoutMS: ms(r.Timeout),
		RetryOn: r.RetryOn, FailOn: r.FailOn,
	}
}
