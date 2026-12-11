package tacklr

import (
	"slices"
	"time"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
)

// The names of the tool permissions on the agent host link.
var permissions = []struct {
	name string
	p    ToolPermission
}{{agenthost.AccessRead, ReadPermission}, {agenthost.AccessWrite, WritePermission}, {agenthost.AccessExecute, ExecutePermission}}

// accessOf is the access names grant.
func accessOf(names []string) ToolAccess {
	var a ToolAccess
	for _, p := range permissions {
		if slices.Contains(names, p.name) {
			a |= ToolAccess(p.p)
		}
	}
	return a
}

// accessNames are the names of the permissions a grants.
func accessNames(a ToolAccess) []string {
	names := []string{}
	for _, p := range permissions {
		if a.Allows(p.p) {
			names = append(names, p.name)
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
