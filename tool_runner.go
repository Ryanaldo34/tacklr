package tacklr

import (
	"context"
	"slices"
)

// ToolInvocation is one tool call in the interceptor chain.
type ToolInvocation struct {
	Tool        *Tool
	ArgsJSON    string
	CallContext *CallContext
}

// ToolCallFunc is the next interceptor step or the final tool invoke. It
// returns the call's outcome: the model-visible output and its window
// effect.
type ToolCallFunc func(ctx context.Context, inv ToolInvocation) (ToolOutcome, error)

// ToolInterceptor wraps a tool call. Call next to continue, or return early
// to short-circuit. An interceptor may change the outcome next returns: its
// Output replaces what the model sees, and its Effect changes the window
// when the call's round commits. Host interceptors on AgentOptions wrap
// outside the built-in planning lock and OnCall middleware; they never
// replace that chain.
type ToolInterceptor func(ctx context.Context, inv ToolInvocation, next ToolCallFunc) (ToolOutcome, error)

type toolRunner struct {
	interceptors []ToolInterceptor
}

func newToolRunner(interceptors ...ToolInterceptor) *toolRunner {
	return &toolRunner{interceptors: interceptors}
}

// Run runs the interceptor chain and the tool.
func (r *toolRunner) Run(ctx context.Context, inv ToolInvocation) (ToolOutcome, error) {
	next := ToolCallFunc(func(ctx context.Context, inv ToolInvocation) (ToolOutcome, error) {
		return inv.Tool.invoke(ctx, inv.ArgsJSON, inv.CallContext)
	})
	for i := len(r.interceptors) - 1; i >= 0; i-- {
		interceptor, inner := r.interceptors[i], next
		next = func(ctx context.Context, inv ToolInvocation) (ToolOutcome, error) {
			return interceptor(ctx, inv, inner)
		}
	}
	return next(ctx, inv)
}

// ToolPermissionOnCall parks a tool_permission interrupt before the handler.
// The permission store's allow-always and reject-always answer it without a
// park.
func ToolPermissionOnCall(inv ToolInvocation) Interrupt {
	name := inv.Tool.QualifiedName()
	return &ToolPermissionInterrupt{
		ToolName: name,
		Title:    ResolveToolTitle(inv.Tool.displayName, name, inv.ArgsJSON),
		Options:  DefaultPermissionOptions(),
	}
}

// onCall runs the tool's OnCall checks in order, before the handler: each
// asks the user, unless the check is a permission prompt the user's
// always-answer or the host's AllowTools already answers. A denied
// permission ends the call for the model to correct.
func (a *Harness) onCall(ctx context.Context, inv ToolInvocation, next ToolCallFunc) (ToolOutcome, error) {
	cc := inv.CallContext
	for _, ctor := range inv.Tool.onCall {
		intr := ctor(inv)
		if intr == nil {
			continue
		}
		perm, isPerm := intr.(*ToolPermissionInterrupt)
		decided := permNone
		if isPerm {
			decided = cc.view().permissions[perm.ToolName]
			if decided == permNone && slices.Contains(a.opts.AllowTools, perm.ToolName) {
				decided = permAllowAlways
			}
		}
		switch decided {
		case permAllowAlways:
			continue
		case permNone:
			if err := cc.ask(intr); err != nil {
				return ToolOutcome{}, err
			}
			if !isPerm {
				continue
			}
			cc.remember(perm)
			if perm.Allowed {
				continue
			}
		}
		return ToolOutcome{}, Correctionf(ErrToolPermissionDenied, "%s was rejected by the user. Do not retry this tool unless the task can proceed another way", inv.Tool.QualifiedName())
	}
	return next(ctx, inv)
}
