package tacklr

import (
	"time"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
)

// accesses are the names of the tool accesses on the agent host link.
var accesses = []struct {
	name string
	a    ToolAccess
}{{agenthost.AccessRead, ToolReadAccess}, {agenthost.AccessWrite, ToolWriteAccess}, {agenthost.AccessExecute, ToolExecuteAccess}}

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

// wireMiddleware says whether any of mws has a Before, and any an After.
func wireMiddleware(mws []Middleware) agenthost.Middleware {
	var w agenthost.Middleware
	for _, m := range mws {
		w.Before, w.After = w.Before || m.Before != nil, w.After || m.After != nil
	}
	return w
}

// wireRetry is r as the agent host link carries it.
func wireRetry(r Retry) agenthost.Retry {
	ms := func(d time.Duration) int { return int(d / time.Millisecond) }
	return agenthost.Retry{
		Attempts: r.Attempts, BackoffMS: ms(r.Backoff), MaxBackoffMS: ms(r.MaxBackoff), TimeoutMS: ms(r.Timeout),
		RetryOn: r.RetryOn, FailOn: r.FailOn,
	}
}
