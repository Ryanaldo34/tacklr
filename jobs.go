package tacklr

// Job is one running child of the current session: a job a call queued
// (CallContext.Queue), Name its key, or a specialist it started, Name the
// specialist's. A finished one leaves the list when its result arrives,
// and a specialist waiting for input still runs.
type Job struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// JobStart is a specialist a tool call asks the runtime to start: the
// specialist Name on Task, with Fork from a copy of the session's context
// window and user state. The runtime starts and cancels children from the
// call's outcome.
type JobStart struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Task string `json:"task"`
	Fork bool   `json:"fork,omitempty"`
}

// JobEnd is how a job or a specialist ended: its output, or with Failed,
// why it failed.
type JobEnd struct {
	Job
	Output string `json:"output"`
	Failed bool   `json:"failed,omitempty"`
}
