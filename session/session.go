package session

import "github.com/ryanaldo34/tacklr/telemetry"

// Wake kinds of a session's mailbox. A prompt or resume is also the turn-span kind.
const (
	WakePrompt = "prompt"
	WakeResume = "resume"
	WakeCancel = "cancel"
	WakeClose  = "close"
	// WakeJob is a job's end: its result.
	WakeJob = "job"
)

// Wake is one mailbox event. Job is set when Kind is WakeJob.
type Wake struct {
	Kind   string
	Prompt Prompt
	Resume Resume
	Job    JobEnd
	// Trace is the trace context of the request that sent the wake (the
	// client's span), so the turn it starts or resumes is part of that
	// request's trace. A session.Client sets it from its context.
	Trace telemetry.Carrier `json:",omitempty"`
}

// JobEnd is how a job ended: its result, from the job itself.
type JobEnd struct {
	ID     ID
	Result JobResult
}
