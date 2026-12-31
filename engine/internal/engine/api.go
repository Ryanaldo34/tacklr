package engine

import (
	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// wakeKind is the kind of a wake of a session's mailbox. A prompt or
// resume is also the kind of the turn's span.
type wakeKind string

const (
	wakePrompt wakeKind = "prompt"
	wakeResume wakeKind = "resume"
	// wakeInterrupt is the user's interrupt (Engine.Interrupt).
	wakeInterrupt wakeKind = "interrupt"
	wakeClose     wakeKind = "close"
	// wakeJob is a job's or a specialist's end: its result.
	wakeJob wakeKind = "job"
	// wakeRenewed is the host's word that it renewed credentials
	// (Engine.Renewed).
	wakeRenewed wakeKind = "renewed"
	// wakeLapsed is a job whose credentials lapsed: it waits for them.
	wakeLapsed wakeKind = "lapsed"
)

// wake is one mailbox event. Command names a prompt, resume or interrupt
// a host sent for good (Engine.Prompt). Interrupt is set when Kind is
// wakeInterrupt; Job is set when it is wakeJob, and names the job when it
// is wakeLapsed, with Expired; Renewed is set when it is wakeRenewed.
// Trace is the trace context of the request that sent it (the client's
// span), so the turn it starts or resumes is part of that request's
// trace.
type wake struct {
	Kind      wakeKind          `json:"kind"`
	Command   string            `json:"command,omitempty"`
	Prompt    session.Prompt    `json:"prompt,omitzero"`
	Resume    session.Resume    `json:"resume,omitzero"`
	Interrupt session.Interrupt `json:"interrupt,omitzero"`
	Job       jobEnd            `json:"job,omitzero"`
	Renewed   []string          `json:"renewed,omitempty"`
	Expired   *fault.Expired    `json:"expired,omitempty"`
	Trace     telemetry.Carrier `json:"trace,omitempty"`
}

// interrupts reports whether w interrupts the running turn: the step that
// runs stops at once (errInterrupted), and the session takes it.
// An interrupt, a close and a prompt sent with Interrupt do; any other
// wake waits for the next take.
func (w wake) interrupts() bool {
	return w.Kind == wakeInterrupt || w.Kind == wakeClose || w.Kind == wakePrompt && w.Prompt.Interrupt
}

// stopsJobs reports whether w stops the session's jobs and specialists:
// a close, and an interrupt or a prompt sent with StopJobs.
func (w wake) stopsJobs() bool {
	return w.Kind == wakeClose || w.Interrupt.StopJobs || w.Prompt.StopJobs
}

// identity is who a session is and what it mounts. Its mounts hold no
// credentials: the host's Credentials gives them.
type identity struct {
	// Agent is the agent host's agent the session's tree runs, by name.
	Agent string `json:"agent,omitempty"`
	// Specialist is the agent host's specialist the session runs; empty
	// runs the agent.
	Specialist string `json:"specialist,omitempty"`
	// Parent is the session the session is a child of: it closes with it.
	Parent session.ID `json:"parent,omitempty"`
	// Mounts are the folders the session mounts on each step, one per
	// alias (mount.Binding.Alias).
	Mounts []mount.Binding `json:"mounts,omitempty"`
	// Task says the session is a specialist a call started: it runs its
	// first prompt, its task, then ends, and its parent gets how it ended.
	Task bool `json:"task,omitempty"`
}
