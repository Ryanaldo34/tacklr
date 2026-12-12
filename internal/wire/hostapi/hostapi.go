// Package hostapi is the wire of the engine's host API, written by hand on
// both sides: the engine's HTTP and WebSocket surfaces and the Go SDK's
// Client.
//
// Over HTTP each command or read is one request at its path, with its
// part of a Command as the JSON body, and answers 200 with its result as
// JSON, or with an error status and the session.Rejection as JSON. A
// WebSocket at the session's socket path subscribes to the session after
// the seq of its after query: the engine
// sends a Message per event, and takes a Command for the session per
// message, answered by a done or rejected Message of the command's ID.
package hostapi

import (
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/session"
)

// The actions of the host API: the commands, the reads, a socket's
// subscription and a knowledge file's ingest.
const (
	ActionCreate    = "create"
	ActionPrompt    = "prompt"
	ActionResume    = "resume"
	ActionInterrupt = "interrupt"
	ActionClose     = "close"
	ActionDelete    = "delete"
	ActionRenewed   = "renewed"
	ActionStatus    = "status"
	ActionJobs      = "jobs"
	ActionHead      = "head"
	ActionEvents    = "events"
	ActionSubscribe = "subscribe"
	ActionIngest    = "ingest"
)

// Command is one command or read of the host API: its action, the session
// it names, and its input, by its action. ID names a socket's command in
// the Message that answers it, and a queued command for good: the session
// takes a queued prompt, resume or interrupt of an ID once.
type Command struct {
	ID        string            `json:"id,omitempty"`
	Action    string            `json:"action"`
	Session   session.ID        `json:"session,omitempty"`
	Create    session.Create    `json:"create,omitzero"`
	Prompt    session.Prompt    `json:"prompt,omitzero"`
	Resume    session.Resume    `json:"resume,omitzero"`
	Interrupt session.Interrupt `json:"interrupt,omitzero"`
	Renewed   Renewed           `json:"renewed,omitzero"`
	After     session.Seq       `json:"after,omitempty"`
	Limit     int               `json:"limit,omitempty"`
	File      knowledge.File    `json:"file,omitzero"`
}

// Renewed is the input of renewed: the names of the credentials the
// agent host's credentials hook holds new tokens for.
type Renewed struct {
	Names []string `json:"names"`
}

// Created is the result of create: the session's id.
type Created struct {
	ID session.ID `json:"id"`
}

// Job is one running child of a session, of the result of jobs and of
// the agent host's children hooks: a job a call queued, Name its key, or
// a specialist it started, Name the specialist's. A finished one leaves
// the list when its result arrives, and a specialist waiting for input
// still runs.
type Job struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// Head is the result of head: the seq of the session's last entry.
type Head struct {
	Head session.Seq `json:"head"`
}

// Ingested is the result of ingest: the id of the file's record.
type Ingested struct {
	ID string `json:"id"`
}

// The paths of the HTTP requests, by Go's http.ServeMux patterns, and the
// session's socket.
const (
	PathSession   = "/v1/sessions/{id}"
	PathPrompt    = PathSession + "/prompt"
	PathResume    = PathSession + "/resume"
	PathInterrupt = PathSession + "/interrupt"
	PathClose     = PathSession + "/close"
	PathRenewed   = PathSession + "/renewed"
	PathJobs      = PathSession + "/jobs"
	PathHead      = PathSession + "/head"
	PathEvents    = PathSession + "/events"
	PathSocket    = PathSession + "/socket"
	PathFiles     = "/v1/knowledge/files"
)

// The types of a socket's messages from the engine.
const (
	MessageEvent    = "event"
	MessageDone     = "done"
	MessageRejected = "rejected"
)

// Message is one message of a socket from the engine: an event of the
// session, or the answer to the command ID, done or rejected; a rejection
// with no ID is why the session's events end, before the socket closes.
type Message struct {
	Type      string             `json:"type"`
	ID        string             `json:"id,omitempty"`
	Event     *session.Event     `json:"event,omitempty"`
	Rejection *session.Rejection `json:"rejection,omitempty"`
}
