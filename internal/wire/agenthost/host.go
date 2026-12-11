package agenthost

import (
	"time"

	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// The frame types of a host stream: the engine sends one host hook
// request once the agent host attached, the agent host answers it with a
// result or an error, and the stream ends. A credentials hook answers
// Credential, scope ScopeOf and authorize Decision; an error of kind
// auth_expired from a credentials hook is a user who has no credential, or
// must reconnect.
const (
	TypeCredentialsGet     = "credentials.get"
	TypeCredentialsRefresh = "credentials.refresh"
	TypeScope              = "scope"
	TypeAuthorize          = "authorize"
)

// CredentialsGet is the body of credentials.get: the credential Name of
// the user of the session tree whose root is Root.
type CredentialsGet struct {
	Root string `json:"root"`
	Name string `json:"name"`
}

// CredentialsRefresh is the body of credentials.refresh: a new credential
// for Stale, of the user of the session tree whose root is Root, which a
// source refused or which expires soon.
type CredentialsRefresh struct {
	Root  string     `json:"root"`
	Stale Credential `json:"stale"`
}

// Credential is one access token of a user: the result of credentials.get
// and credentials.refresh.
type Credential struct {
	Name      string    `json:"name"`
	Provider  string    `json:"provider,omitempty"`
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expires_at,omitzero"`
}

// ScopeRequest is the body of scope: the session whose knowledge scope the
// engine asks for, the root of its tree, its agent and its specialist.
type ScopeRequest struct {
	Session    string `json:"session"`
	Root       string `json:"root"`
	Agent      string `json:"agent"`
	Specialist string `json:"specialist,omitempty"`
}

// ScopeOf is the result of scope: the namespace and principals that are
// the ceiling of the session's knowledge.
type ScopeOf struct {
	Namespace  knowledge.Namespace `json:"namespace"`
	Principals []string            `json:"principals,omitempty"`
}

// Authorize is the body of authorize: whether the caller of the engine's
// host API may take Action on the session of the tree whose root is Root,
// or, for an ingest, keep a file in the knowledge namespace narrowed by
// Namespace.
type Authorize struct {
	Caller    Caller              `json:"caller"`
	Action    string              `json:"action"`
	Session   string              `json:"session,omitempty"`
	Root      string              `json:"root,omitempty"`
	Namespace knowledge.Namespace `json:"namespace,omitempty"`
}

// Caller is who calls the engine's host API: the subject of its verified
// identity, and its claims.
type Caller struct {
	Subject string         `json:"subject"`
	Claims  map[string]any `json:"claims,omitempty"`
}

// Decision is the result of authorize: allowed, or denied with a reason.
type Decision struct {
	Allow  bool   `json:"allow"`
	Reason string `json:"reason,omitempty"`
}
