package brain

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

const (
	// SessionTailName is the namespace attribute that names the session a
	// saved window belongs to. Only a scope whose SessionID names it reads
	// what is saved under it (Scope.CanRead), and tool callers cannot set it.
	SessionTailName = "session"
	// KindSessionWindow is the kind of one saved context window, a record
	// whose parts are its messages.
	KindSessionWindow = "SessionWindow"
	// KindSessionMessage is the kind of one saved context message.
	KindSessionMessage = "SessionMessage"
)

// SessionMessage is one exact message saved from a context window. Body is
// the message JSON. SearchText is its visible text, which search matches.
type SessionMessage struct {
	Role       string
	Body       []byte
	SearchText string
}

// ForSession is the host namespace with the session id as the last attribute.
func (host Namespace) ForSession(sessionID string) Namespace {
	return append(host.Clone(), Attr{Name: SessionTailName, Value: sessionID})
}

// session is the value of n's SessionTailName attr.
func (n Namespace) session() (string, bool) {
	for _, a := range n {
		if a.Name == SessionTailName {
			return a.Value, true
		}
	}
	return "", false
}

// SaveSessionMessages saves one context window of sessionID under
// host.ForSession(sessionID): a KindSessionWindow record whose id comes from
// generationKey, with one KindSessionMessage part per message, in order. A
// part's title is its role, its summary the SearchText, and its content the
// exact Body. Only scopes whose
// SessionID is sessionID read the window, and their searches rank its
// messages. PurgeDeleted removes windows last saved before its cutoff, and
// Erase under the session's namespace removes the session's windows.
// Saving a generationKey again saves the same window. sessionID and
// generationKey are required, the window must not be empty, and each Body
// must be JSON when set (ErrInvalid otherwise). An embedding failure fails
// the save.
func (e *Engine) SaveSessionMessages(ctx context.Context, host Namespace, sessionID, generationKey string, messages []SessionMessage) error {
	if err := checkScope(ctx, host); err != nil {
		return err
	}
	sessionID, generationKey = strings.TrimSpace(sessionID), strings.TrimSpace(generationKey)
	switch {
	case sessionID == "":
		return fmt.Errorf("%w: session id is required", ErrInvalid)
	case generationKey == "":
		return fmt.Errorf("%w: generation key is required", ErrInvalid)
	case len(messages) == 0:
		return fmt.Errorf("%w: window is empty", ErrInvalid)
	}
	for i, msg := range messages {
		if len(msg.Body) > 0 && !json.Valid(msg.Body) {
			return fmt.Errorf("%w: message %d body is not JSON", ErrInvalid, i)
		}
	}
	scope := Scope{Namespace: host.ForSession(sessionID), SessionID: sessionID}
	now := e.cfg.Now()
	window := Object{
		ID: uuid.NewSHA1(uuid.NameSpaceOID, []byte(scope.Namespace.Key()+generationKey)), Kind: KindSessionWindow,
		Namespace: scope.Namespace, CreatedAt: now, UpdatedAt: now,
	}
	parts := func(yield func(Indexed, error) bool) {
		for i, msg := range messages {
			part := Object{
				ID: uuid.NewSHA1(window.ID, []byte(strconv.Itoa(i))), Kind: KindSessionMessage, Title: msg.Role, Summary: strings.TrimSpace(msg.SearchText), Content: string(msg.Body),
				ParentID: &window.ID, Position: new(i), Namespace: window.Namespace, CreatedAt: now, UpdatedAt: now,
			}
			if !yield(Indexed{Object: part, Text: strings.TrimSpace(msg.SearchText)}, nil) {
				return
			}
		}
	}
	if _, err := e.store.PutTree(ctx, scope, Indexed{Object: window}, parts); err != nil {
		return err
	}
	return e.record(ctx, scope, AuditEvent{Op: AuditSessionSave, ObjectIDs: []uuid.UUID{window.ID}, Count: len(messages)})
}

// allowsSessionMessages reports whether a search with f also ranks the
// session's messages: f is empty or names only their kind.
func (f Filter) allowsSessionMessages() bool {
	if f.Title.set() || !f.unbounded() || len(f.Props) > 0 {
		return false
	}
	if f.Kind.Eq != "" && f.Kind.Eq != KindSessionMessage {
		return false
	}
	return len(f.Kind.In) == 0 || slices.Contains(f.Kind.In, KindSessionMessage)
}
