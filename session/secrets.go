package session

import (
	"context"
	"encoding/json"
	"fmt"
)

// Secrets is a session's credentials, which its log's entries never hold:
// Auth is its mounts' credentials, and MCP its MCP servers with their
// inline credentials (Env and Headers), as the last create or prompt that
// named servers sent them. The engine keeps them in memory where the
// session runs, and sealed in the session's record, written with the
// request that brought them. They hold only the session-scoped tokens a
// host passes on CreateSession, Prompt and Resume (an end user's Drive or
// Graph OAuth tokens); service-to-service credentials stay with the
// providers the host builds.
type Secrets struct {
	Auth AuthContext
	MCP  []MCPServer
}

// With is s with a newer request's credentials: its Auth when it has
// bindings, and its MCP servers when they are not nil.
func (s Secrets) With(newer Secrets) Secrets {
	if len(newer.Auth.Bindings) > 0 {
		s.Auth = newer.Auth
	}
	if newer.MCP != nil {
		s.MCP = newer.MCP
	}
	return s
}

// Seal is s sealed by sealer for session id: it opens only for id. It
// fails with the sealer's error.
func (s Secrets) Seal(ctx context.Context, sealer Sealer, id ID) ([]byte, error) {
	plain, _ := json.Marshal(s)
	sealed, err := sealer.Seal(ctx, plain, []byte(id))
	if err != nil {
		return nil, fmt.Errorf("secrets %q: seal: %w", id, err)
	}
	return sealed, nil
}

// OpenSecrets is the Secrets sealed for session id; no sealed bytes are
// none. It fails with the sealer's error, which bytes sealed for another
// session get, and for bytes that are not Secrets.
func OpenSecrets(ctx context.Context, sealer Sealer, id ID, sealed []byte) (Secrets, error) {
	var out Secrets
	if len(sealed) == 0 {
		return out, nil
	}
	plain, err := sealer.Open(ctx, sealed, []byte(id))
	if err != nil {
		return out, fmt.Errorf("secrets %q: open: %w", id, err)
	}
	if err := json.Unmarshal(plain, &out); err != nil {
		return Secrets{}, fmt.Errorf("secrets %q: %w", id, err)
	}
	return out, nil
}
