package session

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
)

// Secrets is a session's credentials, which its log never holds: Auth is
// its mounts' credentials, and MCP its MCP servers with their inline
// credentials (Env and Headers), as the last create or prompt that named
// servers sent them.
type Secrets struct {
	Auth AuthContext
	MCP  []MCPServer
}

// SealedStore keeps each session's sealed secrets as opaque bytes.
// ledger/postgres.Store is one, in the ledger's schema.
type SealedStore interface {
	// PutSealed replaces the session's sealed bytes.
	PutSealed(ctx context.Context, sessionID ID, sealed []byte) error
	// GetSealed returns the session's sealed bytes, or nil if it has none.
	GetSealed(ctx context.Context, sessionID ID) ([]byte, error)
	DeleteSealed(ctx context.Context, sessionID ID) error
}

// SealedSecrets holds each session's Secrets for the steps that run its
// turns: it seals each session's bag with
// Sealer, bound to the session id, and keeps it in Store, so a store never
// holds a plaintext token. It holds only the session-scoped tokens a host
// passes on CreateSession, Prompt and Resume (an end user's Drive or Graph
// OAuth tokens); service-to-service credentials stay with the providers the
// host builds.
//
// Put fails for an empty session id, and with the Sealer's or the Store's
// error. Get fails with the Store's error, the Sealer's error for bytes
// sealed for another session, and an error for bytes that are not a bag.
type SealedSecrets struct {
	Store  SealedStore
	Sealer Sealer
}

// NewMemorySecretStorage returns a SealedSecrets in process memory, sealed
// with a random key, for tests and a single process.
func NewMemorySecretStorage() *SealedSecrets {
	key := make([]byte, 32)
	_, _ = rand.Read(key) // crypto/rand.Read never fails (Go 1.24+)
	sealer, _ := NewAESGCM(key)
	return &SealedSecrets{Store: &memorySealed{byID: map[ID][]byte{}}, Sealer: sealer}
}

// Put replaces the session's Auth when secrets.Auth.Bindings is
// non-empty, and its MCP servers when secrets.MCP is non-nil; the rest of
// the bag stays. It also fails as Get does.
func (s *SealedSecrets) Put(ctx context.Context, sessionID ID, secrets Secrets) error {
	if sessionID == "" {
		return errors.New("secrets: session id is required")
	}
	if len(secrets.Auth.Bindings) == 0 && secrets.MCP == nil {
		return nil
	}
	bag, err := s.Get(ctx, sessionID)
	if err != nil {
		return err
	}
	if len(secrets.Auth.Bindings) > 0 {
		bag.Auth = secrets.Auth
	}
	if secrets.MCP != nil {
		bag.MCP = secrets.MCP
	}
	plain, _ := json.Marshal(bag) // strings, times and maps of strings only
	sealed, err := s.Sealer.Seal(ctx, plain, []byte(sessionID))
	if err != nil {
		return fmt.Errorf("secrets %q: seal: %w", sessionID, err)
	}
	return s.Store.PutSealed(ctx, sessionID, sealed)
}

// Get returns the last bag Put: a session with none has zero Secrets.
func (s *SealedSecrets) Get(ctx context.Context, sessionID ID) (Secrets, error) {
	var out Secrets
	sealed, err := s.Store.GetSealed(ctx, sessionID)
	if err != nil || sealed == nil {
		return out, err
	}
	plain, err := s.Sealer.Open(ctx, sealed, []byte(sessionID))
	if err != nil {
		return out, fmt.Errorf("secrets %q: open: %w", sessionID, err)
	}
	if err := json.Unmarshal(plain, &out); err != nil {
		return Secrets{}, fmt.Errorf("secrets %q: %w", sessionID, err)
	}
	return out, nil
}

// Delete drops the session's bag.
func (s *SealedSecrets) Delete(ctx context.Context, sessionID ID) error {
	return s.Store.DeleteSealed(ctx, sessionID)
}

// memorySealed is a SealedStore in process memory.
type memorySealed struct {
	mu   sync.Mutex
	byID map[ID][]byte
}

func (m *memorySealed) PutSealed(_ context.Context, sessionID ID, sealed []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.byID[sessionID] = sealed
	return nil
}

func (m *memorySealed) GetSealed(_ context.Context, sessionID ID) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.byID[sessionID], nil
}

func (m *memorySealed) DeleteSealed(_ context.Context, sessionID ID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.byID, sessionID)
	return nil
}
