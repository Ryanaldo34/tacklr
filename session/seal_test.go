package session_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// TestAESGCM_opensWhatItSealedOnlyForTheSameSessionAndAWholeCiphertext: a
// sealer with a 32-byte key opens what it sealed for the same session. It
// refuses a short key, the ciphertext of another session and a truncated
// ciphertext.
func TestAESGCM_opensWhatItSealedOnlyForTheSameSessionAndAWholeCiphertext(t *testing.T) {
	t.Parallel()
	// Arrange
	ctx := t.Context()
	s, err := session.NewAESGCM(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}

	// Act
	_, short := session.NewAESGCM([]byte("too short"))
	sealed, _ := s.Seal(ctx, []byte("token"), []byte("s1"))
	plain, err := s.Open(ctx, sealed, []byte("s1"))
	_, wrongSession := s.Open(ctx, sealed, []byte("s2"))
	_, truncated := s.Open(ctx, []byte("x"), []byte("s1"))

	// Assert
	if err != nil || string(plain) != "token" {
		t.Fatalf("open = %q, %v; want the token", plain, err)
	}
	if short == nil || wrongSession == nil || truncated == nil {
		t.Fatalf("short key %v, other session %v, truncated ciphertext %v; want each refused", short, wrongSession, truncated)
	}
}

func bag(token string) session.Secrets {
	return session.Secrets{Auth: session.AuthContext{Bindings: []mount.Binding{{
		Provider: mount.ProviderGoogleDrive,
		Params:   map[string]string{mount.ParamName: "docs"},
		Auth:     mount.Credential{Token: token},
	}}}}
}

// TestSealedSecrets_keepTheLastBagWithBindingsUntilDeleted: a session's
// bag comes back as the last puts left it: the last bindings and the last
// MCP servers; a drop-only put changes nothing, and a session that has
// none, or was deleted, has an empty bag. The store holds the bag sealed.
// A put without a session id is refused.
func TestSealedSecrets_keepTheLastBagWithBindingsUntilDeleted(t *testing.T) {
	t.Parallel()
	// Arrange
	ctx := t.Context()
	s := session.NewMemorySecretStorage()

	// Act
	noID := s.Put(ctx, "", bag("x"))
	unknown, unknownErr := s.Get(ctx, "alice")
	mcp := []session.MCPServer{{Name: "kb", Headers: []session.MCPHeader{{Name: "Authorization", Value: "Bearer mcp-tok"}}}}
	putErr := errors.Join(s.Put(ctx, "alice", bag("tok-1")), s.Put(ctx, "alice", session.Secrets{MCP: mcp}), s.Put(ctx, "alice", bag("tok-2")),
		s.Put(ctx, "alice", session.Secrets{Auth: session.AuthContext{Drop: []string{"docs"}}}))
	stored, _ := s.Store.GetSealed(ctx, "alice")
	kept, keptErr := s.Get(ctx, "alice")
	deleteErr := s.Delete(ctx, "alice")
	deleted, deletedErr := s.Get(ctx, "alice")

	// Assert
	if noID == nil || len(unknown.Auth.Bindings) != 0 || unknownErr != nil {
		t.Fatalf("put without id %v, unknown session %+v %v; want an error, then an empty bag", noID, unknown, unknownErr)
	}
	if putErr != nil || keptErr != nil || kept.Auth.Bindings[0].Auth.Token != "tok-2" || kept.Auth.Bindings[0].Params[mount.ParamName] != "docs" || kept.MCP[0].Headers[0].Value != "Bearer mcp-tok" {
		t.Fatalf("puts %v, get %+v %v; want the last bindings and MCP servers", putErr, kept, keptErr)
	}
	if bytes.Contains(stored, []byte("tok-2")) || bytes.Contains(stored, []byte("mcp-tok")) {
		t.Fatalf("the store holds %q; want the bag sealed", stored)
	}
	if deleteErr != nil || len(deleted.Auth.Bindings) != 0 || deletedErr != nil {
		t.Fatalf("delete %v, then get %+v %v; want an empty bag", deleteErr, deleted, deletedErr)
	}
}

// refusingSealer is a host's key service that is down: it seals and opens
// nothing.
type refusingSealer struct{}

func (refusingSealer) Seal(context.Context, []byte, []byte) ([]byte, error) {
	return nil, errors.New("key service unavailable")
}

func (refusingSealer) Open(context.Context, []byte, []byte) ([]byte, error) {
	return nil, errors.New("key service unavailable")
}

// TestSealedSecrets_refuseWhatTheSealerCannotSealOrOpenForTheSession: a
// bag the key service does not seal is not stored; a session's sealed bag
// copied to another session does not open there, nor do sealed bytes that
// are not a bag, which a put does not overwrite.
func TestSealedSecrets_refuseWhatTheSealerCannotSealOrOpenForTheSession(t *testing.T) {
	t.Parallel()
	// Arrange
	ctx := t.Context()
	s := session.NewMemorySecretStorage()
	down := &session.SealedSecrets{Store: s.Store, Sealer: refusingSealer{}}
	if err := s.Put(ctx, "alice", bag("tok")); err != nil {
		t.Fatal(err)
	}
	alices, _ := s.Store.GetSealed(ctx, "alice")
	garbled, _ := s.Sealer.Seal(ctx, []byte("not json"), []byte("bob"))
	if err := errors.Join(s.Store.PutSealed(ctx, "mallory", alices), s.Store.PutSealed(ctx, "bob", garbled)); err != nil {
		t.Fatal(err)
	}

	// Act
	sealErr := down.Put(ctx, "carol", bag("tok"))
	carol, carolErr := s.Get(ctx, "carol")
	_, swapped := s.Get(ctx, "mallory")
	_, decodeErr := s.Get(ctx, "bob")
	overBad := s.Put(ctx, "bob", bag("tok"))

	// Assert
	if sealErr == nil || len(carol.Auth.Bindings) != 0 || carolErr != nil {
		t.Fatalf("put %v, then get %+v %v; want the seal's error and nothing stored", sealErr, carol, carolErr)
	}
	if swapped == nil || decodeErr == nil || overBad == nil {
		t.Fatalf("another session's bag %v, sealed bytes that are not a bag %v, a put over them %v; want each refused", swapped, decodeErr, overBad)
	}
}
