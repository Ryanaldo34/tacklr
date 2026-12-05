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

// TestSecrets_openOnlyForTheirSessionWithTheLastCredentials: secrets sealed
// for a session open for it with the last bindings and the last MCP
// servers a request brought, and no token in the sealed bytes; no bytes
// are no secrets. They do not open for another session, nor do sealed
// bytes that are not secrets.
func TestSecrets_openOnlyForTheirSessionWithTheLastCredentials(t *testing.T) {
	t.Parallel()
	// Arrange
	ctx := t.Context()
	sealer, err := session.NewAESGCM(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	mcp := []session.MCPServer{{Name: "kb", Headers: []session.MCPHeader{{Name: "Authorization", Value: "Bearer mcp-tok"}}}}
	last := bag("tok-1").With(session.Secrets{MCP: mcp}).With(bag("tok-2")).With(session.Secrets{Auth: session.AuthContext{Drop: []string{"docs"}}})
	garbled, _ := sealer.Seal(ctx, []byte("not json"), []byte("alice"))

	// Act
	sealed, sealErr := last.Seal(ctx, sealer, "alice")
	kept, keptErr := session.OpenSecrets(ctx, sealer, "alice", sealed)
	none, noneErr := session.OpenSecrets(ctx, sealer, "alice", nil)
	_, swapped := session.OpenSecrets(ctx, sealer, "mallory", sealed)
	_, decodeErr := session.OpenSecrets(ctx, sealer, "alice", garbled)

	// Assert
	if sealErr != nil || keptErr != nil || kept.Auth.Bindings[0].Auth.Token != "tok-2" || kept.Auth.Bindings[0].Params[mount.ParamName] != "docs" || kept.MCP[0].Headers[0].Value != "Bearer mcp-tok" {
		t.Fatalf("seal %v, open %+v %v; want the last bindings and MCP servers", sealErr, kept, keptErr)
	}
	if bytes.Contains(sealed, []byte("tok-2")) || bytes.Contains(sealed, []byte("mcp-tok")) {
		t.Fatalf("sealed %q; want no token in it", sealed)
	}
	if noneErr != nil || len(none.Auth.Bindings) != 0 || swapped == nil || decodeErr == nil {
		t.Fatalf("no bytes %+v %v, another session's %v, bytes that are not secrets %v; want none, then each refused", none, noneErr, swapped, decodeErr)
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

// TestSecrets_aSealerThatFailsSealsNothing: secrets the key service does
// not seal fail with its error.
func TestSecrets_aSealerThatFailsSealsNothing(t *testing.T) {
	t.Parallel()

	sealed, err := bag("tok").Seal(t.Context(), refusingSealer{}, "carol")

	if err == nil || sealed != nil {
		t.Fatalf("seal = %q, %v; want the key service's error", sealed, err)
	}
}
