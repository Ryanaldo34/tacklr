package vfs_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/testgit"
	"github.com/ryanaldo34/tacklr/vfs"
)

func gitTokenRepo(t *testing.T, srv *testgit.Server) vfs.GitRepo {
	t.Helper()
	return vfs.GitRepo{
		URL:  srv.HTTPURL,
		Auth: vfs.GitToken("x-access-token", func(context.Context) (string, error) { return srv.Token, nil }),
		Dir:  t.TempDir(),
	}
}

func mountGit(t *testing.T, sessionID string, repo vfs.GitRepo) *vfs.MountSession {
	t.Helper()
	ms, err := vfs.Tree(vfs.At("code", vfs.Git(repo)))(t.Context(), sessionID, vfs.Request{})
	if err != nil {
		t.Fatal(err)
	}
	return ms
}

// A deploy key clones a ref over SSH at the depth the repo asks for.
func TestGit_sshKeyClonesRefAtDepth(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	srv := testgit.Start(t, map[string]string{"docs/index.md": "# Site\n"})
	repo := vfs.GitRepo{
		URL:   srv.SSHURL,
		Auth:  vfs.GitSSHKey(srv.KeyPEM, srv.KnownHosts),
		Ref:   testgit.Base,
		Depth: 1,
		Dir:   t.TempDir(),
	}

	ms := mountGit(t, "s2", repo)
	text, err := ms.Route(ctx, "/workspace/code/docs/index.md").ReadFile(ctx)

	if err != nil || string(text) != "# Site\n" {
		t.Fatalf("index.md: %v", err)
	}
	if got := testgit.Run(t, filepath.Join(repo.Dir, "s2", "code"), "rev-parse", "--is-shallow-repository"); got != "true" {
		t.Fatalf("shallow = %q", got)
	}
}

// TestGit_rejectsBadConfigAndCredentials: an open fails for a token the
// host refuses or cannot make, a host key that is not known, and an unsafe
// session id. It also fails when the disk refuses the checkout: a checkout
// path under a file, a directory or temp clone directory it cannot make,
// and a checkout path that has files but no clone.
func TestGit_rejectsBadConfigAndCredentials(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	srv := testgit.Start(t, map[string]string{"README.md": "# hi\n"})
	other := testgit.Start(t, map[string]string{"a": "a"})
	good := gitTokenRepo(t, srv)
	withRepo := func(edit func(*vfs.GitRepo)) vfs.GitRepo { r := good; edit(&r); r.Dir = t.TempDir(); return r }
	token := func(tok string, err error) vfs.GitCredential {
		return vfs.GitToken("x", func(context.Context) (string, error) { return tok, err })
	}
	cases := map[string]vfs.GitRepo{
		"wrong token": withRepo(func(r *vfs.GitRepo) { r.Auth = token("wrong", nil) }),
		"token error": withRepo(func(r *vfs.GitRepo) { r.Auth = token("", errors.New("vault down")) }),
		"unknown host key": withRepo(func(r *vfs.GitRepo) {
			r.URL, r.Auth = srv.SSHURL, vfs.GitSSHKey(srv.KeyPEM, other.KnownHosts)
		}),
	}
	for name, repo := range cases {
		if _, err := vfs.Git(repo)(ctx, vfs.Slot{Session: "s3", Name: "code"}); err == nil {
			t.Errorf("%s: open succeeded", name)
		}
	}
	if _, err := vfs.Git(good)(ctx, vfs.Slot{Session: "..", Name: "code"}); err == nil {
		t.Error("unsafe session id accepted")
	}
	for name, prepare := range map[string]func(dir string) error{
		"checkout under a file":   func(dir string) error { return os.WriteFile(filepath.Join(dir, "s3"), nil, 0o600) },
		"checkout dir not made":   func(dir string) error { return os.Chmod(dir, 0o500) },
		"temp clone dir not made": func(dir string) error { return os.Mkdir(filepath.Join(dir, "s3"), 0o500) },
		"checkout with files and no clone": func(dir string) error {
			return os.MkdirAll(filepath.Join(dir, "s3", "code", "kept"), 0o750)
		},
	} {
		repo := withRepo(func(*vfs.GitRepo) {})
		t.Cleanup(func() { _ = os.Chmod(repo.Dir, 0o750); _ = os.Chmod(filepath.Join(repo.Dir, "s3"), 0o750) })
		if err := prepare(repo.Dir); err != nil {
			t.Fatal(err)
		}
		if _, err := vfs.Git(repo)(ctx, vfs.Slot{Session: "s3", Name: "code"}); err == nil {
			t.Errorf("%s: open succeeded", name)
		}
	}
}
