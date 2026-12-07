package vfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/ryanaldo34/tacklr/telemetry"
)

// GitRepo configures one git remote as a host-owned mount.
type GitRepo struct {
	// URL is the remote (https://…, ssh://… or user@host:path).
	URL string
	// Auth is the service-account credential for the clone. Nil reaches
	// public remotes only.
	Auth GitCredential
	// Ref is the branch or tag to check out. Empty uses the remote HEAD.
	Ref string
	// Depth limits clone history (0 = full history).
	Depth int
	// Dir is the directory on the sandbox host that holds the checkouts.
	// Each session gets Dir/<session id, slashes escaped>/<member name>.
	Dir string
}

// Git clones a remote with the git CLI onto the disk of the sandbox host,
// which needs git (and ssh for SSH remotes), and mounts the working tree
// like Local: writes go to the checkout. The agent edits the working tree
// and may commit, but the microVM has no network, so it cannot push. The
// clone credential is not kept, and git never runs with it in an existing
// checkout, whose .git/config the agent controls. A clone is a
// tacklr.vfs.git_clone span.
//
// A checkout is a cache of the remote: the first open for a session on a
// host clones, and later opens on that host reuse the checkout as the
// agent left it. Another host, or a lost disk, clones again from the
// remote, so edits that are not on the remote are not kept.
//
//	vfs.Tree(vfs.At("api", vfs.Git(api)), vfs.At("docs", vfs.Git(docs)).ReadOnly())
func Git(repo GitRepo) Open {
	return func(ctx context.Context, slot Slot) (Provider, error) {
		if strings.TrimSpace(repo.URL) == "" || strings.TrimSpace(repo.Dir) == "" {
			return nil, errors.New("vfs: git URL and Dir are required")
		}
		session, err := sessionDir(slot.Session)
		if err != nil {
			return nil, err
		}
		dir := filepath.Join(repo.Dir, session, slot.Name)
		if _, err := os.Stat(filepath.Join(dir, ".git")); errors.Is(err, os.ErrNotExist) {
			ctx, span := telemetry.Tracer().Start(ctx, spanPrefix+"git_clone")
			err := repo.clone(ctx, dir)
			endSpan(span, err)
			if err != nil {
				return nil, err
			}
		} else if err != nil {
			return nil, err
		}
		return NewLocalProvider(dir)
	}
}

// clone clones into a temp sibling of dir and renames it into place, so a
// failed or interrupted clone never leaves a half checkout at dir. It
// drops the host's own credential helpers, so only Auth is offered and
// nothing is saved, and never prompts, so a bad credential fails the
// clone instead of hanging it.
func (r GitRepo) clone(ctx context.Context, dir string) error {
	parent := filepath.Dir(dir)
	if err := os.MkdirAll(parent, 0o750); err != nil {
		return fmt.Errorf("vfs: git checkout dir: %w", err)
	}
	tmp, err := os.MkdirTemp(parent, ".clone-*")
	if err != nil {
		return fmt.Errorf("vfs: git checkout dir: %w", err)
	}
	defer os.RemoveAll(tmp)
	args := []string{"-c", "credential.helper=", "clone", "--quiet"}
	if r.Ref != "" {
		args = append(args, "--branch", r.Ref)
	}
	if r.Depth > 0 {
		args = append(args, "--depth", fmt.Sprint(r.Depth))
	}
	args = append(args, "--", r.URL, tmp)
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_ASKPASS=", "SSH_ASKPASS=")
	if r.Auth != nil {
		env, cleanup, err := r.Auth.cloneEnv(ctx, r.URL)
		if err != nil {
			return err
		}
		defer cleanup()
		cmd.Env = append(cmd.Env, env...)
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("vfs: git clone %s: %w: %s", r.URL, err, strings.TrimSpace(string(out)))
	}
	if err := os.Rename(tmp, dir); err != nil {
		return fmt.Errorf("vfs: git checkout dir: %w", err)
	}
	return nil
}
