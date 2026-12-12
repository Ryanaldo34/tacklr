package vfs_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/cgi" //nolint:gosec // G504: the Httpoxy CVE is Go < 1.6.3; this serves git http-backend in tests
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"

	"github.com/ryanaldo34/tacklr/vfs"
)

func gitTokenRepo(t *testing.T, srv *gitServer) vfs.GitRepo {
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
	srv := startGit(t, map[string]string{"docs/index.md": "# Site\n"})
	repo := vfs.GitRepo{
		URL:   srv.SSHURL,
		Auth:  vfs.GitSSHKey(srv.KeyPEM, srv.KnownHosts),
		Ref:   gitBase,
		Depth: 1,
		Dir:   t.TempDir(),
	}

	ms := mountGit(t, "s2", repo)
	text, err := ms.Route(ctx, "/workspace/code/docs/index.md").ReadFile(ctx)

	if err != nil || string(text) != "# Site\n" {
		t.Fatalf("index.md: %v", err)
	}
	if got := runGit(t, filepath.Join(repo.Dir, "s2", "code"), "rev-parse", "--is-shallow-repository"); got != "true" {
		t.Fatalf("shallow = %q", got)
	}
}

// TestGit_rejectsBadConfigAndCredentials: an open fails for a token the
// host refuses or cannot make, a host key that is not known, and an unsafe
// session id, and over a checkout path that has files but no clone.
func TestGit_rejectsBadConfigAndCredentials(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	srv := startGit(t, map[string]string{"README.md": "# hi\n"})
	other := startGit(t, map[string]string{"a": "a"})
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
	clone := withRepo(func(*vfs.GitRepo) {})
	if err := os.MkdirAll(filepath.Join(clone.Dir, "s3", "code", "kept"), 0o750); err != nil {
		t.Fatal(err)
	}
	if _, err := vfs.Git(clone)(ctx, vfs.Slot{Session: "s3", Name: "code"}); err == nil {
		t.Error("checkout with files and no clone: open succeeded")
	}
}

// gitBase is the branch startGit seeds.
const gitBase = "main"

// gitServer is an in-process git host for one seeded bare repository:
// smart HTTP (git http-backend over net/http/cgi) behind a basic-auth
// token, and SSH (git upload-pack) behind one deploy key. It serves
// fetches only. It needs the git CLI and no Docker.
type gitServer struct {
	// HTTPURL accepts basic auth with any user and Token as the password.
	HTTPURL string
	Token   string
	// SSHURL accepts KeyPEM; KnownHosts pins the server host key.
	SSHURL     string
	KeyPEM     []byte
	KnownHosts []byte

	root string
}

// startGit seeds files (path → content) as one commit on gitBase and
// serves it. It fails the test when the git CLI is not installed.
func startGit(t testing.TB, files map[string]string) *gitServer {
	t.Helper()
	gitPath, err := exec.LookPath("git")
	if err != nil {
		t.Fatal("git CLI not installed")
	}
	s := &gitServer{Token: "test-token", root: t.TempDir()}
	s.seed(t, files)
	s.startHTTP(t, gitPath)
	s.startSSH(t)
	return s
}

func (s *gitServer) bare() string { return filepath.Join(s.root, "repo.git") }

func (s *gitServer) seed(t testing.TB, files map[string]string) {
	t.Helper()
	work := t.TempDir()
	runGit(t, work, "init", "--quiet", "--initial-branch="+gitBase)
	for name, body := range files {
		full := filepath.Join(work, filepath.FromSlash(name))
		mustGit(t, os.MkdirAll(filepath.Dir(full), 0o750))
		mustGit(t, os.WriteFile(full, []byte(body), 0o600))
	}
	runGit(t, work, "add", "--all")
	runGit(t, work, "commit", "--quiet", "--allow-empty", "-m", "seed")
	runGit(t, s.root, "clone", "--quiet", "--bare", work, s.bare())
}

// runGit runs git in dir with a fixed identity and no user or system config,
// and returns its trimmed output.
func runGit(t testing.TB, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1",
		"GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=test@example.com")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v: %s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func (s *gitServer) startHTTP(t testing.TB, gitPath string) {
	backend := &cgi.Handler{
		Path: gitPath,
		Args: []string{"http-backend"},
		Env:  []string{"GIT_PROJECT_ROOT=" + s.root, "GIT_HTTP_EXPORT_ALL=1"},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, pass, ok := r.BasicAuth(); !ok || pass != s.Token {
			w.Header().Set("WWW-Authenticate", `Basic realm="git"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		backend.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	s.HTTPURL = srv.URL + "/repo.git"
}

func (s *gitServer) startSSH(t testing.TB) {
	t.Helper()
	_, hostPriv, err := ed25519.GenerateKey(rand.Reader)
	mustGit(t, err)
	hostKey, err := ssh.NewSignerFromKey(hostPriv)
	mustGit(t, err)
	clientPub, clientPriv, err := ed25519.GenerateKey(rand.Reader)
	mustGit(t, err)
	block, err := ssh.MarshalPrivateKey(clientPriv, "")
	mustGit(t, err)
	s.KeyPEM = pem.EncodeToMemory(block)
	authorized, err := ssh.NewPublicKey(clientPub)
	mustGit(t, err)

	cfg := &ssh.ServerConfig{PublicKeyCallback: func(_ ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
		if bytes.Equal(key.Marshal(), authorized.Marshal()) {
			return &ssh.Permissions{}, nil
		}
		return nil, errors.New("unknown key")
	}}
	cfg.AddHostKey(hostKey)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	mustGit(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go s.serveSSH(conn, cfg)
		}
	}()
	addr := ln.Addr().String()
	s.SSHURL = "ssh://git@" + addr + "/repo.git"
	s.KnownHosts = []byte(knownhosts.Line([]string{knownhosts.Normalize(addr)}, hostKey.PublicKey()) + "\n")
}

func (s *gitServer) serveSSH(conn net.Conn, cfg *ssh.ServerConfig) {
	sc, chans, reqs, err := ssh.NewServerConn(conn, cfg)
	if err != nil {
		_ = conn.Close()
		return
	}
	defer sc.Close()
	go ssh.DiscardRequests(reqs)
	for nc := range chans {
		ch, creqs, err := nc.Accept()
		if err != nil {
			return
		}
		go s.serveSession(ch, creqs)
	}
}

// serveSession runs "git-upload-pack '/repo.git'" against the served root.
func (s *gitServer) serveSession(ch ssh.Channel, reqs <-chan *ssh.Request) {
	defer ch.Close()
	for req := range reqs {
		if req.Type != "exec" {
			_ = req.Reply(req.Type == "env", nil)
			continue
		}
		var exe struct{ Command string }
		err := ssh.Unmarshal(req.Payload, &exe)
		svc, arg, _ := strings.Cut(exe.Command, " ")
		if err != nil || svc != "git-upload-pack" {
			_ = req.Reply(false, nil)
			return
		}
		_ = req.Reply(true, nil)
		repo := filepath.Join(s.root, filepath.Base(strings.Trim(arg, "'\"/")))
		cmd := exec.Command("git", "upload-pack", repo) //nolint:gosec // G204: repo is under the test root
		cmd.Stdout, cmd.Stderr = ch, ch.Stderr()
		stdin, _ := cmd.StdinPipe()
		go func() { _, _ = io.Copy(stdin, ch) }()
		status := uint32(0)
		if err := cmd.Run(); err != nil {
			status = 1
			_, _ = io.WriteString(ch.Stderr(), err.Error())
		}
		_, _ = ch.SendRequest("exit-status", false, ssh.Marshal(struct{ Status uint32 }{status}))
		return
	}
}

func mustGit(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
