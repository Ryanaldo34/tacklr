package engine_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/engine/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/engine/internal/sandbox"
	"github.com/ryanaldo34/tacklr/engine/sandbox/gateway"
	"github.com/ryanaldo34/tacklr/engine/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/engine/sandbox/supervisor"
	"github.com/ryanaldo34/tacklr/internal/credstest"
	"github.com/ryanaldo34/tacklr/internal/drivetest"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	gw "github.com/ryanaldo34/tacklr/internal/wire/gateway"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// searchesKB is a model that calls the kb MCP server's search on each
// prompt and answers with its result.
func searchesKB(t *testing.T) string {
	t.Helper()
	return openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if last := openaitest.LastMessage(msgs); last.Role == message.RoleTool {
			return openaitest.Text("answer: " + last.Content)
		}
		return openaitest.Calls(message.ToolCall{ID: "k1", Name: "search", Namespace: "kb", Arguments: `{}`})
	})
}

// kb is the session's MCP server kb at url, which connects with the token
// of its credential, mcp:kb, in its Authorization header.
func kb(url string) []session.MCPServer {
	return []session.MCPServer{{Name: "kb", Type: session.MCPHTTP, URL: url, Credential: "Authorization"}}
}

// withCredentials is registrytest.Manifest whose agent host has the
// credentials hook.
func withCredentials() agenthost.Manifest {
	m := registrytest.Manifest()
	m.HostHooks.Credentials = true
	return m
}

// TestHostHooks_anMCPServerConnectsWithTheAgentHostsTokenOnceItIsRenewed:
// an MCP server's credential comes from the agent host's Credentials, for
// the root of the session's tree. One the agent host has expired makes the
// session wait for it by name, and the host's renewal runs the turn on:
// the server gets the token, which the ledger never holds.
func TestHostHooks_anMCPServerConnectsWithTheAgentHostsTokenOnceItIsRenewed(t *testing.T) {
	t.Parallel()
	// Arrange
	secret := "kb-" + rand.Text()
	var mu sync.Mutex
	var auths []string
	url := mcpServer(t, func(r *http.Request, _ []byte) bool {
		mu.Lock()
		defer mu.Unlock()
		auths = append(auths, r.Header.Get("Authorization"))
		return true
	})
	creds := credstest.New(agenthost.Credential{Name: "mcp:kb", Token: secret})
	creds.Fail(fault.ErrAuthExpired)
	L := memory.New()
	e, _ := hostedWith(t, engine.Config{Ledger: L}, searchesKB(t), withCredentials(), registrytest.Tools{Credentials: creds})
	ctx := t.Context()
	id := create(t, e, session.Create{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, "", session.Prompt{Text: "go", MCPServers: kb(url)}); err != nil {
		t.Fatal(err)
	}
	if parked := last(untilEnd(t, sub)); parked.Type != session.EventExpired {
		t.Fatalf("the turn ended on %+v; want it waiting for the lapsed credential", parked)
	}
	waiting, waitingErr := e.Status(ctx, id)
	creds.Fail(nil)

	// Act
	renewErr := e.Renewed(ctx, id, "mcp:kb")
	evs := untilEnd(t, sub)

	// Assert
	if waitingErr != nil || !slices.Equal(waiting.Expired, []string{"mcp:kb"}) {
		t.Fatalf("status %+v %v; want the session waiting for mcp:kb", waiting, waitingErr)
	}
	if got := results(evs); renewErr != nil || last(evs).Type != session.EventComplete || !slices.Equal(got, []string{"found"}) {
		t.Fatalf("renewed %v, then results %q, end %+v; want the turn answered from the MCP server", renewErr, got, last(evs))
	}
	mu.Lock()
	defer mu.Unlock()
	bearer := "Bearer " + secret
	if len(auths) == 0 || slices.ContainsFunc(auths, func(a string) bool { return a != bearer }) || !slices.Equal(creds.Calls(), []credstest.Call{{Op: "get", Session: string(id), Name: "mcp:kb"}}) {
		t.Fatalf("the server got %q, the agent host's credentials %+v; want the host's token on each request, read once for the root", auths, creds.Calls())
	}
	if holds(t, L, id, secret) {
		t.Fatal("the ledger holds the token")
	}
}

// holds reports whether the ledger's log or State of id holds token.
func holds(t *testing.T, L *memory.Store, id session.ID, token string) bool {
	t.Helper()
	entries, err := L.Read(t.Context(), id, 0, 1<<62)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := L.State(t.Context(), id, 1<<62)
	if err != nil {
		t.Fatal(err)
	}
	logged, _ := json.Marshal(struct {
		Entries any
		Rows    any
	}{entries, rows})
	return strings.Contains(string(logged), token)
}

// flaky is the agent host's credentials, whose first Get fails as a vault
// that is down does.
type flaky struct {
	sandbox.Credentials
	failed atomic.Bool
}

// Get fails once, then gets the credential.
func (f *flaky) Get(ctx context.Context, root, name string) (agenthost.Credential, error) {
	if f.failed.CompareAndSwap(false, true) {
		return agenthost.Credential{}, errors.New("the vault is down")
	}
	return f.Credentials.Get(ctx, root, name)
}

// TestHostHooks_aHostHookThatFailsRunsItsStepAgain: a scope or a
// credential the agent host fails to give stops the step, which runs
// again once it does.
func TestHostHooks_aHostHookThatFailsRunsItsStepAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	var asks atomic.Int32
	scope := func(agenthost.Envelope) (any, *agenthost.Error) {
		if asks.Add(1) == 1 {
			return nil, agenthost.ErrorOf(errors.New("the directory is down"))
		}
		return agenthost.ScopeOf{Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}}}, nil
	}
	creds := &flaky{Credentials: credstest.New(agenthost.Credential{Name: "mcp:kb", Token: "kb-token"})}
	servers := kb(mcpServer(t, func(*http.Request, []byte) bool { return true }))
	m := withCredentials()
	m.HostHooks.Scope = true
	m.Knowledge = &agenthost.Knowledge{Store: agenthost.Backend{Kind: "memory"}, Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}}}
	s := registrytest.Secrets(searchesKB(t))
	s.Brain = &agenthost.BrainSecrets{}
	e, _ := registered(t, engine.Config{}, m, s, registrytest.Tools{Hooks: scope, Credentials: creds})
	id := create(t, e, session.Create{})

	// Act
	evs := turn(t, e, id, func() error {
		return e.Prompt(t.Context(), id, "", session.Prompt{Text: "go", MCPServers: servers})
	})

	// Assert
	if got := results(evs); last(evs).Type != session.EventComplete || !slices.Equal(got, []string{"found"}) || asks.Load() != 2 {
		t.Fatalf("results %q, end %+v, scope asked %d times; want the turn answered after the scope was asked again", got, last(evs), asks.Load())
	}
}

// TestHostHooks_aSandboxFolderGetsItsTokenFromTheAgentHostOnceItIsRenewed:
// the supervisor, which holds no credentials, asks the engine for a
// folder's token, and its refresh when Drive refuses it, which the engine
// asks the agent host for, for the root of the session's tree. A refresh
// the agent host has none for makes the session wait for the folder by
// name, and the host's renewal runs the script again: the Drive folder of
// the run's mounts opens after the refresh, and run_command answers
// with the script's exit code, stdout and stderr.
func TestHostHooks_aSandboxFolderGetsItsTokenFromTheAgentHostOnceItIsRenewed(t *testing.T) {
	t.Parallel()
	// Arrange
	fx := drivetest.Tree()
	fx.Fail(drivetest.Fault{Call: "files.get", Status: http.StatusUnauthorized})
	fx.Fail(drivetest.Fault{Call: "files.get", Status: http.StatusUnauthorized})
	ca := tlstest.NewAuthority(t)
	cert, key := ca.ClientPEM(t)
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("c1", "run_command", `{"script":"printf hello; echo oops >&2; exit 3"}`))
		}
		return openaitest.Text("done")
	})
	creds := credstest.New(agenthost.Credential{Name: "drive", Provider: mount.ProviderGoogleDrive, Token: "stale"})
	m := withCredentials()
	m.Tools, m.Agents[0].Tools = []agenthost.Tool{registrytest.Tool("run_command")}, []string{"run_command"}
	m.Tools[0].Sandbox, m.Sandbox = true, true
	s := registrytest.Secrets(model)
	s.Sandbox = &agenthost.SandboxSecrets{
		Supervisors: []agenthost.SandboxServer{{Address: sandboxtest.Start(t, ca, supervisor.Config{}), CA: ca.PEM(), Cert: cert, Key: key}},
		Gateway: agenthost.SandboxServer{
			Address: sandboxtest.Gateway(t, ca, gateway.Config{Kinds: map[string]vfs.Open{mount.ProviderGoogleDrive: drivetest.Open(t, fx)}}),
			CA:      ca.PEM(), Cert: cert, Key: key,
		},
	}
	e, _ := registered(t, engine.Config{}, m, s, registrytest.Tools{Credentials: creds, Tools: map[string]func(registrytest.Call){
		"run_command": asks(agenthost.TypeSandboxRun, decoded[agenthost.Script], func(r agenthost.Ran) any { return r }),
	}})
	ctx := t.Context()
	id := create(t, e, session.Create{})
	sub := subscribe(t, e, id)
	auth := session.AuthContext{Bindings: []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "drive", mount.ParamFolderID: "root-a"}}}}
	if err := e.Prompt(ctx, id, "", session.Prompt{Text: "go", Auth: auth}); err != nil {
		t.Fatal(err)
	}
	if parked := last(untilEnd(t, sub)); parked.Type != session.EventExpired {
		t.Fatalf("the turn ended on %+v; want it waiting for the lapsed credential", parked)
	}
	waiting, waitingErr := e.Status(ctx, id)
	creds.Renews(agenthost.Credential{Name: "drive", Provider: mount.ProviderGoogleDrive, Token: "fresh"})

	// Act
	renewErr := e.Renewed(ctx, id, "drive")
	evs := untilEnd(t, sub)

	// Assert
	if waitingErr != nil || !slices.Equal(waiting.Expired, []string{"drive"}) {
		t.Fatalf("status %+v %v; want the session waiting for drive", waiting, waitingErr)
	}
	if got := results(evs); renewErr != nil || last(evs).Type != session.EventComplete || !slices.Equal(got, []string{"{\n  \"exit\": 3,\n  \"truncated\": false,\n  \"stdout\": \"hello\",\n  \"stderr\": \"oops\\n\"\n}"}) {
		t.Fatalf("renewed %v, then results %q, end %+v; want the script run on the mounted folder", renewErr, got, last(evs))
	}
	get, refresh := credstest.Call{Op: "get", Session: string(id), Name: "drive"}, credstest.Call{Op: "refresh", Session: string(id), Name: "drive"}
	if !slices.Equal(creds.Calls(), []credstest.Call{get, refresh, get, refresh}) {
		t.Fatalf("the agent host's credentials %+v; want each run's get and refresh for the root", creds.Calls())
	}
}

// TestHostHooks_aSandboxRunAsksTheAgentHostForTheFilesOfItsAgentsMounts:
// a session mounts its agent's default folders, a folder the session
// binds replaces the default of its name, and the calls of a folder the
// agent host serves reach its fs hook through the gateway and the engine,
// for the session and the root of its tree: one whose credential lapses
// there makes the session wait for it by name.
func TestHostHooks_aSandboxRunAsksTheAgentHostForTheFilesOfItsAgentsMounts(t *testing.T) {
	t.Parallel()
	// Arrange
	ca := tlstest.NewAuthority(t)
	cert, key := ca.ClientPEM(t)
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("c1", "run_command", `{"script":"echo walk notes/a.txt > ../vm; sleep 30"}`))
		}
		return openaitest.Text("done")
	})
	notes := func(filesystem string) mount.Binding {
		return mount.Binding{Provider: mount.ProviderHost, Params: map[string]string{mount.ParamName: "notes", mount.ParamFilesystem: filesystem}}
	}
	m := registrytest.Manifest()
	m.Tools, m.Agents[0].Tools, m.Agents[0].Mounts = []agenthost.Tool{registrytest.Tool("run_command")}, []string{"run_command"}, []mount.Binding{notes("notes")}
	m.Tools[0].Sandbox, m.Sandbox, m.HostHooks.Filesystems = true, true, []string{"archive", "notes"}
	s := registrytest.Secrets(model)
	s.Sandbox = &agenthost.SandboxSecrets{
		Supervisors: []agenthost.SandboxServer{{Address: sandboxtest.Start(t, ca, supervisor.Config{}), CA: ca.PEM(), Cert: cert, Key: key}},
		Gateway:     agenthost.SandboxServer{Address: sandboxtest.Gateway(t, ca, gateway.Config{}), CA: ca.PEM(), Cert: cert, Key: key},
	}
	var mu sync.Mutex
	asked := map[string]gw.FileCall{}
	lapsed := agenthost.Raw(gw.Pack(gw.FileResult{Error: &gw.Error{Code: gw.CodeExpired, Expired: []string{"notes"}}}, nil))
	hooks := func(e agenthost.Envelope) (any, *agenthost.Error) {
		c, _, _ := gw.Unpack[gw.FileCall](e.Body)
		mu.Lock()
		defer mu.Unlock()
		asked[c.Session] = c
		return lapsed, nil
	}
	e, _ := registered(t, engine.Config{}, m, s, registrytest.Tools{Hooks: hooks, Tools: map[string]func(registrytest.Call){
		"run_command": asks(agenthost.TypeSandboxRun, decoded[agenthost.Script], func(r agenthost.Ran) any { return r }),
	}})
	ctx := t.Context()
	byDefault := create(t, e, session.Create{})
	bound := create(t, e, session.Create{Mounts: []mount.Binding{notes("archive")}})

	// Act
	var parked []session.Event
	for _, id := range []session.ID{byDefault, bound} {
		sub := subscribe(t, e, id)
		if err := e.Prompt(ctx, id, "", session.Prompt{Text: "go"}); err != nil {
			t.Fatal(err)
		}
		parked = append(parked, last(untilEnd(t, sub)))
	}

	// Assert
	for i, ev := range parked {
		if ev.Type != session.EventExpired {
			t.Fatalf("session %d ended on %+v; want it waiting for the lapsed notes", i, ev)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for id, filesystem := range map[session.ID]string{byDefault: "notes", bound: "archive"} {
		c := asked[string(id)]
		if c.Root != string(id) || c.Mount != "notes" || c.Path != "a.txt" || c.Binding.Params[mount.ParamFilesystem] != filesystem {
			t.Fatalf("the agent host was asked %+v for session %s; want a.txt of notes, filesystem %s, for its root", c, id, filesystem)
		}
	}
}
