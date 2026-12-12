package engine_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/credstest"
	"github.com/ryanaldo34/tacklr/internal/drivetest"
	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/sandbox/supervisor"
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

// credentialsOf answers the engine's credentials hooks from creds, and
// any other host hook with other (nil: none).
func credentialsOf(creds credential.Credentials, other func(e agenthost.Envelope) (any, *agenthost.Error)) func(e agenthost.Envelope) (any, *agenthost.Error) {
	return func(e agenthost.Envelope) (any, *agenthost.Error) {
		var got credential.Credential
		var err error
		switch e.Type {
		case agenthost.TypeCredentialsGet:
			var b agenthost.CredentialsGet
			_ = e.Decode(&b)
			got, err = creds.Get(context.Background(), b.Root, b.Name)
		case agenthost.TypeCredentialsRefresh:
			var b agenthost.CredentialsRefresh
			_ = e.Decode(&b)
			got, err = creds.Refresh(context.Background(), b.Root, credential.Credential(b.Stale))
		default:
			return other(e)
		}
		if err != nil {
			return nil, agenthost.ErrorOf(err)
		}
		return agenthost.Credential(got), nil
	}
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
// the server gets the token, which the ledger, the logs and the spans
// never hold.
func TestHostHooks_anMCPServerConnectsWithTheAgentHostsTokenOnceItIsRenewed(t *testing.T) {
	t.Parallel()
	// Arrange
	secret := "kb-" + rand.Text()
	var mu sync.Mutex
	var auths []string
	url := mcpServer(t, func(r *http.Request, _ []byte) {
		mu.Lock()
		defer mu.Unlock()
		auths = append(auths, r.Header.Get("Authorization"))
	})
	creds := credstest.New(credential.Credential{Name: "mcp:kb", Token: secret})
	creds.Fail(credential.ErrExpired)
	L := memory.New()
	e, _ := hostedWith(t, engine.Config{Ledger: L}, searchesKB(t), withCredentials(), registrytest.Tools{Hooks: credentialsOf(creds, nil)})
	ctx := t.Context()
	id := create(t, e, session.Create{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go", MCPServers: kb(url)}); err != nil {
		t.Fatal(err)
	}
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventExpired })
	waiting, waitingErr := e.Status(ctx, id)
	creds.Fail(nil)

	// Act
	renewErr := e.Renewed(ctx, id, "mcp:kb")
	evs := untilEnd(t, sub)

	// Assert
	if waitingErr != nil || !reflect.DeepEqual(waiting.Expired, &credential.Expired{Credentials: []string{"mcp:kb"}}) {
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
	if where := holding(t, L, id, secret); where != "" {
		t.Fatalf("the %s holds the token", where)
	}
}

// holding is where the token is that the ledger's log and state of id,
// the logs or the spans hold: "" for none.
func holding(t *testing.T, L *memory.Store, id session.ID, token string) string {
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
	var spans strings.Builder
	for _, s := range recorded.Ended() {
		fmt.Fprint(&spans, s.Name(), s.Attributes(), s.Events(), s.Status())
	}
	switch {
	case strings.Contains(string(logged), token):
		return "ledger"
	case strings.Contains(logs.String(), token):
		return "log"
	case strings.Contains(spans.String(), token):
		return "trace"
	}
	return ""
}

// flaky is the agent host's credentials, whose first Get fails as a vault
// that is down does.
type flaky struct {
	credential.Credentials
	failed atomic.Bool
}

// Get fails once, then gets the credential.
func (f *flaky) Get(ctx context.Context, root, name string) (credential.Credential, error) {
	if f.failed.CompareAndSwap(false, true) {
		return credential.Credential{}, errors.New("the vault is down")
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
	creds := &flaky{Credentials: credstest.New(credential.Credential{Name: "mcp:kb", Token: "kb-token"})}
	servers := kb(mcpServer(t, func(*http.Request, []byte) {}))
	m := withCredentials()
	m.HostHooks.Scope = true
	m.Knowledge = &agenthost.Knowledge{Store: agenthost.Backend{Kind: "memory"}, Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}}}
	s := registrytest.Secrets(searchesKB(t))
	s.Brain = &agenthost.BrainSecrets{}
	e, _ := registered(t, engine.Config{}, m, s, registrytest.Tools{Hooks: credentialsOf(creds, scope)})
	id := create(t, e, session.Create{})

	// Act
	evs := turn(t, e, id, func() error {
		return e.Prompt(t.Context(), id, session.Prompt{Text: "go", MCPServers: servers})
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
// the run's mounts opens with the renewed token, and run_command answers
// with the script's exit code, stdout and stderr.
func TestHostHooks_aSandboxFolderGetsItsTokenFromTheAgentHostOnceItIsRenewed(t *testing.T) {
	t.Parallel()
	// Arrange
	var mu sync.Mutex
	var auths []string
	fx := drivetest.Tree()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		auths = append(auths, r.Header.Get("Authorization"))
		mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer fresh" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		fx.ServeHTTP(w, r)
	}))
	t.Cleanup(api.Close)
	ca := tlstest.NewAuthority(t)
	cert, key := ca.ClientPEM(t)
	workspace := vfs.Tree(vfs.At("drive", vfs.Drive(api.URL+"/", api.Client())))
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("c1", "run_command", `{"script":"printf hello; echo oops >&2; exit 3"}`))
		}
		return openaitest.Text("done")
	})
	creds := credstest.New(credential.Credential{Name: "drive", Provider: mount.ProviderGoogleDrive, Token: "stale"})
	m := withCredentials()
	m.Tools, m.Agents[0].Tools = []agenthost.Tool{registrytest.Tool("run_command")}, []string{"run_command"}
	m.Tools[0].Sandbox, m.Sandbox = true, true
	s := registrytest.Secrets(model)
	s.Sandbox = &agenthost.SandboxSecrets{Supervisors: []agenthost.Supervisor{{Address: sandboxtest.Start(t, ca, supervisor.Config{Workspace: workspace}), CA: ca.PEM(), Cert: cert, Key: key}}}
	e, _ := registered(t, engine.Config{}, m, s, registrytest.Tools{Hooks: credentialsOf(creds, nil), Tools: map[string]func(registrytest.Call){
		"run_command": asks(agenthost.TypeSandboxRun, decoded[agenthost.Script], func(r agenthost.Ran) any { return r }),
	}})
	ctx := t.Context()
	id := create(t, e, session.Create{})
	sub := subscribe(t, e, id)
	auth := session.AuthContext{Bindings: []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "drive", mount.ParamFolderID: "root-a"}}}}
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go", Auth: auth}); err != nil {
		t.Fatal(err)
	}
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventExpired })
	waiting, waitingErr := e.Status(ctx, id)
	creds.Renews(credential.Credential{Name: "drive", Provider: mount.ProviderGoogleDrive, Token: "fresh"})

	// Act
	renewErr := e.Renewed(ctx, id, "drive")
	evs := untilEnd(t, sub)

	// Assert
	if waitingErr != nil || !reflect.DeepEqual(waiting.Expired, &credential.Expired{Credentials: []string{"drive"}}) {
		t.Fatalf("status %+v %v; want the session waiting for drive", waiting, waitingErr)
	}
	if got := results(evs); renewErr != nil || last(evs).Type != session.EventComplete || !slices.Equal(got, []string{"{\n  \"exit\": 3,\n  \"truncated\": false,\n  \"stdout\": \"hello\",\n  \"stderr\": \"oops\\n\"\n}"}) {
		t.Fatalf("renewed %v, then results %q, end %+v; want the script run on the mounted folder", renewErr, got, last(evs))
	}
	mu.Lock()
	defer mu.Unlock()
	get, refresh := credstest.Call{Op: "get", Session: string(id), Name: "drive"}, credstest.Call{Op: "refresh", Session: string(id), Name: "drive"}
	if auths[len(auths)-1] != "Bearer fresh" || !slices.Equal(creds.Calls(), []credstest.Call{get, refresh, get, refresh}) {
		t.Fatalf("Drive got %q, the agent host's credentials %+v; want the renewed token last, each run's get and refresh for the root", auths, creds.Calls())
	}
}
