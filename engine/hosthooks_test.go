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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/internal/testdrive"
	"github.com/ryanaldo34/tacklr/internal/testtls"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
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
	creds := testcreds.New(credential.Credential{Name: "mcp:kb", Token: secret})
	creds.Fail(credential.ErrExpired)
	L := memory.New()
	e, _ := hostedWith(t, engine.Config{Ledger: L}, searchesKB(t), tacklr.AgentHost{Credentials: creds})
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go", MCPServers: kb(url)}); err != nil {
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
	if len(auths) == 0 || slices.ContainsFunc(auths, func(a string) bool { return a != bearer }) || !slices.Equal(creds.Calls(), []testcreds.Call{{Op: "get", Session: string(id), Name: "mcp:kb"}}) {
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

// TestHostHooks_anAgentHostWithoutCredentialsHasEveryCredentialExpired: a
// session of an agent host with no Credentials that connects an MCP
// server with a credential waits for it by name.
func TestHostHooks_anAgentHostWithoutCredentialsHasEveryCredentialExpired(t *testing.T) {
	t.Parallel()
	// Arrange
	e, _ := hosted(t, searchesKB(t), tacklr.AgentHost{})
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)

	// Act
	err := e.Prompt(ctx, id, engine.Prompt{Text: "go", MCPServers: kb("http://127.0.0.1:1/mcp")})
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventExpired })
	st, stErr := e.Status(ctx, id)

	// Assert
	if err != nil || stErr != nil || !reflect.DeepEqual(st.Expired, &credential.Expired{Credentials: []string{"mcp:kb"}}) {
		t.Fatalf("prompt %v, status %+v %v; want the session waiting for mcp:kb", err, st, stErr)
	}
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
	scope := func(context.Context, tacklr.ScopeRequest) (tacklr.KnowledgeScope, error) {
		if asks.Add(1) == 1 {
			return tacklr.KnowledgeScope{}, errors.New("the directory is down")
		}
		return tacklr.KnowledgeScope{Namespace: brain.Namespace{{Name: "org", Value: "acme"}}}, nil
	}
	creds := &flaky{Credentials: testcreds.New(credential.Credential{Name: "mcp:kb", Token: "kb-token"})}
	e, _ := hosted(t, searchesKB(t), tacklr.AgentHost{Credentials: creds, Scope: scope, Knowledge: &tacklr.Knowledge{
		Store: tacklr.KnowledgeBackend{Kind: "memory"}, Namespace: brain.Namespace{{Name: "org", Value: "acme"}},
	}})
	id := create(t, e, engine.CreateSession{})

	// Act
	evs := turn(t, e, id, func() error {
		return e.Prompt(t.Context(), id, engine.Prompt{Text: "go", MCPServers: kb(mcpServer(t, func(*http.Request, []byte) {}))})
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
// the run's mounts opens with the renewed token.
func TestHostHooks_aSandboxFolderGetsItsTokenFromTheAgentHostOnceItIsRenewed(t *testing.T) {
	t.Parallel()
	// Arrange
	var mu sync.Mutex
	var auths []string
	fx := testdrive.Tree()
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
	ca := testtls.NewAuthority(t)
	cert, key := ca.ClientPEM(t)
	workspace := vfs.Tree(vfs.At("drive", vfs.Drive(api.URL+"/", api.Client())))
	supervisors := []tacklr.SandboxSupervisor{{Address: sandboxtest.Start(t, ca, supervisor.Config{Workspace: workspace}), CA: ca.PEM(), Cert: cert, Key: key}}
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("c1", "run_command", `{"command":"true"}`))
		}
		return openaitest.Text("done")
	})
	creds := testcreds.New(credential.Credential{Name: "drive", Provider: mount.ProviderGoogleDrive, Token: "stale"})
	e, _ := hosted(t, m, tacklr.AgentHost{Credentials: creds, Sandbox: &tacklr.Sandbox{Supervisors: supervisors}})
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	auth := engine.AuthContext{Bindings: []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "drive", mount.ParamFolderID: "root-a"}}}}
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go", Auth: auth}); err != nil {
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
	if got := results(evs); renewErr != nil || last(evs).Type != session.EventComplete || len(got) != 1 || !strings.HasPrefix(got[0], "exit=0") {
		t.Fatalf("renewed %v, then results %q, end %+v; want the script run on the mounted folder", renewErr, got, last(evs))
	}
	mu.Lock()
	defer mu.Unlock()
	get, refresh := testcreds.Call{Op: "get", Session: string(id), Name: "drive"}, testcreds.Call{Op: "refresh", Session: string(id), Name: "drive"}
	if auths[len(auths)-1] != "Bearer fresh" || !slices.Equal(creds.Calls(), []testcreds.Call{get, refresh, get, refresh}) {
		t.Fatalf("Drive got %q, the agent host's credentials %+v; want the renewed token last, each run's get and refresh for the root", auths, creds.Calls())
	}
}

// TestHostHooks_aTurnKeepsTheScopeItsFirstStepAsked: the agent host's
// scope is asked once a turn, at its first step, and logged: the turn's
// later steps, a job it queued and the job's run again after its stream
// was lost work in it, though the agent host's answer changed meanwhile,
// and the next turn works in the scope it asks.
func TestHostHooks_aTurnKeepsTheScopeItsFirstStepAsked(t *testing.T) {
	t.Parallel()
	// Arrange
	var asks, recalls atomic.Int32
	turnScope := func(n int32) brain.Namespace {
		return brain.Namespace{{Name: "org", Value: "acme"}, {Name: "turn", Value: strconv.Itoa(int(n))}}
	}
	scope := func(context.Context, tacklr.ScopeRequest) (tacklr.KnowledgeScope, error) {
		return tacklr.KnowledgeScope{Namespace: turnScope(asks.Add(1))}, nil
	}
	notes := tacklr.KnowledgeSearch{Query: "note"}
	found := func(page brain.Page, err error) (string, error) {
		var titles []string
		for o := range page.Results.Objects() {
			titles = append(titles, o.Title)
		}
		return "found: " + strings.Join(titles, ", "), err
	}
	recalling := make(chan struct{})
	note := tacklr.NewTool(tacklr.ToolConfig{Name: "note", Handler: func(_ context.Context, args struct {
		Title  string `json:"title"`
		Recall bool   `json:"recall"`
	}, cc *tacklr.CallContext) (string, error) {
		_, err := tacklr.SideEffect(cc, "save", tacklr.Retry{}, func(ctx context.Context, _ tacklr.Attempt) (brain.RichObject, error) {
			return cc.SaveKnowledge(ctx, tacklr.KnowledgeSave{Object: tacklr.KnowledgeObject{Kind: "note", Title: args.Title, Content: "a note"}})
		})
		if err != nil || !args.Recall {
			return "saved " + args.Title, err
		}
		_, err = cc.Queue("recall", func(ctx context.Context, jc *tacklr.JobContext) (string, error) {
			if recalls.Add(1) == 1 {
				close(recalling)
				<-ctx.Done()
				return "", ctx.Err()
			}
			return found(jc.SearchKnowledge(ctx, notes))
		})
		return "saved " + args.Title, err
	}})
	find := tacklr.NewTool(tacklr.ToolConfig{Name: "find", Handler: func(ctx context.Context, cc *tacklr.CallContext) (string, error) {
		return found(cc.SearchKnowledge(ctx, notes))
	}})
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch last := openaitest.LastMessage(msgs).Content; {
		case last == "go":
			return openaitest.Calls(openaitest.Call("n1", "note", `{"title":"first","recall":true}`))
		case last == "again":
			return openaitest.Calls(openaitest.Call("n2", "note", `{"title":"second"}`))
		case last == "saved second":
			return openaitest.Calls(openaitest.Call("f1", "find", `{}`))
		case strings.HasPrefix(last, "found: ") || strings.Contains(last, "(recall) completed"):
			return openaitest.Text(last)
		}
		return openaitest.Text("waiting")
	})
	L := memory.New()
	e, l := hostedWith(t, engine.Config{Ledger: L}, m, tacklr.AgentHost{Tools: []*tacklr.Tool{note, find}, Scope: scope, Knowledge: &tacklr.Knowledge{
		Store: tacklr.KnowledgeBackend{Kind: "memory"}, Namespace: brain.Namespace{{Name: "org", Value: "acme"}},
		Kinds: brain.KindCatalog{"note": {Kind: "note", Description: "A note."}}, WriteKinds: []string{"note"},
	}})
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-recalling

	// Act
	l.proxy.Cut(callStreams)
	untilEnd(t, sub)
	first, firstErr := e.Status(ctx, id)
	asked := asks.Load()
	second := results(prompt(t, e, id, "again"))

	// Assert
	if firstErr != nil || !strings.HasSuffix(first.Result, "completed:\nfound: first") || asked != 1 || recalls.Load() != 2 {
		t.Fatalf("the first turn ended %q %v after %d scope asks and %d recalls; want the job run again in the turn's scope, asked once", first.Result, firstErr, asked, recalls.Load())
	}
	if !slices.Equal(second, []string{"saved second", "found: second"}) || asks.Load() != 2 {
		t.Fatalf("the second turn's results %q after %d scope asks; want it in the scope it asked", second, asks.Load())
	}
	if st := stateAt(t, L, id, 1<<62); !reflect.DeepEqual(st.Scope, brain.Scope{Namespace: turnScope(2)}) {
		t.Fatalf("the log's scope %+v; want the second turn's", st.Scope)
	}
}
