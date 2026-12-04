package example_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/examples/backend"
	"github.com/ryanaldo34/tacklr/examples/runtime/agent"
	"github.com/ryanaldo34/tacklr/internal/pgtest"
	"github.com/ryanaldo34/tacklr/internal/testkit"
	ledgerpg "github.com/ryanaldo34/tacklr/ledger/postgres"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/sandbox"
	"github.com/ryanaldo34/tacklr/sandbox/sandboxtest"
	"github.com/ryanaldo34/tacklr/session"
	sessionpg "github.com/ryanaldo34/tacklr/session/postgres"
)

const token = "operator-token"

// deployment is the example as cmd/runtime wires it, in one test: the
// engine and the backend over the Postgres ledger and sealed credentials,
// with real sandbox microVMs for run_command when sandboxed.
type deployment struct {
	api       string // the backend's URL
	workspace string // WORKSPACE_DIR
	// restart stops the runtime and starts another at its address, which
	// takes its sessions back from their logs.
	restart func()
}

func deploy(t *testing.T, model tacklr.Model, sandboxed bool) deployment {
	t.Helper()
	ctx := t.Context()
	cfg, err := pgxpool.ParseConfig(pgtest.Conn(t))
	if err != nil {
		t.Fatal(err)
	}
	ledgerpg.Configure(cfg)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	schema := pgtest.Schema(t)
	ledger, err := ledgerpg.New(pool, ledgerpg.Options{Schema: schema})
	if err == nil {
		err = ledger.Setup(ctx)
	}
	if err != nil {
		t.Fatal(err)
	}
	db, err := sessionpg.New(pool, sessionpg.Options{Schema: schema})
	if err == nil {
		err = db.Setup(ctx)
	}
	if err != nil {
		t.Fatal(err)
	}
	sealer, err := session.NewAESGCM(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	opts := agent.Options(model)
	opts.MaxWindowSize = 100_000
	if sandboxed {
		opts.Tools = append(opts.Tools, sandbox.RunCommand(sandboxtest.Client(t, agent.Tree(dir))))
	}
	runtimeCfg := engine.Config{Agent: opts, Ledger: ledger, Secrets: db.Secrets(sealer), Addr: "runtime-1"}

	var current atomic.Pointer[engine.Engine]
	start := func() {
		e, err := engine.New(runtimeCfg)
		if err == nil {
			err = e.Recover(ctx)
		}
		if err != nil {
			t.Fatal(err)
		}
		current.Store(e)
	}
	stop := func() {
		if err := current.Load().Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	}
	start()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backend.New(current.Load(), token).ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		api.Close()
		stop()
	})
	return deployment{api: api.URL, workspace: dir, restart: func() {
		stop()
		start()
	}}
}

// operator is a program of the operator's that drives one session through
// the backend: it follows the session's events and sends its prompts.
type operator struct {
	t      *testing.T
	d      deployment
	id     string
	events chan session.Event
}

func open(t *testing.T, d deployment) *operator {
	t.Helper()
	o := &operator{t: t, d: d}
	var created struct{ ID string }
	if err := json.Unmarshal([]byte(o.send(http.MethodPost, "/sessions", "", http.StatusCreated)), &created); err != nil {
		t.Fatal(err)
	}
	o.id = created.ID
	o.follow()
	return o
}

// follow reads the session's events from now on.
func (o *operator) follow() {
	o.t.Helper()
	events := make(chan session.Event, 256)
	resp := o.request(http.MethodGet, "/sessions/"+o.id+"/events", "")
	go func() {
		defer resp.Body.Close()
		lines := bufio.NewScanner(resp.Body)
		lines.Buffer(nil, 1<<20)
		for lines.Scan() {
			if data, ok := strings.CutPrefix(lines.Text(), "data: "); ok {
				var ev session.Event
				if json.Unmarshal([]byte(data), &ev) == nil {
					events <- ev
				}
			}
		}
	}()
	o.events = events
}

func (o *operator) request(method, path, body string) *http.Response {
	o.t.Helper()
	req, err := http.NewRequestWithContext(o.t.Context(), method, o.d.api+path, strings.NewReader(body))
	if err != nil {
		o.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		o.t.Fatal(err)
	}
	return resp
}

// send sends a request, checks its status and returns its body.
func (o *operator) send(method, path, body string, status int) string {
	o.t.Helper()
	resp := o.request(method, path, body)
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != status {
		o.t.Fatalf("%s %s = %d %s, want %d", method, path, resp.StatusCode, out, status)
	}
	return string(out)
}

func (o *operator) prompt(text string) {
	o.t.Helper()
	body, _ := json.Marshal(map[string]string{"text": text})
	o.send(http.MethodPost, "/sessions/"+o.id+"/prompt", string(body), http.StatusAccepted)
}

// turn reads events until the turn ends or waits on the operator, and
// returns that event and the text of the agent's messages before it.
func (o *operator) turn() (session.Event, string) {
	o.t.Helper()
	var said strings.Builder
	for {
		select {
		case ev := <-o.events:
			switch ev.Type {
			case session.EventComplete, session.EventError, session.EventInterrupt:
				return ev, said.String()
			case session.EventMessage:
				if !ev.Delta {
					said.WriteString(ev.Content)
				}
			}
		case <-time.After(30 * time.Second):
			o.t.Fatal("the turn did not end in 30 seconds")
		}
	}
}

// releases is the model of a releases assistant: it looks a release up
// and answers from the result; asked for a note, it makes a plan, then
// writes the note with run_command; asked what it was asked, it counts the
// questions in its context.
func releases(t *testing.T) tacklr.Model {
	return testkit.HTTPModel(t, func(_ context.Context, msgs []*message.Message, _ []string, ch chan<- tacklr.LLMResponseChunk) {
		last := msgs[len(msgs)-1]
		call := func(name, args string) {
			ch <- tacklr.LLMResponseChunk{Type: session.EventFunctionCall, IsComplete: true,
				ToolCalls: []message.ToolCall{{ID: "fc_" + name, CallID: "call_" + name, Name: name, Arguments: args}}}
		}
		switch {
		case tacklr.IsPlanDocument(last):
			call("run_command", `{"command":"printf 'v2 shipped' > work/notes.txt"}`)
		case last.Role == message.RoleTool && strings.Contains(last.Content, "shipped"):
			ch <- tacklr.LLMResponseChunk{Type: session.EventMessage, Content: "v2 has "}
			ch <- tacklr.LLMResponseChunk{Type: session.EventMessage, Content: "shipped."}
			ch <- tacklr.LLMResponseChunk{Type: session.EventMessage, IsComplete: true}
		case last.Role == message.RoleTool:
			ch <- tacklr.LLMResponseChunk{Type: session.EventMessage, Content: "Saved.", IsComplete: true}
		case last.Content == "status of v2?":
			call("lookup", `{"release":"v2"}`)
		case last.Content == "what did I ask?":
			asked := 0
			for _, m := range msgs {
				if m.Role == message.RoleUser && m.Content == "status of v2?" {
					asked++
				}
			}
			ch <- tacklr.LLMResponseChunk{Type: session.EventMessage, Content: fmt.Sprintf("You asked about v2 %d times.", asked), IsComplete: true}
		default:
			call("create_plan", `{"plan":"Keep a note of v2.","todos":[{"title":"Write the note","status":"pending","description":"notes.txt says v2 shipped."}]}`)
		}
	})
}

// TestExample_anOperatorAsksAboutAReleaseAndSavesANote: through the
// backend, the operator's question runs the agent's own tool and the
// answer streams back. For a note the agent plans, then its run_command
// asks the operator first; once allowed, the sandbox writes the note into
// the session's own directory of the workspace.
func TestExample_anOperatorAsksAboutAReleaseAndSavesANote(t *testing.T) {
	t.Parallel()
	// Arrange
	d := deploy(t, releases(t), true)
	o := open(t, d)

	// Act
	o.prompt("status of v2?")
	answered, said := o.turn()
	o.prompt("save a note")
	asked, _ := o.turn()
	o.send(http.MethodPost, "/sessions/"+o.id+"/resume", fmt.Sprintf(`{"responses":{%q:{"optionId":"allow-once"}}}`, asked.MessageID), http.StatusAccepted)
	saved, _ := o.turn()

	// Assert
	if answered.Type != session.EventComplete || !strings.Contains(said, "v2 has shipped.") {
		t.Fatalf("the question ended %q after %q; want the answer", answered.Type, said)
	}
	note, err := os.ReadFile(filepath.Join(d.workspace, url.PathEscape(o.id), "notes.txt"))
	if asked.Type != session.EventInterrupt || saved.Type != session.EventComplete || err != nil || string(note) != "v2 shipped" {
		t.Fatalf("the note asked %q, then ended %q; the file is %q (%v); want it written once allowed", asked.Type, saved.Type, note, err)
	}
}

// TestExample_anOperatorCancelsAWriteItWasAskedFor: the operator cancels
// the turn while the agent asks to write: the turn ends, the note is not
// written, and the session takes the next question.
func TestExample_anOperatorCancelsAWriteItWasAskedFor(t *testing.T) {
	t.Parallel()
	// Arrange
	d := deploy(t, releases(t), true)
	o := open(t, d)
	o.prompt("save a note")
	asked, _ := o.turn()

	// Act
	o.send(http.MethodPost, "/sessions/"+o.id+"/cancel", "", http.StatusAccepted)
	cancelled, _ := o.turn()
	o.prompt("status of v2?")
	answered, said := o.turn()

	// Assert
	_, noteErr := os.Stat(filepath.Join(d.workspace, url.PathEscape(o.id), "notes.txt"))
	if asked.Type != session.EventInterrupt || cancelled.Type == session.EventInterrupt || !os.IsNotExist(noteErr) {
		t.Fatalf("asked %q, then the cancel ended %q (note: %v); want the turn ended with no note", asked.Type, cancelled.Type, noteErr)
	}
	if answered.Type != session.EventComplete || !strings.Contains(said, "v2 has shipped.") {
		t.Fatalf("the next question ended %q after %q; want the answer", answered.Type, said)
	}
}

// TestExample_aRestartedRuntimeGoesOnWithTheSession: the runtime restarts
// between two turns; the new one takes the session back from its log, and
// the agent's context still holds the earlier question.
func TestExample_aRestartedRuntimeGoesOnWithTheSession(t *testing.T) {
	t.Parallel()
	// Arrange
	d := deploy(t, releases(t), false)
	o := open(t, d)
	o.prompt("status of v2?")
	o.turn()

	// Act
	d.restart()
	o.follow()
	o.prompt("what did I ask?")
	answered, said := o.turn()

	// Assert
	if answered.Type != session.EventComplete || said != "You asked about v2 1 times." {
		t.Fatalf("the question after the restart ended %q after %q; want the earlier question remembered", answered.Type, said)
	}
}
