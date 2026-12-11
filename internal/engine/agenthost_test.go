package engine_test

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/faultproxy"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/testtls"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// hosted is an engine over a memory ledger whose registry an agent host
// (tacklr.Serve) of b registered with (serve), its model on the provider
// at the URL provider.
func hosted(t *testing.T, provider string, b tacklr.AgentHost) (*engine.Engine, linked) {
	t.Helper()
	return hostedWith(t, engine.Config{}, provider, b)
}

// hostedWith is hosted over cfg's ledger or a memory one, at cfg's
// address or proc.
func hostedWith(t *testing.T, cfg engine.Config, provider string, b tacklr.AgentHost) (*engine.Engine, linked) {
	t.Helper()
	l := link(t)
	l.serve(t, provider, b)
	if cfg.Ledger == nil {
		cfg.Ledger = memory.New()
	}
	cfg.Addr, cfg.Registry = cmp.Or(cfg.Addr, "proc"), l.registry
	return start(t, cfg), l
}

// linked is an engine's registry, served over mTLS HTTP/2 behind proxy,
// a fault proxy, and the client TLS an agent host dials it with.
type linked struct {
	registry *registry.Server
	proxy    *faultproxy.Proxy
	tls      *tls.Config
}

// link is a registry served until the test ends.
func link(t *testing.T) linked {
	t.Helper()
	ca := testtls.NewAuthority(t)
	server := ca.ServerConfig(t)
	server.ClientAuth = tls.RequireAndVerifyClientCert
	client := testtls.ClientConfig(t, ca, ca)
	reg := registry.New(registry.Config{})
	srv := httptest.NewUnstartedServer(reg)
	srv.EnableHTTP2 = true
	srv.TLS = server
	srv.StartTLS()
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	return linked{registry: reg, proxy: faultproxy.StartTLS(t, u, server, client), tls: client}
}

// serve runs an agent host of b, named acme, registered through l until
// the test ends or stop hangs it up: its model, unless b has its own, a
// profile main of gpt-4o with an 8192-token window on the provider at the
// URL provider,
// and its agent, unless b has its own, support on main with b's tools. It
// returns once the registration is the active one.
func (l linked) serve(t *testing.T, provider string, b tacklr.AgentHost) (stop func()) {
	t.Helper()
	b.Name = cmp.Or(b.Name, "acme")
	if len(b.Models) == 0 {
		b.Models = []tacklr.ModelProfile{{Name: "main", Kind: "openai", Endpoint: provider, APIKey: "sk-test", Model: "gpt-4o", Window: 8192}}
	}
	if len(b.Agents) == 0 {
		b.Agents = []tacklr.HostedAgent{{Name: "support", Default: true, Model: "main"}}
		for _, tool := range b.Tools {
			b.Agents[0].Tools = append(b.Agents[0].Tools, tool.Name())
		}
	}
	before := l.registry.Active()
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() {
		served <- tacklr.Serve(ctx, tacklr.Link{URL: l.proxy.URL(), TLS: l.tls, Backoff: time.Millisecond}, b)
	}()
	stop = sync.OnceFunc(func() {
		cancel()
		<-served
	})
	t.Cleanup(stop)
	if before != nil {
		<-before.Done()
	}
	if _, err := l.registry.Current(t.Context()); err != nil {
		t.Fatal(err)
	}
	return stop
}

// calls is a tool of the agent host, named name, whose handler is fn.
func calls(name string, fn func(ctx context.Context, cc *tacklr.CallContext) (string, error)) *tacklr.Tool {
	return tacklr.NewTool(tacklr.ToolConfig{Name: name, Handler: fn})
}

// callStreams matches the agent host's call streams.
func callStreams(r *http.Request) bool { return r.URL.Path == agenthost.EndpointCall.Path() }

// TestAgentHost_aToolRunsInItsAgentHostThroughTheEnginesHooks: an agent
// host tool's output reaches the model, its update reaches a live
// subscriber, and its state writes commit for the next call, which reads
// them; a failed call's writes are dropped. A Before in the agent host
// that denies, from the session's user state, fails its call for the
// model, one that fails fails its call, and an After in the agent host
// rewrites a call's result.
func TestAgentHost_aToolRunsInItsAgentHostThroughTheEnginesHooks(t *testing.T) {
	t.Parallel()
	// Arrange
	store := calls("store", func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		cc.EmitUpdate("saving")
		if err := cc.StateSet("plan", "v1"); err != nil {
			return "", err
		}
		plan, _ := cc.StateGet("plan")
		return fmt.Sprintf("saved %v", plan), nil
	})
	doom := calls("doom", func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		cc.StateDelete("plan")
		_ = cc.StateSet("tier", "free")
		return "", errors.New("doomed")
	})
	read := calls("read", func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		plan, _ := cc.StateGet("plan")
		_, tier := cc.StateGet("tier")
		return fmt.Sprintf("plan %v, tier set %v", plan, tier), nil
	})
	audit := tacklr.NewTool(tacklr.ToolConfig{Name: "audit", Handler: func() (string, error) { return "audited", nil },
		Middleware: []tacklr.Middleware{{After: func(_ context.Context, _ tacklr.ToolInvocation, output string) (string, error) {
			return output + " (checked)", nil
		}}}})
	drop := tacklr.NewTool(tacklr.ToolConfig{Name: "drop", Handler: func() (string, error) { return "dropped", nil },
		Middleware: []tacklr.Middleware{{Before: func(_ context.Context, call tacklr.ToolInvocation) (tacklr.Instruction, error) {
			return tacklr.Deny("drops are off for " + string(call.Values["account"])), nil
		}}}})
	wipe := tacklr.NewTool(tacklr.ToolConfig{Name: "wipe", Handler: func() (string, error) { return "wiped", nil },
		Middleware: []tacklr.Middleware{{Before: func(context.Context, tacklr.ToolInvocation) (tacklr.Instruction, error) {
			return tacklr.Instruction{}, errors.New("policy store down")
		}}}})
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch openaitest.LastMessage(msgs).Content {
		case "go":
			return openaitest.Calls(openaitest.Call("s1", "store", `{}`))
		case "saved v1":
			return openaitest.Calls(openaitest.Call("d1", "doom", `{}`))
		case "doom: doomed":
			return openaitest.Calls(openaitest.Call("r1", "read", `{}`))
		case "plan v1, tier set false":
			return openaitest.Calls(openaitest.Call("a1", "audit", `{}`), openaitest.Call("x1", "drop", `{}`), openaitest.Call("w1", "wipe", `{}`))
		}
		return openaitest.Text("done")
	})
	e, _ := hosted(t, m, tacklr.AgentHost{Tools: []*tacklr.Tool{store, doom, read, audit, drop, wipe}})
	id := create(t, e, session.Create{State: map[string]any{"account": "free"}})

	// Act
	evs := prompt(t, e, id, "go")

	// Assert
	updated := slices.ContainsFunc(evs, func(ev session.Event) bool {
		return ev.Type == session.EventToolUpdate && ev.Content == "saving" && ev.MessageID == "s1"
	})
	got := results(evs)
	if !updated || len(got) != 6 || !slices.Equal(got[:3], []string{"saved v1", "doom: doomed", "plan v1, tier set false"}) || last(evs).Type != session.EventComplete {
		t.Fatalf("results %q, update sent %v, end %+v; want the store's output and update, the doom's writes dropped", got, updated, last(evs))
	}
	guarded := slices.Sorted(slices.Values(got[3:]))
	want := []string{"audited (checked)", `drop: denied: drops are off for "free". Do not retry this tool unless the task can proceed another way`, "wipe: policy store down"}
	if !slices.Equal(guarded, want) {
		t.Fatalf("results %q; want %q", guarded, want)
	}
}

// building is an agent host tool, build, that prepares in a side effect and
// queues the job ci, which makes in a side effect and ends with "built";
// it counts each run. Its first run, with stalling set, closes stalling
// once it prepared and waits for its context. The job's first run, with
// hang set, closes making once it made and waits for its context; its
// second closes again.
type building struct {
	prepared, made, builds, jobs atomic.Int32
	hang                         bool
	stalling, making, again      chan struct{}
}

func (b *building) tool() *tacklr.Tool {
	return calls("build", func(ctx context.Context, cc *tacklr.CallContext) (string, error) {
		n := b.builds.Add(1)
		if _, err := tacklr.SideEffect(cc, "prepare", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int32, error) { return b.prepared.Add(1), nil }); err != nil {
			return "", err
		}
		if n == 1 && b.stalling != nil {
			close(b.stalling)
			<-ctx.Done()
			return "", ctx.Err()
		}
		job, err := cc.Queue("ci", func(ctx context.Context, jc *tacklr.JobContext) (string, error) {
			if _, err := tacklr.SideEffect(jc, "make", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int32, error) { return b.made.Add(1), nil }); err != nil {
				return "", err
			}
			switch n := b.jobs.Add(1); {
			case n == 1 && b.hang:
				close(b.making)
				<-ctx.Done()
				return "", ctx.Err()
			case n == 2 && b.again != nil:
				close(b.again)
			}
			return "built", nil
		})
		return "queued " + job.ID, err
	})
}

// waitsForTheJob is a model that calls build on "go", and answers once
// the job's end arrived.
func waitsForTheJob(t *testing.T) string {
	return openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch content := openaitest.LastMessage(msgs).Content; {
		case content == "go":
			return openaitest.Calls(openaitest.Call("b1", "build", `{}`))
		case strings.HasPrefix(content, "Job "):
			return openaitest.Text("done")
		}
		return openaitest.Text("waiting")
	})
}

// TestAgentHost_aCallOrJobWhoseStreamIsLostRunsAgainWithItsRecords: a
// call whose stream is lost after its side effect ended runs again on a
// new stream, and so does, from its call, a job whose stream is lost;
// there the call's and the job's side effects return their records.
func TestAgentHost_aCallOrJobWhoseStreamIsLostRunsAgainWithItsRecords(t *testing.T) {
	t.Parallel()
	// Arrange
	b := &building{hang: true, stalling: make(chan struct{}), making: make(chan struct{})}
	e, l := hosted(t, waitsForTheJob(t), tacklr.AgentHost{Tools: []*tacklr.Tool{b.tool()}})
	id := create(t, e, session.Create{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-b.stalling

	// Act
	l.proxy.Cut(callStreams)
	<-b.making
	l.proxy.Cut(callStreams)
	evs := untilEnd(t, sub)

	// Assert
	answered := slices.ContainsFunc(evs, func(ev session.Event) bool {
		return ev.Type == session.EventMessage && !ev.Delta && ev.Content == "done"
	})
	if !answered || b.builds.Load() != 3 || b.jobs.Load() != 2 || b.prepared.Load() != 1 || b.made.Load() != 1 {
		t.Fatalf("answered %v after %d builds, %d job runs, %d prepares, %d makes; want the job run again with its records", answered, b.builds.Load(), b.jobs.Load(), b.prepared.Load(), b.made.Load())
	}
}

// TestAgentHost_stoppingTheJobsCancelsEachJobInTheAgentHost: an interrupt that
// stops the session's jobs cancels the context of each job that runs in
// the agent host.
func TestAgentHost_stoppingTheJobsCancelsEachJobInTheAgentHost(t *testing.T) {
	t.Parallel()
	// Arrange
	running, stopped := make(chan struct{}, 2), make(chan string, 2)
	hang := func(key string) func(context.Context, *tacklr.JobContext) (string, error) {
		return func(ctx context.Context, _ *tacklr.JobContext) (string, error) {
			running <- struct{}{}
			<-ctx.Done()
			stopped <- key
			return "", ctx.Err()
		}
	}
	build := calls("build", func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		for _, key := range []string{"ci", "lint"} {
			if _, err := cc.Queue(key, hang(key)); err != nil {
				return "", err
			}
		}
		return "queued", nil
	})
	e, _ := hosted(t, waitsForTheJob(t), tacklr.AgentHost{Tools: []*tacklr.Tool{build}})
	ctx := t.Context()
	id := create(t, e, session.Create{})
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-running
	<-running

	// Act
	err := e.Interrupt(ctx, id, session.Interrupt{StopJobs: true})
	got := []string{<-stopped, <-stopped}

	// Assert
	slices.Sort(got)
	if err != nil || !slices.Equal(got, []string{"ci", "lint"}) {
		t.Fatalf("interrupt %v, stopped %q; want both jobs cancelled", err, got)
	}
}

// TestAgentHost_aJobWhoseEndTheLedgerRefusedRunsAgainWithItsRecords: a job
// whose end the ledger refused runs again from its call, with the call's
// and the job's side effects returning their records, until its end is
// logged.
func TestAgentHost_aJobWhoseEndTheLedgerRefusedRunsAgainWithItsRecords(t *testing.T) {
	t.Parallel()
	// Arrange
	var down atomic.Bool
	down.Store(true)
	store := refusing(func(_ session.ID, e ledger.Entry) bool {
		return down.Load() && e.Kind == "wake" && bytes.Contains(e.Value, []byte("built"))
	})
	b := &building{again: make(chan struct{})}
	e, _ := hostedWith(t, engine.Config{Ledger: store}, waitsForTheJob(t), tacklr.AgentHost{Tools: []*tacklr.Tool{b.tool()}})
	id := create(t, e, session.Create{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-b.again

	// Act
	down.Store(false)
	evs := untilEnd(t, sub)

	// Assert
	answered := slices.ContainsFunc(evs, func(ev session.Event) bool {
		return ev.Type == session.EventMessage && !ev.Delta && ev.Content == "done"
	})
	if !answered || b.jobs.Load() < 2 || b.prepared.Load() != 1 || b.made.Load() != 1 {
		t.Fatalf("answered %v after %d job runs, %d prepares, %d makes; want the job run again with its records", answered, b.jobs.Load(), b.prepared.Load(), b.made.Load())
	}
}
