package engine_test

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/engine"
	"github.com/ryanaldo34/tacklr/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/faultproxy"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
	"github.com/ryanaldo34/tacklr/internal/testtls"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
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

// TestAgentHost_aCallsOutputWritesAndUpdatesReachTheSession: an agent host tool's
// output reaches the model, its update reaches a live subscriber, and its
// state writes commit for the next call, which reads them; a failed call's
// writes are dropped.
func TestAgentHost_aCallsOutputWritesAndUpdatesReachTheSession(t *testing.T) {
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
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch openaitest.LastMessage(msgs).Content {
		case "go":
			return openaitest.Calls(openaitest.Call("s1", "store", `{}`))
		case "saved v1":
			return openaitest.Calls(openaitest.Call("d1", "doom", `{}`))
		case "doom: doomed":
			return openaitest.Calls(openaitest.Call("r1", "read", `{}`))
		}
		return openaitest.Text("done")
	})
	e, _ := hosted(t, m, tacklr.AgentHost{Tools: []*tacklr.Tool{store, doom, read}})
	id := create(t, e, engine.CreateSession{})

	// Act
	evs := prompt(t, e, id, "go")

	// Assert
	updated := slices.ContainsFunc(evs, func(ev session.Event) bool {
		return ev.Type == session.EventToolUpdate && ev.Content == "saving" && ev.MessageID == "s1"
	})
	if got := results(evs); !updated || !slices.Equal(got, []string{"saved v1", "doom: doomed", "plan v1, tier set false"}) || last(evs).Type != session.EventComplete {
		t.Fatalf("results %q, update sent %v, end %+v; want the store's output and update, the doom's writes dropped", got, updated, last(evs))
	}
}

// TestAgentHost_aSideEffectsRecordReturnsOnTheRerunAfterItsStreamIsLost: a
// call whose stream is lost after its side effect ended runs again on a
// new stream, where the side effect returns its record without running.
func TestAgentHost_aSideEffectsRecordReturnsOnTheRerunAfterItsStreamIsLost(t *testing.T) {
	t.Parallel()
	// Arrange
	var charged, runs atomic.Int32
	recorded := make(chan struct{})
	charge := calls("charge", func(ctx context.Context, cc *tacklr.CallContext) (string, error) {
		n, err := tacklr.SideEffect(cc, "charge", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int32, error) { return charged.Add(1), nil })
		if err != nil || runs.Add(1) > 1 {
			return fmt.Sprintf("charge %d", n), err
		}
		close(recorded)
		<-ctx.Done()
		return "", ctx.Err()
	})
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("c1", "charge", `{}`))
		}
		return openaitest.Text("done")
	})
	e, l := hosted(t, m, tacklr.AgentHost{Tools: []*tacklr.Tool{charge}})
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-recorded

	// Act
	l.proxy.Cut(callStreams)
	evs := untilEnd(t, sub)

	// Assert
	if got := results(evs); !slices.Equal(got, []string{"charge 1"}) || charged.Load() != 1 || runs.Load() != 2 {
		t.Fatalf("results %q after %d charges in %d runs; want one charge, whose record the rerun returned", got, charged.Load(), runs.Load())
	}
}

// TestAgentHost_theEngineDecidesWhatFollowsAFailedAttempt: an attempt that
// fails with a kind its Retry runs again runs again after the backoff,
// one of any other kind ends the side effect with its error for the
// tool, and one of a kind in FailOn fails the call whatever the tool
// returns.
func TestAgentHost_theEngineDecidesWhatFollowsAFailedAttempt(t *testing.T) {
	t.Parallel()
	// Arrange
	failures := map[string][]error{
		"flaky":   {fmt.Errorf("gateway: %w", tacklr.ErrNetwork)},
		"invalid": {fmt.Errorf("bad card: %w", tacklr.ErrInvalid)},
		"broken":  {fmt.Errorf("ledger down: %w", tacklr.ErrFailed)},
	}
	var attempts [3]atomic.Int32
	charge := tacklr.NewTool(tacklr.ToolConfig{Name: "charge", Access: tacklr.ToolReadAccess, Handler: func(_ context.Context, args struct {
		Card string `json:"card"`
	}, cc *tacklr.CallContext) (string, error) {
		i := slices.Index([]string{"flaky", "invalid", "broken"}, args.Card)
		retry := tacklr.Retry{Attempts: 2, Backoff: time.Millisecond, RetryOn: []tacklr.ErrorKind{tacklr.KindNetwork}}
		_, err := tacklr.SideEffect(cc, "charge", retry, func(context.Context, tacklr.Attempt) (string, error) {
			if n := int(attempts[i].Add(1)); n <= len(failures[args.Card]) {
				return "", failures[args.Card][n-1]
			}
			return "ok", nil
		})
		if err != nil && args.Card == "invalid" {
			return "", err
		}
		return "charged " + args.Card, nil
	}})
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(
				openaitest.Call("c1", "charge", `{"card":"flaky"}`),
				openaitest.Call("c2", "charge", `{"card":"invalid"}`),
				openaitest.Call("c3", "charge", `{"card":"broken"}`),
			)
		}
		return openaitest.Text("done")
	})
	e, _ := hosted(t, m, tacklr.AgentHost{Tools: []*tacklr.Tool{charge}})
	id := create(t, e, engine.CreateSession{})

	// Act
	evs := prompt(t, e, id, "go")

	// Assert
	want := []string{"charged flaky", "charge: bad card: invalid", "charge: ledger down: failed"}
	got := results(evs)
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) || attempts[0].Load() != 2 || attempts[1].Load() != 1 || attempts[2].Load() != 1 {
		t.Fatalf("results %q after attempts %d, %d, %d; want %q", got, attempts[0].Load(), attempts[1].Load(), attempts[2].Load(), want)
	}
}

// TestAgentHost_aCallWhoseCredentialsLapsedWaitsForTheirRenewal: a side
// effect whose credentials expired and cannot refresh stops its call,
// whose session waits for the credential it names, and runs again once
// the host renewed it.
func TestAgentHost_aCallWhoseCredentialsLapsedWaitsForTheirRenewal(t *testing.T) {
	t.Parallel()
	// Arrange
	creds := testcreds.New(credential.Credential{Name: "crm", Token: "stale"})
	sync := calls("sync", func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		return tacklr.SideEffect(cc, "sync", tacklr.Retry{}, func(ctx context.Context, at tacklr.Attempt) (string, error) {
			c, err := at.Credential(ctx, "crm")
			if err == nil && c.Token != "fresh" {
				return "", fmt.Errorf("crm refused the token: %w", credential.ErrExpired)
			}
			return "synced with " + c.Token, err
		})
	})
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("s1", "sync", `{}`))
		}
		return openaitest.Text("done")
	})
	e, _ := hosted(t, m, tacklr.AgentHost{Tools: []*tacklr.Tool{sync}, Credentials: creds})
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventExpired })
	waiting, waitingErr := e.Status(ctx, id)
	creds.Renews(credential.Credential{Name: "crm", Token: "fresh"})

	// Act
	renewErr := e.Renewed(ctx, id, "crm")
	evs := untilEnd(t, sub)

	// Assert
	if waitingErr != nil || !reflect.DeepEqual(waiting.Expired, &credential.Expired{Credentials: []string{"crm"}}) {
		t.Fatalf("status %+v %v; want the session waiting for crm", waiting, waitingErr)
	}
	if got := results(evs); renewErr != nil || !slices.Equal(got, []string{"synced with fresh"}) {
		t.Fatalf("renewed %v, then results %q; want the call run again with the renewed token", renewErr, got)
	}
}

// TestAgentHost_anInterruptCancelsTheHandlerAndFailsTheCall: an interrupt
// while the engine waits the backoff of a side effect's failed attempt,
// which a subscriber sees as it starts, cancels the handler, whose side
// effect runs no further attempt, and the call ends interrupted.
func TestAgentHost_anInterruptCancelsTheHandlerAndFailsTheCall(t *testing.T) {
	t.Parallel()
	// Arrange
	var attempts atomic.Int32
	cancelled := make(chan error, 1)
	block := calls("block", func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		_, err := tacklr.SideEffect(cc, "fetch", tacklr.Retry{Attempts: 2, Backoff: time.Hour}, func(context.Context, tacklr.Attempt) (string, error) {
			attempts.Add(1)
			return "", fmt.Errorf("gateway: %w", tacklr.ErrNetwork)
		})
		cancelled <- err
		return "", err
	})
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("b1", "block", `{}`))
		}
		return openaitest.Text("done")
	})
	e, _ := hosted(t, m, tacklr.AgentHost{Tools: []*tacklr.Tool{block}})
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	retrying := until(t, sub, func(ev session.Event) bool { return ev.Type == session.EventRetrying })

	// Act
	interruptErr := e.Interrupt(ctx, id, engine.Interrupt{})
	var evs []session.Event
	until(t, sub, func(ev session.Event) bool {
		evs = append(evs, ev)
		return ev.Type == session.EventInterrupted
	})
	handlerErr := <-cancelled

	// Assert
	want := session.Retrying{Key: "fetch", Attempt: 1, Wait: 30 * time.Second, Kind: string(tacklr.KindNetwork)}
	if retrying.MessageID != "b1" || retrying.Retrying == nil || *retrying.Retrying != want {
		t.Fatalf("retrying %+v of call %q; want %+v of b1", retrying.Retrying, retrying.MessageID, want)
	}
	if got := results(evs); interruptErr != nil || !slices.Equal(got, []string{"block: interrupted by the user"}) || handlerErr == nil || attempts.Load() != 1 {
		t.Fatalf("interrupt %v, results %q, the side effect ended %v after %d attempts; want one attempt, then the call interrupted", interruptErr, got, handlerErr, attempts.Load())
	}
}

// TestAgentHost_aCallPastItsToolsTimeoutIsACorrection: a call that runs past
// its tool's timeout ends with a correction for the model.
func TestAgentHost_aCallPastItsToolsTimeoutIsACorrection(t *testing.T) {
	t.Parallel()
	// Arrange
	slow := tacklr.NewTool(tacklr.ToolConfig{Name: "slow", Timeout: time.Second, Handler: func(ctx context.Context) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}})
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("s1", "slow", `{}`))
		}
		return openaitest.Text("done")
	})
	e, _ := hosted(t, m, tacklr.AgentHost{Tools: []*tacklr.Tool{slow}})
	id := create(t, e, engine.CreateSession{})

	// Act
	evs := prompt(t, e, id, "go")

	// Assert
	if got := results(evs); len(got) != 1 || !strings.HasPrefix(got[0], "slow: timed out after 1s") {
		t.Fatalf("results %q; want the timeout's correction", got)
	}
}

// building is an agent host tool, build, that prepares in a side effect and
// queues the job ci, which makes in a side effect and ends with "built";
// it counts each run. The job's first run, with hang set, closes making
// once it made and waits for its context; its second closes again.
type building struct {
	prepared, made, builds, jobs atomic.Int32
	hang                         bool
	making, again                chan struct{}
}

func (b *building) tool() *tacklr.Tool {
	return calls("build", func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		b.builds.Add(1)
		if _, err := tacklr.SideEffect(cc, "prepare", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int32, error) { return b.prepared.Add(1), nil }); err != nil {
			return "", err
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

// TestAgentHost_aQueuedJobRunsOnItsCallsStreamAndItsEndArrives: a job an
// agent host tool queued runs on its call's stream once the call is logged,
// and its end arrives as a message.
func TestAgentHost_aQueuedJobRunsOnItsCallsStreamAndItsEndArrives(t *testing.T) {
	t.Parallel()
	// Arrange
	b := &building{}
	m := waitsForTheJob(t)
	e, _ := hosted(t, m, tacklr.AgentHost{Tools: []*tacklr.Tool{b.tool()}})
	id := create(t, e, engine.CreateSession{})

	// Act
	evs := prompt(t, e, id, "go")

	// Assert
	answered := slices.ContainsFunc(evs, func(ev session.Event) bool {
		return ev.Type == session.EventMessage && !ev.Delta && ev.Content == "done"
	})
	if got := results(evs); len(got) != 1 || got[0] != fmt.Sprintf("queued %s/b1/ci", id) || !answered || b.made.Load() != 1 {
		t.Fatalf("results %q, answered %v after %d makes; want the job queued, made once, and its end answered", got, answered, b.made.Load())
	}
}

// TestAgentHost_aJobWhoseStreamIsLostRunsAgainWithItsRecords: a job whose
// stream is lost runs again from its call on a new stream, where the
// call's and the job's side effects return their records.
func TestAgentHost_aJobWhoseStreamIsLostRunsAgainWithItsRecords(t *testing.T) {
	t.Parallel()
	// Arrange
	b := &building{hang: true, making: make(chan struct{})}
	e, l := hosted(t, waitsForTheJob(t), tacklr.AgentHost{Tools: []*tacklr.Tool{b.tool()}})
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-b.making

	// Act
	l.proxy.Cut(callStreams)
	evs := untilEnd(t, sub)

	// Assert
	answered := slices.ContainsFunc(evs, func(ev session.Event) bool {
		return ev.Type == session.EventMessage && !ev.Delta && ev.Content == "done"
	})
	if !answered || b.builds.Load() != 2 || b.jobs.Load() != 2 || b.prepared.Load() != 1 || b.made.Load() != 1 {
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
	id := create(t, e, engine.CreateSession{})
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-running
	<-running

	// Act
	err := e.Interrupt(ctx, id, engine.Interrupt{StopJobs: true})
	got := []string{<-stopped, <-stopped}

	// Assert
	slices.Sort(got)
	if err != nil || !slices.Equal(got, []string{"ci", "lint"}) {
		t.Fatalf("interrupt %v, stopped %q; want both jobs cancelled", err, got)
	}
}

// TestAgentHost_aSideEffectKeyUsedTwiceFailsTheCall: a call whose run uses a
// side effect's key twice fails.
func TestAgentHost_aSideEffectKeyUsedTwiceFailsTheCall(t *testing.T) {
	t.Parallel()
	// Arrange
	twice := calls("twice", func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		for range 2 {
			if _, err := tacklr.SideEffect(cc, "send", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (string, error) { return "sent", nil }); err != nil {
				return "", err
			}
		}
		return "sent twice", nil
	})
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("t1", "twice", `{}`))
		}
		return openaitest.Text("done")
	})
	e, _ := hosted(t, m, tacklr.AgentHost{Tools: []*tacklr.Tool{twice}})
	id := create(t, e, engine.CreateSession{})

	// Act
	evs := prompt(t, e, id, "go")

	// Assert
	if got := results(evs); len(got) != 1 || !strings.Contains(got[0], `side effect "send" ran twice`) {
		t.Fatalf("results %q; want the call failed for the key used twice", got)
	}
}

// TestAgentHost_aJobWhoseEndTheLedgerRefusedRunsAgainWithItsRecords: a job
// whose end the ledger refused runs again from its call, with the call's
// and the job's side effects returning their records, until its end is
// logged.
func TestAgentHost_aJobWhoseEndTheLedgerRefusedRunsAgainWithItsRecords(t *testing.T) {
	t.Parallel()
	// Arrange
	store, pool, schema := pgLedger(t)
	restore := refuse(t, pool, schema, "job_end", "kind = 'wake' AND convert_from(value, 'UTF8') LIKE '%built%'")
	b := &building{again: make(chan struct{})}
	e, _ := hostedWith(t, engine.Config{Ledger: store}, waitsForTheJob(t), tacklr.AgentHost{Tools: []*tacklr.Tool{b.tool()}})
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-b.again

	// Act
	restore()
	evs := untilEnd(t, sub)

	// Assert
	answered := slices.ContainsFunc(evs, func(ev session.Event) bool {
		return ev.Type == session.EventMessage && !ev.Delta && ev.Content == "done"
	})
	if !answered || b.jobs.Load() < 2 || b.prepared.Load() != 1 || b.made.Load() != 1 {
		t.Fatalf("answered %v after %d job runs, %d prepares, %d makes; want the job run again with its records", answered, b.jobs.Load(), b.prepared.Load(), b.made.Load())
	}
}

// TestAgentHost_middlewareInTheAgentHostDecidesWhatACallDoes: a Before in the
// agent host that denies, from the session's user state, fails its call for
// the model, one that fails fails its call, one that asks parks its call
// until the user answers, whose always-answer the engine remembers for the
// tool's next call, and an After in the agent host rewrites a call's result.
func TestAgentHost_middlewareInTheAgentHostDecidesWhatACallDoes(t *testing.T) {
	t.Parallel()
	// Arrange
	deploy := tacklr.NewTool(tacklr.ToolConfig{Name: "deploy", Handler: func() (string, error) { return "deployed", nil },
		Middleware: []tacklr.Middleware{{Before: func(context.Context, tacklr.ToolInvocation) (tacklr.Instruction, error) {
			return tacklr.Ask("deploys need a human"), nil
		}, After: func(_ context.Context, _ tacklr.ToolInvocation, output string) (string, error) {
			return output + " (audited)", nil
		}}}})
	drop := tacklr.NewTool(tacklr.ToolConfig{Name: "drop", Handler: func() (string, error) { return "dropped", nil },
		Middleware: []tacklr.Middleware{{Before: func(_ context.Context, call tacklr.ToolInvocation) (tacklr.Instruction, error) {
			return tacklr.Deny("drops are off for " + string(call.State.Values["tier"])), nil
		}}}})
	wipe := tacklr.NewTool(tacklr.ToolConfig{Name: "wipe", Handler: func() (string, error) { return "wiped", nil },
		Middleware: []tacklr.Middleware{{Before: func(context.Context, tacklr.ToolInvocation) (tacklr.Instruction, error) {
			return tacklr.Instruction{}, errors.New("policy store down")
		}}}})
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch openaitest.LastMessage(msgs).Content {
		case "go":
			return openaitest.Calls(openaitest.Call("d1", "deploy", `{}`), openaitest.Call("x1", "drop", `{}`), openaitest.Call("w1", "wipe", `{}`))
		case "again":
			return openaitest.Calls(openaitest.Call("d2", "deploy", `{}`))
		}
		return openaitest.Text("done")
	})
	e, _ := hosted(t, m, tacklr.AgentHost{Tools: []*tacklr.Tool{deploy, drop, wipe}})
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{State: map[string]any{"tier": "free"}})
	asked := prompt(t, e, id, "go")

	// Act
	answered := turn(t, e, id, func() error {
		return e.Resume(ctx, id, engine.Resume{CallID: "d1", Answer: session.Answer{Option: session.AllowAlways}})
	})
	again := prompt(t, e, id, "again")

	// Assert
	got := results(asked)
	slices.Sort(got)
	want := []string{`drop: denied: drops are off for "free". Do not retry this tool unless the task can proceed another way`, "wipe: policy store down"}
	if ask := last(asked).Ask; ask == nil || ask.Permission == nil || ask.Permission.Reason != "deploys need a human" || !slices.Equal(got, want) {
		t.Fatalf("results %q, then %+v; want %q and the deploy asked", got, last(asked), want)
	}
	for _, evs := range [][]session.Event{answered, again} {
		if !slices.Equal(results(evs), []string{"deployed (audited)"}) || last(evs).Type != session.EventComplete {
			t.Fatalf("results %q, ended %+v; want the deploy run and audited, as the user allowed always", results(evs), last(evs))
		}
	}
}

// TestAgentHost_anAgentConnectsTheAgentHostsMCPServersWithTheirSecretHeaders: a
// session of an agent host's agent calls the tools of the MCP servers it lists,
// which the engine connects with the agent host's secret headers.
func TestAgentHost_anAgentConnectsTheAgentHostsMCPServersWithTheirSecretHeaders(t *testing.T) {
	t.Parallel()
	// Arrange
	tenants := make(chan string, 1)
	kb := tacklr.HostedMCP{
		Server: session.MCPServer{Type: session.MCPHTTP, Name: "kb", URL: mcpServer(t, func(r *http.Request, _ []byte) {
			select {
			case tenants <- r.Header.Get("X-Tenant"):
			default:
			}
		}),
			Headers: []session.MCPHeader{{Name: "X-Tenant", Value: "acme"}}},
		Retry: &tacklr.Retry{Attempts: 2},
	}
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(message.ToolCall{ID: "k1", Name: "search", Namespace: "kb", Arguments: `{}`})
		}
		return openaitest.Text("done")
	})
	agents := []tacklr.HostedAgent{{Name: "support", Default: true, Model: "main", MCP: []string{"kb"}}}
	e, _ := hosted(t, m, tacklr.AgentHost{MCP: []tacklr.HostedMCP{kb}, Agents: agents})
	id := create(t, e, engine.CreateSession{})

	// Act
	evs := prompt(t, e, id, "go")

	// Assert
	if !slices.Equal(results(evs), []string{"found"}) || last(evs).Type != session.EventComplete {
		t.Fatalf("results %q, ended %+v; want the MCP server's answer", results(evs), last(evs))
	}
	if tenant := <-tenants; tenant != "acme" {
		t.Fatalf("the MCP server got tenant %q; want the agent host's header", tenant)
	}
}

// TestAgentHost_anAskParksTheCallWhichRunsAgainWithTheAnswer: an agent host tool
// that asks its user parks its call, and the user's answer runs it again
// from the top, where its side effect returns its record and Ask the
// answer.
func TestAgentHost_anAskParksTheCallWhichRunsAgainWithTheAnswer(t *testing.T) {
	t.Parallel()
	// Arrange
	var looked, runs atomic.Int32
	pick := calls("pick", func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		runs.Add(1)
		n, err := tacklr.SideEffect(cc, "look", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int32, error) { return looked.Add(1), nil })
		if err != nil {
			return "", err
		}
		choices := []string{"Ops", "Sales"}
		ans, err := cc.Ask(session.QuestionAsk{Text: "Which account?", Choices: choices})
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("picked %s after look %d", choices[*ans.Choice], n), nil
	})
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("p1", "pick", `{}`))
		}
		return openaitest.Text("done")
	})
	e, _ := hosted(t, m, tacklr.AgentHost{Tools: []*tacklr.Tool{pick}})
	id := create(t, e, engine.CreateSession{})
	asked := prompt(t, e, id, "go")

	// Act
	evs := turn(t, e, id, func() error {
		return e.Resume(t.Context(), id, engine.Resume{CallID: "p1", Answer: session.Answer{Choice: new(1)}})
	})

	// Assert
	if ask := last(asked).Ask; ask == nil || ask.Question == nil || ask.Question.Text != "Which account?" || !slices.Equal(ask.Question.Choices, []string{"Ops", "Sales"}) {
		t.Fatalf("the turn ended %+v; want the question asked", last(asked))
	}
	if got := results(evs); !slices.Equal(got, []string{"picked Sales after look 1"}) || runs.Load() != 2 || looked.Load() != 1 {
		t.Fatalf("results %q after %d runs, %d looks; want the call run again with the answer and the look's record", got, runs.Load(), looked.Load())
	}
}

// TestAgentHost_anAgentHostToolSetsThePlanWhoseEffectsApplyToTheWindow: an agent host
// tool's plan installs the plan in the window, and the next call reads it
// and completes a todo with a handoff, which rebuilds the window for the
// next open todo.
func TestAgentHost_anAgentHostToolSetsThePlanWhoseEffectsApplyToTheWindow(t *testing.T) {
	t.Parallel()
	// Arrange
	plan := calls("plan", func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		todos := []tacklr.Todo{{Title: "a", Status: tacklr.TodoStatusInProgress}, {Title: "b", Status: tacklr.TodoStatusPending}}
		return "planned", cc.SetPlan(tacklr.Plan{Todos: todos, Document: "the plan"}, tacklr.PlanEffectInstall)
	})
	advance := calls("advance", func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		p := cc.Plan()
		p.Todos[0].Status, p.Todos[1].Status = tacklr.TodoStatusCompleted, tacklr.TodoStatusInProgress
		return fmt.Sprintf("advanced %q", p.Document), cc.SetPlan(p, tacklr.PlanEffectHandoff)
	})
	var windows [][]string
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		last := openaitest.LastMessage(msgs)
		var window []string
		for _, msg := range msgs[1:] {
			window = append(window, msg.Content)
		}
		switch {
		case last.Content == "go":
			return openaitest.Calls(openaitest.Call("p1", "plan", `{}`))
		case strings.Contains(last.Content, "produce a handoff"):
			return openaitest.Text("the handoff")
		case strings.HasSuffix(last.Content, "the plan"):
			windows = append(windows, window)
			return openaitest.Calls(openaitest.Call("a1", "advance", `{}`))
		}
		windows = append(windows, window)
		return openaitest.Text("done")
	})
	e, _ := hosted(t, m, tacklr.AgentHost{Tools: []*tacklr.Tool{plan, advance}})
	id := create(t, e, engine.CreateSession{})

	// Act
	evs := prompt(t, e, id, "go")

	// Assert
	var plans []string
	for _, ev := range evs {
		if ev.Type == session.EventPlanUpdate {
			plans = append(plans, string(ev.Data))
		}
	}
	wantPlans := []string{
		`[{"title":"a","status":"in_progress","description":""},{"title":"b","status":"pending","description":""}]`,
		`[{"title":"a","status":"completed","description":""},{"title":"b","status":"in_progress","description":""}]`,
	}
	if got := results(evs); !slices.Equal(got, []string{"planned", `advanced "the plan"`}) || !slices.Equal(plans, wantPlans) || last(evs).Type != session.EventComplete {
		t.Fatalf("results %q, plans %q; want the plan set, read and advanced", got, plans)
	}
	if len(windows) != 2 || len(windows[0]) != 2 || windows[0][0] != "go" || !slices.Contains(windows[1], "the handoff") {
		t.Fatalf("windows %q; want the plan installed after the goal, then the handoff", windows)
	}
}

// TestAgentHost_anAgentHostToolSpawnsSpecialistsThatRunTheAgentHostsTools: an agent host
// tool that spawns a specialist and blocks gets the specialist's output,
// which the specialist's session made with the agent host's tools; one that
// does not block returns at once, and the next call lists the running
// specialist and cancels it.
func TestAgentHost_anAgentHostToolSpawnsSpecialistsThatRunTheAgentHostsTools(t *testing.T) {
	t.Parallel()
	// Arrange
	hanging, stopped := make(chan struct{}), make(chan struct{})
	delegate := tacklr.NewTool(tacklr.ToolConfig{Name: "delegate", Handler: func(args struct {
		Task  string `json:"task"`
		Block bool   `json:"block"`
	}, cc *tacklr.CallContext) (string, error) {
		job, err := cc.Spawn(tacklr.Spawn{Specialist: "researcher", Task: args.Task, Block: args.Block})
		return "started " + job.Name, err
	}})
	kids := calls("kids", func(_ context.Context, cc *tacklr.CallContext) (string, error) {
		var names []string
		for _, j := range cc.Children() {
			if err := cc.CancelChild(j.ID); err != nil {
				return "", err
			}
			names = append(names, j.Name)
		}
		return fmt.Sprintf("cancelled %v", names), nil
	})
	dig := calls("dig", func(context.Context, *tacklr.CallContext) (string, error) { return "dug", nil })
	hang := calls("hang", func(ctx context.Context, _ *tacklr.CallContext) (string, error) {
		close(hanging)
		<-ctx.Done()
		close(stopped)
		return "", ctx.Err()
	})
	m := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch openaitest.LastMessage(msgs).Content {
		case "go":
			return openaitest.Calls(openaitest.Call("g1", "delegate", `{"task":"dig deep","block":true}`))
		case "dig deep":
			return openaitest.Calls(openaitest.Call("d1", "dig", `{}`))
		case "dug":
			return openaitest.Text("found it")
		case "async":
			return openaitest.Calls(openaitest.Call("g2", "delegate", `{"task":"wait","block":false}`))
		case "wait":
			return openaitest.Calls(openaitest.Call("h1", "hang", `{}`))
		case "started researcher":
			<-hanging
			return openaitest.Calls(openaitest.Call("k1", "kids", `{}`))
		}
		return openaitest.Text("done")
	})
	b := tacklr.AgentHost{
		Tools:       []*tacklr.Tool{delegate, kids, dig, hang},
		Agents:      []tacklr.HostedAgent{{Name: "support", Default: true, Model: "main", Tools: []string{"delegate", "kids"}, Specialists: []string{"researcher"}}},
		Specialists: []tacklr.HostedSpecialist{{Name: "researcher", Model: "main", Instructions: "Research.", Tools: []string{"dig", "hang"}}},
	}
	e, _ := hosted(t, m, b)
	id := create(t, e, engine.CreateSession{})

	// Act
	blocking := prompt(t, e, id, "go")
	async := prompt(t, e, id, "async")
	<-stopped

	// Assert
	if got := results(blocking); !slices.Equal(got, []string{"found it"}) || last(blocking).Type != session.EventComplete {
		t.Fatalf("results %q, ended %+v; want the specialist's output", got, last(blocking))
	}
	if got := results(async); !slices.Equal(got, []string{"started researcher", "cancelled [researcher]"}) || last(async).Type != session.EventComplete {
		t.Fatalf("results %q, ended %+v; want the specialist started, listed and cancelled", got, last(async))
	}
}
