package engine_test

import (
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
	"github.com/ryanaldo34/tacklr/internal/wire/bundle"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/ledger/memory"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/model"
	"github.com/ryanaldo34/tacklr/openai/openaitest"
	"github.com/ryanaldo34/tacklr/session"
)

// bundled is an engine of model over a memory ledger whose registry a
// bundle (tacklr.Serve) of b's tools registered with through proxy, a
// fault proxy in front of the engine's mTLS HTTP/2 registry.
func bundled(t *testing.T, m model.Model, b tacklr.Bundle) (*engine.Engine, *faultproxy.Proxy) {
	t.Helper()
	return bundledOn(t, memory.New(), m, b)
}

// bundledOn is bundled over the ledger l.
func bundledOn(t *testing.T, l ledger.Store, m model.Model, b tacklr.Bundle) (*engine.Engine, *faultproxy.Proxy) {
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
	proxy := faultproxy.StartTLS(t, u, server, client)
	b.Name, b.Models = "acme", []tacklr.ModelProfile{{Name: "main", Kind: "openai", APIKey: "sk-test", Model: "gpt"}}
	b.Agents = []tacklr.BundleAgent{{Name: "support", Default: true, Model: "main"}}
	for _, tool := range b.Tools {
		b.Agents[0].Tools = append(b.Agents[0].Tools, tool.Name())
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() {
		served <- tacklr.Serve(ctx, tacklr.Link{URL: proxy.URL(), TLS: client, Backoff: time.Millisecond}, b)
	}()
	t.Cleanup(func() {
		cancel()
		<-served
	})
	return start(t, engine.Config{Agent: agent(m), Ledger: l, Addr: "proc", Registry: reg}), proxy
}

// calls is a tool of the bundle, named name, whose handler is fn.
func calls(name string, fn func(ctx context.Context, cc *tacklr.CallContext) (string, error)) *tacklr.Tool {
	return tacklr.NewTool(tacklr.ToolConfig{Name: name, Handler: fn})
}

// callStreams matches the bundle's call streams.
func callStreams(r *http.Request) bool { return r.URL.Path == bundle.EndpointCall.Path() }

// TestBundle_aCallsOutputWritesAndUpdatesReachTheSession: a bundle tool's
// output reaches the model, its update reaches a live subscriber, and its
// state writes commit for the next call, which reads them; a failed call's
// writes are dropped.
func TestBundle_aCallsOutputWritesAndUpdatesReachTheSession(t *testing.T) {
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
	m := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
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
	e, _ := bundled(t, m, tacklr.Bundle{Tools: []*tacklr.Tool{store, doom, read}})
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

// TestBundle_aSideEffectsRecordReturnsOnTheRerunAfterItsStreamIsLost: a
// call whose stream is lost after its side effect ended runs again on a
// new stream, where the side effect returns its record without running.
func TestBundle_aSideEffectsRecordReturnsOnTheRerunAfterItsStreamIsLost(t *testing.T) {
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
	m := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("c1", "charge", `{}`))
		}
		return openaitest.Text("done")
	})
	e, proxy := bundled(t, m, tacklr.Bundle{Tools: []*tacklr.Tool{charge}})
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-recorded

	// Act
	proxy.Cut(callStreams)
	evs := untilEnd(t, sub)

	// Assert
	if got := results(evs); !slices.Equal(got, []string{"charge 1"}) || charged.Load() != 1 || runs.Load() != 2 {
		t.Fatalf("results %q after %d charges in %d runs; want one charge, whose record the rerun returned", got, charged.Load(), runs.Load())
	}
}

// TestBundle_theEngineDecidesWhatFollowsAFailedAttempt: an attempt that
// fails with a kind its Retry runs again runs again after the backoff,
// one of any other kind ends the side effect with its error for the
// tool, and one of a kind in FailOn fails the call whatever the tool
// returns.
func TestBundle_theEngineDecidesWhatFollowsAFailedAttempt(t *testing.T) {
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
	m := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(
				openaitest.Call("c1", "charge", `{"card":"flaky"}`),
				openaitest.Call("c2", "charge", `{"card":"invalid"}`),
				openaitest.Call("c3", "charge", `{"card":"broken"}`),
			)
		}
		return openaitest.Text("done")
	})
	e, _ := bundled(t, m, tacklr.Bundle{Tools: []*tacklr.Tool{charge}})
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

// TestBundle_aCallWhoseCredentialsLapsedWaitsForTheirRenewal: a side
// effect whose credentials expired and cannot refresh stops its call,
// whose session waits for the credential it names, and runs again once
// the host renewed it.
func TestBundle_aCallWhoseCredentialsLapsedWaitsForTheirRenewal(t *testing.T) {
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
	m := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("s1", "sync", `{}`))
		}
		return openaitest.Text("done")
	})
	e, _ := bundled(t, m, tacklr.Bundle{Tools: []*tacklr.Tool{sync}, Credentials: creds})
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

// TestBundle_anInterruptCancelsTheHandlerAndFailsTheCall: an interrupt
// while the engine waits the backoff of a side effect's failed attempt
// cancels the handler, whose side effect runs no further attempt, and the
// call ends interrupted.
func TestBundle_anInterruptCancelsTheHandlerAndFailsTheCall(t *testing.T) {
	t.Parallel()
	// Arrange
	store, pool, schema := pgLedger(t)
	exec(t, pool, "CREATE FUNCTION "+schema+".notify_effect() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "+
		"PERFORM pg_notify('"+schema+"_effects', NEW.kind); RETURN NEW; END $$")
	exec(t, pool, "CREATE TRIGGER notify_effect AFTER INSERT ON "+schema+".ledger_entries FOR EACH ROW WHEN (NEW.kind = 'effect') EXECUTE FUNCTION "+schema+".notify_effect()")
	listener, err := pool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(listener.Release)
	if _, err := listener.Exec(t.Context(), "LISTEN "+schema+"_effects"); err != nil {
		t.Fatal(err)
	}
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
	m := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("b1", "block", `{}`))
		}
		return openaitest.Text("done")
	})
	e, _ := bundledOn(t, store, m, tacklr.Bundle{Tools: []*tacklr.Tool{block}})
	ctx := t.Context()
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(ctx, id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	if _, err := listener.Conn().WaitForNotification(ctx); err != nil {
		t.Fatal(err)
	}

	// Act
	interruptErr := e.Interrupt(ctx, id, engine.Interrupt{})
	var evs []session.Event
	until(t, sub, func(ev session.Event) bool {
		evs = append(evs, ev)
		return ev.Type == session.EventInterrupted
	})
	handlerErr := <-cancelled

	// Assert
	if got := results(evs); interruptErr != nil || !slices.Equal(got, []string{"block: interrupted by the user"}) || handlerErr == nil || attempts.Load() != 1 {
		t.Fatalf("interrupt %v, results %q, the side effect ended %v after %d attempts; want one attempt, then the call interrupted", interruptErr, got, handlerErr, attempts.Load())
	}
}

// TestBundle_aCallPastItsToolsTimeoutIsACorrection: a call that runs past
// its tool's timeout ends with a correction for the model.
func TestBundle_aCallPastItsToolsTimeoutIsACorrection(t *testing.T) {
	t.Parallel()
	// Arrange
	slow := tacklr.NewTool(tacklr.ToolConfig{Name: "slow", Timeout: time.Second, Handler: func(ctx context.Context) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}})
	m := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("s1", "slow", `{}`))
		}
		return openaitest.Text("done")
	})
	e, _ := bundled(t, m, tacklr.Bundle{Tools: []*tacklr.Tool{slow}})
	id := create(t, e, engine.CreateSession{})

	// Act
	evs := prompt(t, e, id, "go")

	// Assert
	if got := results(evs); len(got) != 1 || !strings.HasPrefix(got[0], "slow: timed out after 1s") {
		t.Fatalf("results %q; want the timeout's correction", got)
	}
}

// building is a bundle tool, build, that prepares in a side effect and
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
func waitsForTheJob(t *testing.T) model.Model {
	return openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		switch content := openaitest.LastMessage(msgs).Content; {
		case content == "go":
			return openaitest.Calls(openaitest.Call("b1", "build", `{}`))
		case strings.HasPrefix(content, "Job "):
			return openaitest.Text("done")
		}
		return openaitest.Text("waiting")
	})
}

// TestBundle_aQueuedJobRunsOnItsCallsStreamAndItsEndArrives: a job a
// bundle tool queued runs on its call's stream once the call is logged,
// and its end arrives as a message.
func TestBundle_aQueuedJobRunsOnItsCallsStreamAndItsEndArrives(t *testing.T) {
	t.Parallel()
	// Arrange
	b := &building{}
	m := waitsForTheJob(t)
	e, _ := bundled(t, m, tacklr.Bundle{Tools: []*tacklr.Tool{b.tool()}})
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

// TestBundle_aJobWhoseStreamIsLostRunsAgainWithItsRecords: a job whose
// stream is lost runs again from its call on a new stream, where the
// call's and the job's side effects return their records.
func TestBundle_aJobWhoseStreamIsLostRunsAgainWithItsRecords(t *testing.T) {
	t.Parallel()
	// Arrange
	b := &building{hang: true, making: make(chan struct{})}
	e, proxy := bundled(t, waitsForTheJob(t), tacklr.Bundle{Tools: []*tacklr.Tool{b.tool()}})
	id := create(t, e, engine.CreateSession{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, engine.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-b.making

	// Act
	proxy.Cut(callStreams)
	evs := untilEnd(t, sub)

	// Assert
	answered := slices.ContainsFunc(evs, func(ev session.Event) bool {
		return ev.Type == session.EventMessage && !ev.Delta && ev.Content == "done"
	})
	if !answered || b.builds.Load() != 2 || b.jobs.Load() != 2 || b.prepared.Load() != 1 || b.made.Load() != 1 {
		t.Fatalf("answered %v after %d builds, %d job runs, %d prepares, %d makes; want the job run again with its records", answered, b.builds.Load(), b.jobs.Load(), b.prepared.Load(), b.made.Load())
	}
}

// TestBundle_stoppingTheJobsCancelsEachJobInTheBundle: an interrupt that
// stops the session's jobs cancels the context of each job that runs in
// the bundle.
func TestBundle_stoppingTheJobsCancelsEachJobInTheBundle(t *testing.T) {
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
	e, _ := bundled(t, waitsForTheJob(t), tacklr.Bundle{Tools: []*tacklr.Tool{build}})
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

// TestBundle_aSideEffectKeyUsedTwiceFailsTheCall: a call whose run uses a
// side effect's key twice fails.
func TestBundle_aSideEffectKeyUsedTwiceFailsTheCall(t *testing.T) {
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
	m := openaitest.ScriptedModel(t, func(msgs []*message.Message) openaitest.Chunk {
		if openaitest.LastMessage(msgs).Content == "go" {
			return openaitest.Calls(openaitest.Call("t1", "twice", `{}`))
		}
		return openaitest.Text("done")
	})
	e, _ := bundled(t, m, tacklr.Bundle{Tools: []*tacklr.Tool{twice}})
	id := create(t, e, engine.CreateSession{})

	// Act
	evs := prompt(t, e, id, "go")

	// Assert
	if got := results(evs); len(got) != 1 || !strings.Contains(got[0], `side effect "send" ran twice`) {
		t.Fatalf("results %q; want the call failed for the key used twice", got)
	}
}

// TestBundle_aJobWhoseEndTheLedgerRefusedRunsAgainWithItsRecords: a job
// whose end the ledger refused runs again from its call, with the call's
// and the job's side effects returning their records, until its end is
// logged.
func TestBundle_aJobWhoseEndTheLedgerRefusedRunsAgainWithItsRecords(t *testing.T) {
	t.Parallel()
	// Arrange
	store, pool, schema := pgLedger(t)
	restore := refuse(t, pool, schema, "job_end", "kind = 'wake' AND convert_from(value, 'UTF8') LIKE '%built%'")
	b := &building{again: make(chan struct{})}
	e, _ := bundledOn(t, store, waitsForTheJob(t), tacklr.Bundle{Tools: []*tacklr.Tool{b.tool()}})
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
