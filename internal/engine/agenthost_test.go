package engine_test

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/engine"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
)

// hosted is an engine over a memory ledger whose registry the test's
// agent host registered m with, its model profile main on the provider
// at the URL provider, the agent host serving the streams the engine
// opens with host.
func hosted(t *testing.T, provider string, m agenthost.Manifest, host registrytest.Tools) (*engine.Engine, *registry.Server) {
	t.Helper()
	return hostedWith(t, engine.Config{}, provider, m, host)
}

// hostedWith is hosted over cfg's ledger or a memory one, at cfg's
// address or proc.
func hostedWith(t *testing.T, cfg engine.Config, provider string, m agenthost.Manifest, host registrytest.Tools) (*engine.Engine, *registry.Server) {
	t.Helper()
	reg := registry.New(registry.Config{})
	if _, err := registrytest.Register(t, reg, m, registrytest.Secrets(provider), host.Serve); err != nil {
		t.Fatal(err)
	}
	if cfg.Ledger == nil {
		cfg.Ledger = memory.New()
	}
	cfg.Addr, cfg.Registry = cmp.Or(cfg.Addr, "proc"), reg
	return start(t, cfg), reg
}

// untilReset reads c's stream until the engine ends it.
func untilReset(c registrytest.Call) {
	for {
		if _, err := c.Recv(); err != nil {
			return
		}
	}
}

// effect runs the side effect key of the job (empty: the call) on c: it
// begins it and, unless the engine answers with its record, ends it with
// run's value. It is the value.
func effect[T any](c registrytest.Call, job, key string, run func() T) (T, error) {
	var start agenthost.EffectStart
	var v T
	if _, err := c.Ask(job, agenthost.TypeEffectBegin, agenthost.EffectBegin{Key: key}, &start); err != nil {
		return v, err
	}
	if start.Record != nil {
		err := json.Unmarshal(start.Record.Value, &v)
		return v, err
	}
	v = run()
	raw, _ := json.Marshal(v)
	_, err := c.Ask(job, agenthost.TypeEffectEnd, agenthost.EffectEnd{Key: key, Value: raw}, new(struct{}))
	return v, err
}

// stateOf is the value of key in the session's user state as c's call
// sees it, and whether it is set.
func stateOf(c registrytest.Call, key string) (string, bool) {
	var got agenthost.Value
	_, _ = c.Ask("", agenthost.TypeStateGet, agenthost.Key{Key: key}, &got)
	var v string
	_ = json.Unmarshal(got.Value, &v)
	return v, got.Found
}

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
	set := func(c registrytest.Call, key, value string) {
		raw, _ := json.Marshal(value)
		_, _ = c.Ask("", agenthost.TypeStateSet, agenthost.StateSet{Key: key, Value: raw}, new(struct{}))
	}
	tools := map[string]func(registrytest.Call){
		"store": func(c registrytest.Call) {
			_ = c.Notify("", agenthost.TypeUpdate, agenthost.Update{Message: "saving"})
			set(c, "plan", "v1")
			plan, _ := stateOf(c, "plan")
			_, _ = c.End(agenthost.End{Output: "saved " + plan})
		},
		"doom": func(c registrytest.Call) {
			_, _ = c.Ask("", agenthost.TypeStateDelete, agenthost.Key{Key: "plan"}, new(struct{}))
			set(c, "tier", "free")
			_, _ = c.End(agenthost.End{Error: &agenthost.Error{Kind: "failed", Text: "doomed"}})
		},
		"read": func(c registrytest.Call) {
			plan, _ := stateOf(c, "plan")
			_, tier := stateOf(c, "tier")
			_, _ = c.End(agenthost.End{Output: fmt.Sprintf("plan %v, tier set %v", plan, tier)})
		},
		"audit": func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "audited"}) },
		"drop":  func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "dropped"}) },
		"wipe":  func(c registrytest.Call) { _, _ = c.End(agenthost.End{Output: "wiped"}) },
	}
	middleware := func(_ string, inv agenthost.Invocation) (any, *agenthost.Error) {
		switch inv.Tool {
		case "audit":
			return agenthost.Output{Output: inv.Output + " (checked)"}, nil
		case "drop":
			return agenthost.Instructions{Instructions: []agenthost.Instruction{{Kind: agenthost.InstructDeny, Reason: "drops are off for " + string(inv.Values["account"])}}}, nil
		}
		return nil, &agenthost.Error{Kind: "failed", Text: "policy store down"}
	}
	manifest := registrytest.Manifest("store", "doom", "read", "audit", "drop", "wipe")
	manifest.Tools[3].Middleware.After = true
	manifest.Tools[4].Middleware.Before = true
	manifest.Tools[5].Middleware.Before = true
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
	e, _ := hosted(t, m, manifest, registrytest.Tools{Tools: tools, Middleware: middleware})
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

// building is an agent host tool, build, that prepares in a side effect
// and queues the job ci, which makes in a side effect and ends with
// "built"; it counts each run. Its first run, with stalled set, sends its
// call on stalled once it prepared, and runs until its stream ends. The
// job's first run, with making set, sends its call on making once it
// made, and runs until its stream ends; its second, with again set,
// closes again and ends once resume closes.
type building struct {
	prepared, made, builds, jobs atomic.Int32
	stalled, making              chan registrytest.Call
	again, resume                chan struct{}
}

func (b *building) tools() registrytest.Tools {
	return registrytest.Tools{Tools: map[string]func(registrytest.Call){"build": func(c registrytest.Call) {
		n := b.builds.Add(1)
		if _, err := effect(c, "", "prepare", func() int32 { return b.prepared.Add(1) }); err != nil {
			return
		}
		if n == 1 && b.stalled != nil {
			b.stalled <- c
			untilReset(c)
			return
		}
		queue("ci", func(c registrytest.Call) agenthost.End {
			if _, err := effect(c, "ci", "make", func() int32 { return b.made.Add(1) }); err != nil {
				return agenthost.End{Error: agenthost.ErrorOf(err)}
			}
			switch n := b.jobs.Add(1); {
			case n == 1 && b.making != nil:
				b.making <- c
				untilReset(c)
			case n == 2 && b.again != nil:
				close(b.again)
				<-b.resume
			}
			return agenthost.End{Output: "built"}
		})(c)
	}}}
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
	b := &building{stalled: make(chan registrytest.Call, 1), making: make(chan registrytest.Call, 1)}
	e, _ := hosted(t, waitsForTheJob(t), registrytest.Manifest("build"), b.tools())
	id := create(t, e, session.Create{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}

	// Act
	(<-b.stalled).Reset()
	(<-b.making).Reset()
	evs := untilEnd(t, sub)

	// Assert
	answered := slices.ContainsFunc(evs, func(ev session.Event) bool {
		return ev.Type == session.EventMessage && !ev.Delta && ev.Content == "done"
	})
	if !answered || b.builds.Load() != 3 || b.jobs.Load() != 2 || b.prepared.Load() != 1 || b.made.Load() != 1 {
		t.Fatalf("answered %v after %d builds, %d job runs, %d prepares, %d makes; want the job run again with its records", answered, b.builds.Load(), b.jobs.Load(), b.prepared.Load(), b.made.Load())
	}
}

// TestAgentHost_stoppingTheJobsCancelsEachJobInTheAgentHost: an interrupt
// that stops the session's jobs cancels each job that runs in the agent
// host: on its stream, or with the stream's reset for the last.
func TestAgentHost_stoppingTheJobsCancelsEachJobInTheAgentHost(t *testing.T) {
	t.Parallel()
	// Arrange
	running, stopped := make(chan struct{}), make(chan []string, 1)
	build := func(c registrytest.Call) {
		for _, key := range []string{"ci", "lint"} {
			_, _ = c.Ask("", agenthost.TypeJobQueue, agenthost.Key{Key: key}, new(agenthost.Queued))
		}
		logged, _ := c.End(agenthost.End{Output: "queued"})
		close(running)
		var got []string
		for {
			e, err := c.Recv()
			if err != nil {
				break
			}
			if e.Type == agenthost.TypeJobCancel {
				got = append(got, e.Job)
				logged.Start = slices.DeleteFunc(logged.Start, func(k string) bool { return k == e.Job })
			}
		}
		stopped <- append(got, logged.Start...)
	}
	e, _ := hosted(t, waitsForTheJob(t), registrytest.Manifest("build"), registrytest.Tools{Tools: map[string]func(registrytest.Call){"build": build}})
	ctx := t.Context()
	id := create(t, e, session.Create{})
	if err := e.Prompt(ctx, id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-running

	// Act
	err := e.Interrupt(ctx, id, session.Interrupt{StopJobs: true})
	got := <-stopped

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
	b := &building{again: make(chan struct{}), resume: make(chan struct{})}
	e, _ := hostedWith(t, engine.Config{Ledger: store}, waitsForTheJob(t), registrytest.Manifest("build"), b.tools())
	id := create(t, e, session.Create{})
	sub := subscribe(t, e, id)
	if err := e.Prompt(t.Context(), id, session.Prompt{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	<-b.again

	// Act
	down.Store(false)
	close(b.resume)
	evs := untilEnd(t, sub)

	// Assert
	answered := slices.ContainsFunc(evs, func(ev session.Event) bool {
		return ev.Type == session.EventMessage && !ev.Delta && ev.Content == "done"
	})
	if !answered || b.jobs.Load() != 2 || b.prepared.Load() != 1 || b.made.Load() != 1 {
		t.Fatalf("answered %v after %d job runs, %d prepares, %d makes; want the job run again with its records", answered, b.jobs.Load(), b.prepared.Load(), b.made.Load())
	}
}
