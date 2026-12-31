package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/session"
)

// sideEffectOf runs fn as the side effect "call" of a run of call c1 of
// s, under retry.
func sideEffectOf(t *testing.T, s *sess, retry agenthost.Retry, fn func(context.Context) (string, error)) (string, error) {
	t.Helper()
	r := &runContext{ctx: t.Context(), callID: "c1", scope: "s/c1", emit: func(session.Event) {}, s: s, sc: effectScope{Call: "c1"}, stop: func(error) {}}
	return r.sideEffect("call", retry, fn)
}

// TestSideEffect_anMCPCallRunsAgainAsItsRetrySaysAndARerunGetsItsRecord:
// an MCP tool's call that fails with a kind its retry runs again runs
// again, and one that fails with any other kind ends with its error; a
// rerun of the call gets the value or the error logged, without calling
// the server, a record that is no string fails the run, and an attempt
// the ledger cannot log ends the side effect with the ledger's error. An
// attempt whose credentials lapsed ends it with the lapse, unlogged.
func TestSideEffect_anMCPCallRunsAgainAsItsRetrySaysAndARerunGetsItsRecord(t *testing.T) {
	t.Parallel()
	// Arrange
	retry := agenthost.Retry{Attempts: 2, BackoffMS: 1}
	var calls int
	flaky := func(context.Context) (string, error) {
		if calls++; calls == 1 {
			return "", fault.Network(errors.New("reset"))
		}
		return "found", nil
	}
	invalid := func(context.Context) (string, error) {
		calls++
		return "", fault.Correction(fault.ErrInvalid, "no such query")
	}
	found, refused, corrupt := recording(t), recording(t), recording(t)
	corrupt.records.keep(effectScope{Call: "c1"}, effect{Key: "call", Value: json.RawMessage(`1`)})
	unlogged := recording(t)
	stopped, stop := context.WithCancel(t.Context())
	stop()
	unlogged.e.ctx = stopped
	reset := func(context.Context) (string, error) { return "", fault.Network(errors.New("reset")) }
	lapsed := func(context.Context) (string, error) { return "", fault.Named("mcp:kb", fault.ErrAuthExpired) }
	expiring := recording(t)

	// Act
	first, firstErr := sideEffectOf(t, found, retry, flaky)
	again, againErr := sideEffectOf(t, found, retry, flaky)
	_, refusedErr := sideEffectOf(t, refused, retry, invalid)
	_, rerunErr := sideEffectOf(t, refused, retry, invalid)
	_, corruptErr := sideEffectOf(t, corrupt, retry, flaky)
	_, unloggedErr := sideEffectOf(t, unlogged, retry, reset)
	_, lapsedErr := sideEffectOf(t, expiring, retry, lapsed)

	// Assert
	if first != "found" || again != "found" || errors.Join(firstErr, againErr) != nil {
		t.Fatalf("the call %q %v, then %q %v; want it found after one more attempt, then its record", first, firstErr, again, againErr)
	}
	var ended *fault.EffectError
	if !errors.As(refusedErr, &ended) || ended.Kind != fault.KindCorrection || !errors.Is(rerunErr, fault.ErrCorrection) || calls != 3 {
		t.Fatalf("refused %v, then %v after %d calls; want the correction ended and logged, without a call on the rerun", refusedErr, rerunErr, calls)
	}
	if corruptErr == nil || !errors.Is(unloggedErr, errStopped) {
		t.Fatalf("a record that is no string %v, an attempt not logged %v; want both failed", corruptErr, unloggedErr)
	}
	if exp, ok := errors.AsType[*fault.Expired](lapsedErr); !ok || !slices.Equal(exp.Credentials, []string{"mcp:kb"}) || len(expiring.records) != 0 {
		t.Fatalf("a lapsed attempt %v with records %+v; want mcp:kb expired, nothing logged", lapsedErr, expiring.records)
	}
}

// runOn runs a call c1 of the agent host's tool run, in session effects of
// root's tree, on session s, which keeps the records of its side effects,
// and is the call's result.
func runOn(t *testing.T, run func(registrytest.Call), s *sess) (string, error) {
	t.Helper()
	r := linked(t, agent{host: registrytest.Tools{Tools: map[string]func(registrytest.Call){"effects": run}}}, turn{ID: "effects", Root: "root"})
	out, _, err := ranOn(t.Context(), r, s, state{}, callIn{Tool: call("c1", "effects", `{}`)}, newStream(t).out)
	return text(out), err
}

// recorded is a session that keeps recs, records of the side effects of
// call c1.
func recorded(t *testing.T, recs ...effect) *sess {
	t.Helper()
	s := recording(t)
	for _, rec := range recs {
		s.records.keep(effectScope{Call: "c1"}, rec)
	}
	return s
}

// effectBegin is effect.begin of the side effect key of the job (empty: the
// call) under retry, and the engine's start.
func effectBegin(c registrytest.Call, job, key string, retry agenthost.Retry) (agenthost.EffectStart, error) {
	var start agenthost.EffectStart
	_, err := c.Ask(job, agenthost.TypeEffectBegin, agenthost.EffectBegin{Key: key, Retry: retry}, &start)
	return start, err
}

// effectEnded is effect.end of the side effect key of the job with value.
func effectEnded(c registrytest.Call, job, key string, value any) error {
	raw, _ := json.Marshal(value)
	_, err := c.Ask(job, agenthost.TypeEffectEnd, agenthost.EffectEnd{Key: key, Value: raw}, new(struct{}))
	return err
}

// effectFailed is effect.fail of an attempt of the side effect key of the job
// (empty: the call), which failed with kind and text, and the engine's
// verdict.
func effectFailed(c registrytest.Call, job, key string, kind fault.Kind, text string) (agenthost.Verdict, error) {
	var v agenthost.Verdict
	_, err := c.Ask(job, agenthost.TypeEffectFail, agenthost.EffectFail{Key: key, Kind: string(kind), Text: text}, &v)
	return v, err
}

// TestSideEffect_aCallThatRunsAgainGetsItsLoggedOutcomes: a side effect
// runs under a key stable across reruns; once it ended, its value or its
// terminal error is logged, and a call that runs again gets each record
// instead of a run.
func TestSideEffect_aCallThatRunsAgainGetsItsLoggedOutcomes(t *testing.T) {
	t.Parallel()
	// Arrange
	var runs atomic.Int32
	pay := func(c registrytest.Call) {
		receipt := ""
		charge, _ := effectBegin(c, "", "charge", agenthost.Retry{})
		if charge.Go != nil {
			runs.Add(1)
			receipt = "receipt for " + charge.Go.StableKey
			_ = effectEnded(c, "", "charge", receipt)
		} else {
			_ = json.Unmarshal(charge.Record.Value, &receipt)
		}
		mail, _ := effectBegin(c, "", "mail", agenthost.Retry{})
		var mailErr *agenthost.Error
		if mail.Record != nil {
			mailErr = mail.Record.Error
		} else {
			runs.Add(1)
			v, _ := effectFailed(c, "", "mail", fault.KindCorrection, "no such address")
			mailErr = v.Error
		}
		_, _ = c.End(agenthost.End{Output: fmt.Sprintf("%s, mail %s: %s", receipt, mailErr.Kind, mailErr.Text)})
	}
	log := recording(t)

	// Act
	first, firstErr := runOn(t, pay, log)
	again, againErr := runOn(t, pay, log)

	// Assert
	want := "receipt for effects/c1/charge, mail correction: no such address"
	if firstErr != nil || againErr != nil || first != want || again != want || runs.Load() != 2 {
		t.Fatalf("first %q %v, again %q %v after %d runs; want %q both times from one run of each", first, firstErr, again, againErr, runs.Load(), want)
	}
}

// TestSideEffect_runsAgainOnTheKindsItRetriesUntilItsAttemptsRanOut: an
// attempt bounded by its retry's timeout that fails with a kind the
// retry runs again runs again after a backoff; once the attempts ran out
// its error is terminal. A rerun goes on with the attempts its log has
// left.
func TestSideEffect_runsAgainOnTheKindsItRetriesUntilItsAttemptsRanOut(t *testing.T) {
	t.Parallel()
	// Arrange
	var attempts atomic.Int32
	var timeouts []int
	send := func(c registrytest.Call) {
		start, _ := effectBegin(c, "", "send", agenthost.Retry{Attempts: 3, BackoffMS: 1, TimeoutMS: 20_000})
		timeouts = append(timeouts, start.Go.TimeoutMS)
		for {
			attempts.Add(1)
			v, _ := effectFailed(c, "", "send", fault.KindNetwork, "send: network")
			if v.Verdict != agenthost.VerdictRetry {
				_, _ = c.End(agenthost.End{Error: v.Error})
				return
			}
		}
	}

	// Act
	result, err := runOn(t, send, recording(t))
	ranOut := attempts.Load()
	_, resumedErr := runOn(t, send, recorded(t, effect{Key: "send", Failed: 2}))

	// Assert
	if err != nil || ranOut != 3 || !strings.Contains(result, "send: network") || timeouts[0] != 20_000 {
		t.Fatalf("result %q %v after %d attempts of %dms; want the network failure after 3 of 20s", result, err, ranOut, timeouts[0])
	}
	if resumedErr != nil || attempts.Load() != 4 {
		t.Fatalf("resumed %v after %d attempts; want one more", resumedErr, attempts.Load())
	}
}

// TestSideEffect_failsItsCallWhateverTheToolReturns: a fatal error, a key
// the run uses twice and a fatal error in the log on a rerun fail the
// call.
func TestSideEffect_failsItsCallWhateverTheToolReturns(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		log  *sess
		run  func(c registrytest.Call)
		want string
	}{
		"a fatal error": {recording(t), func(c registrytest.Call) {
			_, _ = effectBegin(c, "", "charge", agenthost.Retry{})
			_, _ = effectFailed(c, "", "charge", fault.KindFailed, "card: failed")
		}, "card: failed"},
		"a fatal error in the log": {recorded(t, effect{Key: "charge", Err: &fault.EffectError{Text: "card declined", Kind: fault.KindFailed, Fatal: true}}), func(c registrytest.Call) {
			_, _ = effectBegin(c, "", "charge", agenthost.Retry{})
		}, "card declined"},
		"a key used twice": {recording(t), func(c registrytest.Call) {
			_, _ = effectBegin(c, "", "charge", agenthost.Retry{})
			_ = effectEnded(c, "", "charge", 1)
			_, _ = effectBegin(c, "", "charge", agenthost.Retry{})
		}, `side effect "charge" ran twice`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			result, err := runOn(t, func(c registrytest.Call) {
				tc.run(c)
				_, _ = c.End(agenthost.End{Output: "ok"})
			}, tc.log)

			if err != nil || !strings.Contains(result, tc.want) {
				t.Fatalf("result %q %v; want the call failed with %q", result, err, tc.want)
			}
		})
	}
}

// TestSideEffect_sideEffectsOfACallRunAtOnceByTheirKeys: side effects with
// keys of their own begin and end at once, and a rerun gets each one's
// value back by its key.
func TestSideEffect_sideEffectsOfACallRunAtOnceByTheirKeys(t *testing.T) {
	t.Parallel()
	// Arrange
	keys := []string{"part0", "part1", "part2", "part3"}
	exchange := func(c registrytest.Call, typ string, body func(key string) any) map[uint64]agenthost.Envelope {
		for i, key := range keys {
			e := agenthost.New(typ, nil, body(key))
			e.ID = uint64(100 + i)
			_ = c.Send(e)
		}
		got := map[uint64]agenthost.Envelope{}
		for range keys {
			e, _ := c.Recv()
			got[e.Re] = e
		}
		return got
	}
	var runs atomic.Int32
	fanOut := func(c registrytest.Call) {
		starts := exchange(c, agenthost.TypeEffectBegin, func(key string) any { return agenthost.EffectBegin{Key: key} })
		values := make([]string, len(keys))
		ran := false
		for i := range keys {
			var start agenthost.EffectStart
			_ = starts[uint64(100+i)].Decode(&start)
			if start.Go != nil {
				runs.Add(1)
				ran = true
				values[i] = start.Go.StableKey[strings.LastIndex(start.Go.StableKey, "/")+1:]
				continue
			}
			_ = json.Unmarshal(start.Record.Value, &values[i])
		}
		if ran {
			exchange(c, agenthost.TypeEffectEnd, func(key string) any {
				raw, _ := json.Marshal(key)
				return agenthost.EffectEnd{Key: key, Value: raw}
			})
		}
		_, _ = c.End(agenthost.End{Output: strings.Join(values, ",")})
	}
	log := recording(t)

	// Act
	first, firstErr := runOn(t, fanOut, log)
	again, againErr := runOn(t, fanOut, log)

	// Assert
	want := "part0,part1,part2,part3"
	if firstErr != nil || againErr != nil || first != want || again != want || runs.Load() != 4 {
		t.Fatalf("first %q %v, again %q %v after %d runs; want %q both times from 4 runs", first, firstErr, again, againErr, runs.Load(), want)
	}
}

// TestSideEffect_anUnloggedEndRunsAgainOnTheCallsNextRun: a side effect
// the user's credentials expired in stops with them and logs nothing,
// and one whose value or error the ledger refused stops its run; each
// runs again on the call's next run.
func TestSideEffect_anUnloggedEndRunsAgainOnTheCallsNextRun(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		end     func(c registrytest.Call)
		refused bool
		callErr error
		want    string
	}{
		"expired credentials": {end: func(c registrytest.Call) {
			v, _ := effectFailed(c, "", "push", fault.KindAuthExpired, "crm expired")
			if v.Verdict == agenthost.VerdictStop {
				_, _ = c.End(agenthost.End{Error: &agenthost.Error{Kind: string(fault.KindAuthExpired), Text: "crm expired", Expired: []string{"crm"}}})
			}
		}, callErr: fault.ErrAuthExpired},
		"a refused value": {end: func(c registrytest.Call) { _ = effectEnded(c, "", "push", "pushed") }, refused: true, want: context.Canceled.Error()},
		"a refused error": {end: func(c registrytest.Call) { _, _ = effectFailed(c, "", "push", fault.KindNetwork, "reset") }, refused: true, want: context.Canceled.Error()},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			var runs atomic.Int32
			push := func(c registrytest.Call) {
				start, _ := effectBegin(c, "", "push", agenthost.Retry{})
				if start.Go == nil {
					return
				}
				if runs.Add(1) == 1 {
					tc.end(c)
					return
				}
				_ = effectEnded(c, "", "push", "pushed")
				_, _ = c.End(agenthost.End{Output: "pushed"})
			}
			log := recording(t)
			if tc.refused {
				stopped, stop := context.WithCancel(t.Context())
				stop()
				log.e.ctx = stopped
			}

			// Act
			result, err := runOn(t, push, log)
			log.e.ctx = t.Context()
			again, againErr := runOn(t, push, log)

			// Assert
			if !strings.Contains(result, tc.want) || (tc.callErr == nil) != (err == nil) || tc.callErr != nil && !errors.Is(err, tc.callErr) {
				t.Fatalf("result %q %v; want %q, %v", result, err, tc.want, tc.callErr)
			}
			if againErr != nil || again != "pushed" || runs.Load() != 2 {
				t.Fatalf("again %q %v after %d runs; want the push run again", again, againErr, runs.Load())
			}
		})
	}
}

// TestSideEffect_anExpiryRefreshesUnlessItsRetryDoesNotRunIt: an attempt
// whose credentials expired refreshes them by default, and not under a
// retry that does not run an expiry again.
func TestSideEffect_anExpiryRefreshesUnlessItsRetryDoesNotRunIt(t *testing.T) {
	t.Parallel()
	// Arrange
	var refresh []bool
	syncs := func(c registrytest.Call) {
		for _, retry := range []agenthost.Retry{{}, {RetryOn: []fault.Kind{}}} {
			start, _ := effectBegin(c, "", fmt.Sprint(len(refresh)), retry)
			refresh = append(refresh, start.Go.Refresh)
		}
		_, _ = c.End(agenthost.End{Output: "synced"})
	}

	// Act
	_, err := runOn(t, syncs, recording(t))

	// Assert
	if err != nil || len(refresh) != 2 || !refresh[0] || refresh[1] {
		t.Fatalf("refresh %v %v; want a refresh by default and none without a retry of expiries", refresh, err)
	}
}
