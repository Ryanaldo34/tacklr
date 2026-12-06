package tacklr_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// effectLog is a call's side effects as a session's log keeps them:
// Record appends to it, and a rerun reads it back. fail makes Record
// fail.
type effectLog struct {
	mu   sync.Mutex
	recs []tacklr.Effect
	fail error
}

// effects are the log's records, the last of each key, and its Record.
func (l *effectLog) effects() tacklr.Effects {
	l.mu.Lock()
	defer l.mu.Unlock()
	recorded := map[string]tacklr.Effect{}
	for _, r := range l.recs {
		recorded[r.Key] = r
	}
	return tacklr.Effects{Recorded: recorded, Record: func(_ context.Context, e tacklr.Effect, _ []mount.Binding) error {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.fail != nil {
			return l.fail
		}
		l.recs = append(l.recs, e)
		return nil
	}}
}

// runOn runs a call of tool on a harness that has it, with the side
// effects log holds, and returns the call's result.
func runOn(t *testing.T, tool *tacklr.Tool, log *effectLog) (string, error) {
	t.Helper()
	model, _ := scripted(t)
	h := newHarness(t, "effects", tacklr.AgentOptions{Model: model, MaxWindowSize: 8192, Tools: []*tacklr.Tool{tool}})
	out, err := h.Harness.RunCall(t.Context(), tacklr.State{}, nil, tacklr.CallIn{Tool: call("c1", tool.Name(), `{}`)}, log.effects(), newStream(t).out)
	if err != nil {
		return "", err
	}
	return out.Text(), nil
}

// tool is a tool named name whose handler is fn.
func tool(name string, fn func(cc *tacklr.CallContext) (string, error)) *tacklr.Tool {
	return tacklr.NewTool(tacklr.ToolConfig{Name: name, Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) { return fn(cc) }})
}

// TestSideEffect_aCallThatRunsAgainGetsItsLoggedOutcomes: a call that runs
// again after its side effects were logged gets each one's outcome back,
// the value or the terminal error, and its tool's result is the same.
func TestSideEffect_aCallThatRunsAgainGetsItsLoggedOutcomes(t *testing.T) {
	t.Parallel()
	// Arrange
	var charges, mails atomic.Int32
	pay := tool("pay", func(cc *tacklr.CallContext) (string, error) {
		receipt, err := tacklr.SideEffect(cc, "charge", tacklr.Retry{}, func(_ context.Context, key string) (string, error) {
			return fmt.Sprintf("receipt %d for %s", charges.Add(1), key), nil
		})
		if err != nil {
			return "", err
		}
		_, err = tacklr.SideEffect(cc, "mail", tacklr.Retry{}, func(context.Context, string) (struct{}, error) {
			mails.Add(1)
			return struct{}{}, tacklr.Correction(tacklr.ErrInvalid, "no such address")
		})
		return fmt.Sprintf("%s, mail correction %v: %v", receipt, errors.Is(err, tacklr.ErrCorrection), err), nil
	})
	log := &effectLog{}

	// Act
	first, firstErr := runOn(t, pay, log)
	again, againErr := runOn(t, pay, log)

	// Assert
	want := "receipt 1 for effects/c1/charge, mail correction true: no such address"
	if firstErr != nil || againErr != nil || first != want || again != want {
		t.Fatalf("first %q %v, again %q %v; want %q both times", first, firstErr, again, againErr, want)
	}
	if charges.Load() != 1 || mails.Load() != 1 {
		t.Fatalf("charged %d times, mailed %d; want each once", charges.Load(), mails.Load())
	}
}

// TestSideEffect_runsAgainOnTheKindsItRetriesUntilItsAttemptsRanOut: an
// attempt that fails on the network, or runs out of its timeout, runs
// again after a backoff; once the attempts ran out its error is terminal.
// A rerun goes on with the attempts its log has left.
func TestSideEffect_runsAgainOnTheKindsItRetriesUntilItsAttemptsRanOut(t *testing.T) {
	t.Parallel()
	// Arrange
	var sends atomic.Int32
	retry := tacklr.Retry{Attempts: 3, Backoff: time.Millisecond, MaxBackoff: time.Millisecond, Timeout: 20 * time.Millisecond}
	send := tool("send", func(cc *tacklr.CallContext) (string, error) {
		return tacklr.SideEffect(cc, "send", retry, func(ctx context.Context, _ string) (string, error) {
			if sends.Add(1) == 1 {
				<-ctx.Done()
				return "", ctx.Err()
			}
			return "", fmt.Errorf("send: %w", tacklr.ErrNetwork)
		})
	})
	resumed := &effectLog{recs: []tacklr.Effect{{Key: "send", Failed: 2}}}

	// Act
	result, err := runOn(t, send, &effectLog{})
	ranOut := sends.Load()
	_, resumedErr := runOn(t, send, resumed)

	// Assert
	if err != nil || ranOut != 3 || !strings.Contains(result, "send: network") {
		t.Fatalf("result %q %v after %d sends; want the network failure after 3", result, err, ranOut)
	}
	if resumedErr != nil || sends.Load() != 4 {
		t.Fatalf("resumed %v after %d sends; want one more send", resumedErr, sends.Load())
	}
}

// TestSideEffect_failsItsCallWhateverTheToolReturns: a fatal error, a key
// the run uses twice, a value JSON cannot hold and a record that does not
// decode fail the call, and so does a fatal error in the log on a
// rerun.
func TestSideEffect_failsItsCallWhateverTheToolReturns(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		log  *effectLog
		run  func(cc *tacklr.CallContext)
		want string
	}{
		"a fatal error": {&effectLog{}, func(cc *tacklr.CallContext) {
			_, _ = tacklr.SideEffect(cc, "charge", tacklr.Retry{}, func(context.Context, string) (int, error) {
				return 0, fmt.Errorf("card: %w", tacklr.ErrFailed)
			})
		}, "card: failed"},
		"a fatal error in the log": {&effectLog{recs: []tacklr.Effect{{Key: "charge", Err: &tacklr.EffectError{Text: "card declined", Kind: tacklr.KindFailed, Fatal: true}}}}, func(cc *tacklr.CallContext) {
			_, _ = tacklr.SideEffect(cc, "charge", tacklr.Retry{}, func(context.Context, string) (int, error) { return 1, nil })
		}, "card declined"},
		"a key used twice": {&effectLog{}, func(cc *tacklr.CallContext) {
			for range 2 {
				_, _ = tacklr.SideEffect(cc, "charge", tacklr.Retry{}, func(context.Context, string) (int, error) { return 1, nil })
			}
		}, `side effect "charge" ran twice`},
		"a value JSON cannot hold": {&effectLog{}, func(cc *tacklr.CallContext) {
			_, _ = tacklr.SideEffect(cc, "open", tacklr.Retry{}, func(context.Context, string) (chan int, error) { return nil, nil })
		}, "its value cannot be logged"},
		"a record that does not decode": {&effectLog{recs: []tacklr.Effect{{Key: "charge", Value: []byte(`"x"`)}}}, func(cc *tacklr.CallContext) {
			_, _ = tacklr.SideEffect(cc, "charge", tacklr.Retry{}, func(context.Context, string) (int, error) { return 1, nil })
		}, "its record is not a int"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fails := tool("fails", func(cc *tacklr.CallContext) (string, error) {
				tc.run(cc)
				return "ok", nil
			})

			result, err := runOn(t, fails, tc.log)

			if err != nil || !strings.Contains(result, tc.want) {
				t.Fatalf("result %q %v; want the call failed with %q", result, err, tc.want)
			}
		})
	}
}

// TestSideEffect_sideEffectsOfACallRunAtOnceByTheirKeys: side effects with
// keys of their own run from goroutines at once, and a rerun gets each
// one's value back by its key.
func TestSideEffect_sideEffectsOfACallRunAtOnceByTheirKeys(t *testing.T) {
	t.Parallel()
	// Arrange
	var runs atomic.Int32
	fanOut := tool("fan_out", func(cc *tacklr.CallContext) (string, error) {
		got := make([]string, 4)
		var wg sync.WaitGroup
		for i := range got {
			wg.Go(func() {
				got[i], _ = tacklr.SideEffect(cc, fmt.Sprint("part", i), tacklr.Retry{}, func(_ context.Context, key string) (string, error) {
					runs.Add(1)
					return key[strings.LastIndex(key, "/")+1:], nil
				})
			})
		}
		wg.Wait()
		return strings.Join(got, ","), nil
	})
	log := &effectLog{}

	// Act
	first, firstErr := runOn(t, fanOut, log)
	again, againErr := runOn(t, fanOut, log)

	// Assert
	want := "part0,part1,part2,part3"
	if firstErr != nil || againErr != nil || first != want || again != want || runs.Load() != 4 {
		t.Fatalf("first %q %v, again %q %v after %d runs; want %q both times from 4 runs", first, firstErr, again, againErr, runs.Load(), want)
	}
}

// TestSideEffect_anUnloggedEndRunsAgainOnTheCallsNextRun: a side effect the user's
// credentials expired in fails its call with them, a cancel ends it, and
// one whose value or error the log refused ends with the log's error;
// each runs again on the call's next run.
func TestSideEffect_anUnloggedEndRunsAgainOnTheCallsNextRun(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		err     error
		logErr  error
		callErr error
		want    string
	}{
		"expired credentials": {err: tacklr.ErrAuthExpired, callErr: tacklr.ErrAuthExpired},
		"a cancel":            {err: context.Canceled, want: context.Canceled.Error()},
		"a refused value":     {logErr: errors.New("ledger down"), want: "ledger down"},
		"a refused error":     {err: tacklr.ErrNetwork, logErr: errors.New("ledger down"), want: "ledger down"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			var runs atomic.Int32
			first := true
			push := tool("push", func(cc *tacklr.CallContext) (string, error) {
				return tacklr.SideEffect(cc, "push", tacklr.Retry{}, func(context.Context, string) (string, error) {
					runs.Add(1)
					if first {
						first = false
						return "", tc.err
					}
					return "pushed", nil
				})
			})
			log := &effectLog{fail: tc.logErr}

			// Act
			result, err := runOn(t, push, log)
			log.fail = nil
			again, againErr := runOn(t, push, log)

			// Assert
			if !errors.Is(err, tc.callErr) || !strings.Contains(result, tc.want) {
				t.Fatalf("result %q %v; want %q, %v", result, err, tc.want, tc.callErr)
			}
			if againErr != nil || again != "pushed" || runs.Load() != 2 {
				t.Fatalf("again %q %v after %d runs; want the push run again", again, againErr, runs.Load())
			}
		})
	}
}
