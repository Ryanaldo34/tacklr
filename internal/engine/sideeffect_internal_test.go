package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/testcreds"
)

// runOn runs a call c1 of tool on a runner that has it, on session s,
// which keeps the records of its side effects, and returns the call's
// result.
func runOn(t *testing.T, tool *tacklr.Tool, s *sess) (string, error) {
	t.Helper()
	return runWith(t, tool, s, nil)
}

// runWith is runOn in a session of root's tree whose host keeps creds.
func runWith(t *testing.T, tool *tacklr.Tool, s *sess, creds credential.Credentials) (string, error) {
	t.Helper()
	r := linked(t, agent{profile: modelSpec{Window: 8192}, tools: []*tacklr.Tool{tool}, creds: creds}, turn{ID: "effects", Root: "root"})
	out, _, err := ranOn(t.Context(), r, s, state{}, callIn{Tool: call("c1", tool.Name(), `{}`)}, newStream(t).out)
	if err != nil {
		return "", err
	}
	return text(out), nil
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

// toolOf is a tool named name whose handler is fn.
func toolOf(name string, fn func(cc *tacklr.CallContext) (string, error)) *tacklr.Tool {
	return tacklr.NewTool(tacklr.ToolConfig{Name: name, Handler: func(_ context.Context, cc *tacklr.CallContext) (string, error) { return fn(cc) }})
}

// TestSideEffect_aCallThatRunsAgainGetsItsLoggedOutcomes: a call that runs
// again after its side effects were logged gets each one's outcome back,
// the value or the terminal error, and its tool's result is the same.
func TestSideEffect_aCallThatRunsAgainGetsItsLoggedOutcomes(t *testing.T) {
	t.Parallel()
	// Arrange
	var charges, mails atomic.Int32
	pay := toolOf("pay", func(cc *tacklr.CallContext) (string, error) {
		receipt, err := tacklr.SideEffect(cc, "charge", tacklr.Retry{}, func(_ context.Context, at tacklr.Attempt) (string, error) {
			return fmt.Sprintf("receipt %d for %s", charges.Add(1), at.Key), nil
		})
		if err != nil {
			return "", err
		}
		_, err = tacklr.SideEffect(cc, "mail", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (struct{}, error) {
			mails.Add(1)
			return struct{}{}, tacklr.Correction(tacklr.ErrInvalid, "no such address")
		})
		return fmt.Sprintf("%s, mail correction %v: %v", receipt, errors.Is(err, tacklr.ErrCorrection), err), nil
	})
	log := recording(t)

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
	send := toolOf("send", func(cc *tacklr.CallContext) (string, error) {
		return tacklr.SideEffect(cc, "send", retry, func(ctx context.Context, _ tacklr.Attempt) (string, error) {
			if sends.Add(1) == 1 {
				<-ctx.Done()
				return "", ctx.Err()
			}
			return "", fmt.Errorf("send: %w", tacklr.ErrNetwork)
		})
	})
	resumed := recorded(t, effect{Key: "send", Failed: 2})

	// Act
	result, err := runOn(t, send, recording(t))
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
// decode fail the call, and so do a fatal error in the log on a rerun
// and an expiry that names no credential to renew.
func TestSideEffect_failsItsCallWhateverTheToolReturns(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		log  *sess
		run  func(cc *tacklr.CallContext)
		want string
	}{
		"a fatal error": {recording(t), func(cc *tacklr.CallContext) {
			_, _ = tacklr.SideEffect(cc, "charge", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int, error) {
				return 0, fmt.Errorf("card: %w", tacklr.ErrFailed)
			})
		}, "card: failed"},
		"a fatal error in the log": {recorded(t, effect{Key: "charge", Err: &tacklr.EffectError{Text: "card declined", Kind: tacklr.KindFailed, Fatal: true}}), func(cc *tacklr.CallContext) {
			_, _ = tacklr.SideEffect(cc, "charge", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int, error) { return 1, nil })
		}, "card declined"},
		"a key used twice": {recording(t), func(cc *tacklr.CallContext) {
			for range 2 {
				_, _ = tacklr.SideEffect(cc, "charge", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int, error) { return 1, nil })
			}
		}, `side effect "charge" ran twice`},
		"a value JSON cannot hold": {recording(t), func(cc *tacklr.CallContext) {
			_, _ = tacklr.SideEffect(cc, "open", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (chan int, error) { return nil, nil })
		}, "its value cannot be logged"},
		"a record that does not decode": {recorded(t, effect{Key: "charge", Value: []byte(`"x"`)}), func(cc *tacklr.CallContext) {
			_, _ = tacklr.SideEffect(cc, "charge", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int, error) { return 1, nil })
		}, "its record is not a int"},
		"an expiry that names no credential": {recording(t), func(cc *tacklr.CallContext) {
			_, _ = tacklr.SideEffect(cc, "sync", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (int, error) { return 0, credential.ErrExpired })
		}, "none can be renewed"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fails := toolOf("fails", func(cc *tacklr.CallContext) (string, error) {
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
	fanOut := toolOf("fan_out", func(cc *tacklr.CallContext) (string, error) {
		got := make([]string, 4)
		var wg sync.WaitGroup
		for i := range got {
			wg.Go(func() {
				got[i], _ = tacklr.SideEffect(cc, fmt.Sprint("part", i), tacklr.Retry{}, func(_ context.Context, at tacklr.Attempt) (string, error) {
					runs.Add(1)
					return at.Key[strings.LastIndex(at.Key, "/")+1:], nil
				})
			})
		}
		wg.Wait()
		return strings.Join(got, ","), nil
	})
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

// TestSideEffect_anUnloggedEndRunsAgainOnTheCallsNextRun: a side effect the user's
// credentials expired in fails its call with them, a cancel ends it, and
// one whose value or error the ledger refused stops its run;
// each runs again on the call's next run.
func TestSideEffect_anUnloggedEndRunsAgainOnTheCallsNextRun(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		err     error
		refused bool
		callErr error
		want    string
	}{
		"expired credentials": {err: &credential.Expired{Credentials: []string{"crm"}}, callErr: credential.ErrExpired},
		"a cancel":            {err: context.Canceled, want: context.Canceled.Error()},
		"a refused value":     {refused: true, want: context.Canceled.Error()},
		"a refused error":     {err: tacklr.ErrNetwork, refused: true, want: context.Canceled.Error()},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			var runs atomic.Int32
			first := true
			push := toolOf("push", func(cc *tacklr.CallContext) (string, error) {
				return tacklr.SideEffect(cc, "push", tacklr.Retry{}, func(context.Context, tacklr.Attempt) (string, error) {
					runs.Add(1)
					if first {
						first = false
						return "", tc.err
					}
					return "pushed", nil
				})
			})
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
			if !errors.Is(err, tc.callErr) || !strings.Contains(result, tc.want) {
				t.Fatalf("result %q %v; want %q, %v", result, err, tc.want, tc.callErr)
			}
			if againErr != nil || again != "pushed" || runs.Load() != 2 {
				t.Fatalf("again %q %v after %d runs; want the push run again", again, againErr, runs.Load())
			}
		})
	}
}

// TestSideEffect_anExpiredCredentialRefreshesAndRunsAgainAtOnce: an
// attempt that fails with the user's credentials expired refreshes, with
// the host's Credentials of the session's root, the ones a *credential.Expired
// names, else the ones it read, and runs again at once with the new
// token, taking none of its Attempts.
func TestSideEffect_anExpiredCredentialRefreshesAndRunsAgainAtOnce(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		expired error
		want    string
	}{
		"an expiry refreshes what the attempt read": {expired: fmt.Errorf("crm: %w", credential.ErrExpired), want: "crm"},
		"the credentials an expiry names win":       {expired: &credential.Expired{Credentials: []string{"mail"}}, want: "mail"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			creds := testcreds.New(credential.Credential{Name: "crm", Token: "old"}, credential.Credential{Name: "mail", Token: "old"})
			creds.Renews(credential.Credential{Name: tc.want, Token: "new"})
			syncs := toolOf("sync", func(cc *tacklr.CallContext) (string, error) {
				return tacklr.SideEffect(cc, "sync", tacklr.Retry{}, func(ctx context.Context, at tacklr.Attempt) (string, error) {
					c, err := at.Credential(ctx, tc.want)
					if err != nil || c.Token == "old" {
						return "", cmp.Or(err, tc.expired)
					}
					return "synced with " + c.Token, nil
				})
			})
			log := recording(t)

			// Act
			result, err := runWith(t, syncs, log, creds)

			// Assert
			if err != nil || result != "synced with new" {
				t.Fatalf("result %q %v; want the new token's run", result, err)
			}
			want := []testcreds.Call{{Op: "get", Session: "root", Name: tc.want}, {Op: "refresh", Session: "root", Name: tc.want}}
			if !slices.Equal(creds.Calls(), want) {
				t.Fatalf("calls %+v; want %+v", creds.Calls(), want)
			}
		})
	}
}

// TestSideEffect_credentialsThatCannotRefreshLapse: a credential the host
// cannot refresh, one refused again once refreshed, and one with no
// Credentials end the side effect with a *credential.Expired naming it, and so
// does an expiry its Retry does not refresh.
func TestSideEffect_credentialsThatCannotRefreshLapse(t *testing.T) {
	t.Parallel()
	refused := testcreds.New(credential.Credential{Name: "crm", Token: "old"})
	refusedAgain := testcreds.New(credential.Credential{Name: "crm", Token: "old"})
	refusedAgain.Renews(credential.Credential{Name: "crm", Token: "new"})
	for name, tc := range map[string]struct {
		creds     credential.Credentials
		retry     tacklr.Retry
		refreshes int
	}{
		"a refresh the host refuses":       {creds: refused, refreshes: 1},
		"a refreshed token refused again":  {creds: refusedAgain, refreshes: 1},
		"a credential the user never had":  {creds: testcreds.New(), refreshes: 1},
		"no credentials":                   {},
		"a retry that refreshes no expiry": {creds: testcreds.New(credential.Credential{Name: "crm", Token: "old"}), retry: tacklr.Retry{RetryOn: []tacklr.ErrorKind{}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			syncs := toolOf("sync", func(cc *tacklr.CallContext) (string, error) {
				return tacklr.SideEffect(cc, "sync", tc.retry, func(ctx context.Context, at tacklr.Attempt) (string, error) {
					if _, err := at.Credential(ctx, "crm"); err != nil {
						return "", err
					}
					return "", &credential.Expired{Credentials: []string{"crm"}}
				})
			})
			log := recording(t)

			// Act
			_, err := runWith(t, syncs, log, tc.creds)

			// Assert
			exp, ok := errors.AsType[*credential.Expired](err)
			if !ok || !slices.Equal(exp.Credentials, []string{"crm"}) {
				t.Fatalf("err %v; want crm lapsed", err)
			}
			if store, ok := tc.creds.(*testcreds.Store); ok && countOp(store.Calls(), "refresh") != tc.refreshes {
				t.Fatalf("calls %+v; want %d refreshes", store.Calls(), tc.refreshes)
			}
		})
	}
}

// unreachable is a host's Credentials whose refresh fails with err.
type unreachable struct {
	*testcreds.Store
	err error
}

// Refresh fails with the host's error.
func (u unreachable) Refresh(context.Context, string, credential.Credential) (credential.Credential, error) {
	return credential.Credential{}, u.err
}

// TestSideEffect_aRefreshThatFailsIsTheAttemptsError: a refresh that fails
// for a reason of its own, not the user's lapsed credentials, is the
// error of the attempt that hit the expiry, which the retry handles.
func TestSideEffect_aRefreshThatFailsIsTheAttemptsError(t *testing.T) {
	t.Parallel()
	// Arrange
	creds := unreachable{Store: testcreds.New(credential.Credential{Name: "crm", Token: "old"}), err: errors.New("the token store is down")}
	syncs := toolOf("sync", func(cc *tacklr.CallContext) (string, error) {
		_, err := tacklr.SideEffect(cc, "sync", tacklr.Retry{}, func(ctx context.Context, at tacklr.Attempt) (string, error) {
			if _, err := at.Credential(ctx, "crm"); err != nil {
				return "", err
			}
			return "", credential.ErrExpired
		})
		return "", err
	})
	log := recording(t)

	// Act
	out, err := runWith(t, syncs, log, creds)

	// Assert
	if rec := log.records[effectScope{Call: "c1"}]["sync"]; err != nil || out != "sync: the token store is down" || rec.Err == nil || rec.Err.Text != "the token store is down" {
		t.Fatalf("out %q %v, logged %+v; want the store's error logged as the side effect's", out, err, log.records)
	}
}

// countOp is how many of calls are op.
func countOp(calls []testcreds.Call, op string) int {
	n := 0
	for _, c := range calls {
		if c.Op == op {
			n++
		}
	}
	return n
}
