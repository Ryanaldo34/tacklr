package tacklr

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/credstest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// effectEngine is an engine side that starts each side effect with start,
// keeps each failed attempt it hears of in fails, and answers it as a
// retry of one attempt does.
func effectEngine(start agenthost.EffectStart, fails *[]agenthost.EffectFail) func(agenthost.Envelope) (any, *agenthost.Error) {
	return func(e agenthost.Envelope) (any, *agenthost.Error) {
		var fail agenthost.EffectFail
		switch {
		case e.Type == agenthost.TypeEffectBegin:
			return start, nil
		case e.Type == agenthost.TypeEffectFail && e.Decode(&fail) == nil:
			*fails = append(*fails, fail)
			verdict := agenthost.VerdictTerminal
			switch fault.Kind(fail.Kind) {
			case fault.KindCancelled, fault.KindAuthExpired:
				verdict = agenthost.VerdictStop
			case fault.KindFailed:
				verdict = agenthost.VerdictFatal
			}
			return agenthost.Verdict{Verdict: verdict, Error: &agenthost.Error{Kind: fail.Kind, Text: fail.Text}}, nil
		}
		return struct{}{}, nil
	}
}

// running is the start of a side effect that runs, refreshing expired
// credentials.
var running = agenthost.EffectStart{Go: &agenthost.Go{StableKey: "s/c1/sync", Refresh: true}}

// effectTool is a tool whose call runs fn as its side effect sync, and
// ends with its value.
func effectTool[T any](fn func(ctx context.Context, at Attempt) (T, error)) *Tool {
	return NewTool(ToolConfig{Name: "effects", Handler: func(_ context.Context, cc *CallContext) (string, error) {
		v, err := SideEffect(cc, "sync", Retry{}, fn)
		raw, _ := json.Marshal(v)
		return string(raw), err
	}})
}

// TestSideEffect_returnsItsRecordWithoutRunning: a side effect that ended
// before returns its record, its value or its error, and does not run.
func TestSideEffect_returnsItsRecordWithoutRunning(t *testing.T) {
	t.Parallel()
	runs := 0
	tool := effectTool(func(context.Context, Attempt) (int, error) { runs++; return 0, nil })
	var fails []agenthost.EffectFail

	value := endOf(t, tool, "{}", nil, effectEngine(agenthost.EffectStart{Record: &agenthost.Record{Value: json.RawMessage(`7`)}}, &fails))
	failedRec := endOf(t, tool, "{}", nil, effectEngine(agenthost.EffectStart{Record: &agenthost.Record{Error: &agenthost.Error{Kind: "invalid", Text: "no such card"}}}, &fails))

	if value.Output != "7" || failedRec.Error == nil || failedRec.Error.Text != "no such card" || runs != 0 {
		t.Fatalf("ends %+v and %+v after %d runs; want each record, no run", value, failedRec.Error, runs)
	}
}

// TestSideEffect_failsItsCallWhateverTheToolReturns: a value JSON cannot
// hold, a record that does not decode and an expiry that names no
// credential to renew fail the call.
func TestSideEffect_failsItsCallWhateverTheToolReturns(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		tool  *Tool
		start agenthost.EffectStart
		want  string
	}{
		"a value JSON cannot hold": {effectTool(func(context.Context, Attempt) (chan int, error) { return nil, nil }), running, "its value cannot be logged"},
		"a record that does not decode": {effectTool(func(context.Context, Attempt) (int, error) { return 1, nil }),
			agenthost.EffectStart{Record: &agenthost.Record{Value: json.RawMessage(`"x"`)}}, "its record is not a int"},
		"an expiry that names no credential": {effectTool(func(context.Context, Attempt) (int, error) { return 0, credential.ErrExpired }), running, "none can be renewed"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var fails []agenthost.EffectFail

			end := endOf(t, tc.tool, "{}", nil, effectEngine(tc.start, &fails))

			if end.Error == nil || !strings.Contains(end.Error.Text, tc.want) {
				t.Fatalf("the call ended %+v %+v; want it failed with %q", end, end.Error, tc.want)
			}
		})
	}
}

// TestSideEffect_aFailedAttemptGoesOnAsTheEngineSays: an attempt that
// ran out of the timeout the engine gave it failed on the network; the
// engine's retry runs it again, and that run's value is the side
// effect's. An engine that refuses to hear of the failed attempt ends the
// side effect with its refusal.
func TestSideEffect_aFailedAttemptGoesOnAsTheEngineSays(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		answer     func() (any, *agenthost.Error)
		wantOutput string
		wantError  string
		wantRuns   int
	}{
		"a retry runs it again": {answer: func() (any, *agenthost.Error) { return agenthost.Verdict{Verdict: agenthost.VerdictRetry}, nil },
			wantOutput: "2", wantRuns: 2},
		"a refusal ends it": {answer: func() (any, *agenthost.Error) {
			return nil, &agenthost.Error{Kind: "invalid", Text: "no such side effect"}
		},
			wantError: "no such side effect", wantRuns: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			runs := 0
			tool := effectTool(func(ctx context.Context, _ Attempt) (int, error) {
				runs++
				if runs == 1 {
					<-ctx.Done()
					return 0, ctx.Err()
				}
				return 2, nil
			})
			var fails []agenthost.EffectFail
			engine := func(e agenthost.Envelope) (any, *agenthost.Error) {
				var fail agenthost.EffectFail
				switch {
				case e.Type == agenthost.TypeEffectBegin:
					return agenthost.EffectStart{Go: &agenthost.Go{StableKey: "s/c1/sync", TimeoutMS: 1}}, nil
				case e.Type == agenthost.TypeEffectFail && e.Decode(&fail) == nil:
					fails = append(fails, fail)
					return tc.answer()
				}
				return struct{}{}, nil
			}

			// Act
			end := endOf(t, tool, "{}", nil, engine)

			// Assert
			gotError := ""
			if end.Error != nil {
				gotError = end.Error.Text
			}
			if gotError != tc.wantError || (tc.wantOutput != "" && end.Output != tc.wantOutput) || runs != tc.wantRuns || len(fails) != 1 || fails[0].Kind != string(fault.KindNetwork) {
				t.Fatalf("the call ended %+v %q after %d runs and failed attempts %+v; want %q %q after %d runs and one network failure", end, gotError, runs, fails, tc.wantOutput, tc.wantError, tc.wantRuns)
			}
		})
	}
}

// TestSideEffect_anExpiredCredentialRefreshesAndRunsAgainAtOnce: an
// attempt that fails with the user's credentials expired refreshes, with
// the host's Credentials, the ones a *credential.Expired names, else the
// ones it read, and runs again at once with the new token, without a
// failed attempt.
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
			creds := credstest.New(credential.Credential{Name: "crm", Token: "old"}, credential.Credential{Name: "mail", Token: "old"})
			creds.Renews(credential.Credential{Name: tc.want, Token: "new"})
			tool := effectTool(func(ctx context.Context, at Attempt) (string, error) {
				c, err := at.Credential(ctx, tc.want)
				if err != nil || c.Token == "old" {
					return "", cmp.Or(err, tc.expired)
				}
				return "synced with " + c.Token, nil
			})
			var fails []agenthost.EffectFail

			// Act
			end := endOf(t, tool, "{}", creds, effectEngine(running, &fails))

			// Assert
			if end.Output != `"synced with new"` || len(fails) != 0 {
				t.Fatalf("the call ended %+v after failed attempts %+v; want the new token's run", end, fails)
			}
			if want := []credstest.Call{{Op: "get", Name: tc.want}, {Op: "refresh", Name: tc.want}}; !slices.Equal(creds.Calls(), want) {
				t.Fatalf("calls %+v; want %+v", creds.Calls(), want)
			}
		})
	}
}

// TestSideEffect_credentialsThatCannotRefreshLapse: a credential the host
// cannot refresh, one refused again once refreshed, and one with no
// Credentials end the side effect with the credential expired, and so
// does an expiry the engine says not to refresh.
func TestSideEffect_credentialsThatCannotRefreshLapse(t *testing.T) {
	t.Parallel()
	refusedAgain := credstest.New(credential.Credential{Name: "crm", Token: "old"})
	refusedAgain.Renews(credential.Credential{Name: "crm", Token: "new"})
	noRefresh := agenthost.EffectStart{Go: &agenthost.Go{StableKey: "s/c1/sync"}}
	for name, tc := range map[string]struct {
		creds     credential.Credentials
		start     agenthost.EffectStart
		refreshes int
	}{
		"a refresh the host refuses":      {creds: credstest.New(credential.Credential{Name: "crm", Token: "old"}), start: running, refreshes: 1},
		"a refreshed token refused again": {creds: refusedAgain, start: running, refreshes: 1},
		"a credential the user never had": {creds: credstest.New(), start: running, refreshes: 1},
		"no credentials":                  {start: running},
		"an expiry not to refresh":        {creds: credstest.New(credential.Credential{Name: "crm", Token: "old"}), start: noRefresh},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			tool := effectTool(func(ctx context.Context, at Attempt) (string, error) {
				if _, err := at.Credential(ctx, "crm"); err != nil {
					return "", err
				}
				return "", &credential.Expired{Credentials: []string{"crm"}}
			})
			var fails []agenthost.EffectFail

			// Act
			end := endOf(t, tool, "{}", tc.creds, effectEngine(tc.start, &fails))

			// Assert
			if end.Error == nil || !slices.Equal(end.Error.Expired, []string{"crm"}) || len(fails) != 1 || fails[0].Kind != string(fault.KindAuthExpired) {
				t.Fatalf("the call ended %+v after failed attempts %+v; want crm lapsed", end.Error, fails)
			}
			if store, ok := tc.creds.(*credstest.Store); ok && countOp(store.Calls(), "refresh") != tc.refreshes {
				t.Fatalf("calls %+v; want %d refreshes", store.Calls(), tc.refreshes)
			}
		})
	}
}

// unreachable is a host's Credentials whose refresh fails with err.
type unreachable struct {
	*credstest.Store
	err error
}

// Refresh fails with the host's error.
func (u unreachable) Refresh(context.Context, string, credential.Credential) (credential.Credential, error) {
	return credential.Credential{}, u.err
}

// TestSideEffect_aRefreshThatFailsIsTheAttemptsError: a refresh that fails
// for a reason of its own, not the user's lapsed credentials, is the
// error of the attempt that hit the expiry, which the engine hears of.
func TestSideEffect_aRefreshThatFailsIsTheAttemptsError(t *testing.T) {
	t.Parallel()
	// Arrange
	creds := unreachable{Store: credstest.New(credential.Credential{Name: "crm", Token: "old"}), err: errors.New("the token store is down")}
	tool := effectTool(func(ctx context.Context, at Attempt) (string, error) {
		if _, err := at.Credential(ctx, "crm"); err != nil {
			return "", err
		}
		return "", credential.ErrExpired
	})
	var fails []agenthost.EffectFail

	// Act
	end := endOf(t, tool, "{}", creds, effectEngine(running, &fails))

	// Assert
	if end.Error == nil || end.Error.Text != "the token store is down" || len(fails) != 1 || fails[0].Text != "the token store is down" {
		t.Fatalf("the call ended %+v after failed attempts %+v; want the store's error as the attempt's", end.Error, fails)
	}
}

// countOp is how many of calls are op.
func countOp(calls []credstest.Call, op string) int {
	n := 0
	for _, c := range calls {
		if c.Op == op {
			n++
		}
	}
	return n
}
