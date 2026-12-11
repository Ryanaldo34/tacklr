package engine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/session"
)

// sideEffectOf runs fn as the side effect "call" of a run of call c1 of
// s, under retry.
func sideEffectOf(t *testing.T, s *sess, retry fault.Retry, fn func(context.Context) (string, error)) (string, error) {
	t.Helper()
	r := &runContext{ctx: t.Context(), callID: "c1", scope: "s/c1", emit: func(session.Event) {}, s: s, sc: effectScope{Call: "c1"}, stop: func(error) {}}
	return r.sideEffect("call", retry, fn)
}

// TestSideEffect_anMCPCallRunsAgainAsItsRetrySaysAndARerunGetsItsRecord:
// an MCP tool's call that fails with a kind its retry runs again runs
// again, and one that fails with any other kind ends with its error; a
// rerun of the call gets the value or the error logged, without calling
// the server, a record that is no string fails the run, and an attempt
// the ledger cannot log ends the side effect with the ledger's error.
func TestSideEffect_anMCPCallRunsAgainAsItsRetrySaysAndARerunGetsItsRecord(t *testing.T) {
	t.Parallel()
	// Arrange
	retry := fault.Retry{Attempts: 2, Backoff: time.Millisecond}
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

	// Act
	first, firstErr := sideEffectOf(t, found, retry, flaky)
	again, againErr := sideEffectOf(t, found, retry, flaky)
	_, refusedErr := sideEffectOf(t, refused, retry, invalid)
	_, rerunErr := sideEffectOf(t, refused, retry, invalid)
	_, corruptErr := sideEffectOf(t, corrupt, retry, flaky)
	_, unloggedErr := sideEffectOf(t, unlogged, retry, reset)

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
}
