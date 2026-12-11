package harness

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/session"
)

// effectLog is the side effects a session's log keeps, by key.
type effectLog struct {
	mu   sync.Mutex
	kept map[string]Effect
}

// run runs fn as the side effect "call" of a run of call c1 with the
// log's records, under retry.
func (l *effectLog) run(t *testing.T, retry fault.Retry, fn func(context.Context) (string, error)) (string, error) {
	t.Helper()
	l.mu.Lock()
	recorded := maps.Clone(l.kept)
	l.mu.Unlock()
	r := &runContext{ctx: t.Context(), callID: "c1", scope: "s/c1", emit: func(session.Event) {}, effects: Effects{Recorded: recorded, Record: func(_ context.Context, e Effect) error {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.kept = KeepEffect(l.kept, e)
		return nil
	}}}
	return r.sideEffect("call", retry, fn)
}

// TestSideEffect_anMCPCallRunsAgainAsItsRetrySaysAndARerunGetsItsRecord:
// an MCP tool's call that fails with a kind its retry runs again runs
// again, and one that fails with any other kind ends with its error; a
// rerun of the call gets the value or the error logged, without calling
// the server, and a record that is no string fails the run.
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
	found, refused := &effectLog{}, &effectLog{}
	corrupt := &effectLog{kept: map[string]Effect{"call": {Key: "call", Value: json.RawMessage(`1`)}}}

	// Act
	first, firstErr := found.run(t, retry, flaky)
	again, againErr := found.run(t, retry, flaky)
	_, refusedErr := refused.run(t, retry, invalid)
	_, rerunErr := refused.run(t, retry, invalid)
	_, corruptErr := corrupt.run(t, retry, flaky)

	// Assert
	if first != "found" || again != "found" || errors.Join(firstErr, againErr) != nil {
		t.Fatalf("the call %q %v, then %q %v; want it found after one more attempt, then its record", first, firstErr, again, againErr)
	}
	var ended *fault.EffectError
	if !errors.As(refusedErr, &ended) || ended.Kind != fault.KindCorrection || !errors.Is(rerunErr, fault.ErrCorrection) || calls != 3 {
		t.Fatalf("refused %v, then %v after %d calls; want the correction ended and logged, without a call on the rerun", refusedErr, rerunErr, calls)
	}
	if corruptErr == nil {
		t.Fatal("a record that is no string ran")
	}
}
