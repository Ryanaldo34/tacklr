package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/ryanaldo34/tacklr/engine/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/session"
)

// effect is the record of one side effect of a call, by its key: the
// value it ended with as JSON, or its terminal error; while it runs
// again, how many of its attempts failed. A job the call queued is one of
// its side effects, by the job's key: its record is the job's end.
type effect struct {
	Key    string             `json:"key"`
	Value  json.RawMessage    `json:"value,omitempty"`
	Err    *fault.EffectError `json:"err,omitempty"`
	Failed int                `json:"failed,omitempty"`
}

// effectRecords are a session's records of the side effects of its
// calls and jobs, by scope and key: those of the open round's calls and
// of the calls with running jobs, as its log holds them.
type effectRecords map[effectScope]map[string]effect

// keep makes rec the record of its key in sc, the one a rerun gets: of
// the records logged for a key, the last wins.
func (r effectRecords) keep(sc effectScope, rec effect) {
	if r[sc] == nil {
		r[sc] = map[string]effect{}
	}
	r[sc][rec.Key] = rec
}

// record logs rec, a record of a side effect of the run, before the side
// effect goes on: one that ended, or a failed attempt of one that runs
// again; the session keeps it once it is logged. A record the ledger
// refuses stops the run with the ledger's error, and fails with it.
func (r *runContext) record(ctx context.Context, rec effect) error {
	s := r.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.append(ctx, ledger.Write{Entries: []ledger.Entry{effectEntry(r.sc, rec)}}); err != nil {
		r.stop(err)
		return err
	}
	s.records.keep(r.sc, rec)
	return nil
}

// effectStart is how a side effect of a run starts: Ended is its record
// when it ended before; else Failed is how many of its attempts failed
// before, Stable its key across reruns, Timeout bounds each attempt and
// Refresh says whether an attempt whose credentials expired refreshes
// them.
type effectStart struct {
	Ended   *effect
	Failed  int
	Stable  string
	Timeout time.Duration
	Refresh bool
}

// startEffect starts side effect key of the run under retry (beginEffect):
// its record once it ended, else how its attempts run. A run that replays
// fails with ErrInvalid for a key with no record, without running it.
func (r *runContext) startEffect(key string, retry agenthost.Retry) (effectStart, error) {
	rec, err := r.beginEffect(key)
	running := rec.Value == nil && rec.Err == nil
	switch {
	case err != nil:
		return effectStart{}, err
	case !running:
		return effectStart{Ended: &rec}, nil
	case r.replay:
		return effectStart{}, fmt.Errorf("%w: side effect %q of call %s has no record to replay. A tool must run the same side effects on every run", fault.ErrInvalid, key, r.callID)
	}
	return effectStart{Failed: rec.Failed, Stable: r.scope + "/" + key, Timeout: agenthost.Duration(retry.TimeoutMS), Refresh: retries(retry, fault.KindAuthExpired)}, nil
}

// beginEffect starts side effect key of the run: its record, which has
// its outcome once it ended, or how many of its attempts failed. A key
// the run used already fails the run, and so does a fatal outcome.
func (r *runContext) beginEffect(key string) (effect, error) {
	r.mu.Lock()
	used := r.used[key]
	if r.used == nil {
		r.used = map[string]bool{}
	}
	r.used[key] = true
	r.mu.Unlock()
	if used {
		return effect{}, r.fail(fmt.Errorf("%w: side effect %q ran twice in one run of call %s. Give each side effect of a call its own key", fault.ErrInvalid, key, r.callID))
	}
	r.s.mu.Lock()
	rec, ok := r.s.records[r.sc][key]
	r.s.mu.Unlock()
	if !ok {
		rec.Key = key
	}
	if rec.Err != nil && rec.Err.Fatal {
		_ = r.fail(rec.Err)
	}
	return rec, nil
}

// failEffect is what follows the failed-th failed attempt of side effect
// key under retry, whose error was of kind with text: the verdict, the
// backoff before the next attempt when it runs again, and the error that
// ends the side effect when it runs no more (terminal or fatal). It logs
// the attempt's record, with Failed for one that runs again and the error
// for one that ends; a stop (a cancel, credentials that lapsed) logs
// nothing. One that runs again is a live EventRetrying for the
// subscribers that listen now, and a fatal one fails the run. It fails
// with the ledger's error (record).
func (r *runContext) failEffect(ctx context.Context, key string, retry agenthost.Retry, failed int, kind fault.Kind, text string) (string, time.Duration, *fault.EffectError, error) {
	v, wait := verdict(retry, failed, kind)
	rec := effect{Key: key}
	switch v {
	case agenthost.VerdictStop:
		return v, 0, nil, nil
	case agenthost.VerdictRetry:
		rec.Failed = failed
	default:
		rec.Err = &fault.EffectError{Text: text, Kind: kind, Fatal: v == agenthost.VerdictFatal}
	}
	if err := r.record(ctx, rec); err != nil {
		return v, 0, nil, err
	}
	switch v {
	case agenthost.VerdictRetry:
		r.emit(session.Event{Type: session.EventRetrying, MessageID: r.callID, Retrying: &session.Retrying{Key: key, Attempt: failed, Wait: wait, Kind: string(kind)}})
	case agenthost.VerdictFatal:
		_ = r.fail(rec.Err)
	}
	return v, wait, rec.Err, nil
}

// sideEffect runs fn, one external effect of the engine's own tool (an
// MCP tool's call), once for the call, as an agent host's SideEffect
// does: once it ended, its outcome is logged, and a run of the call again
// gets that outcome back without running fn. retry is how fn runs again
// when it fails; each failed attempt is logged. An error that runs it no
// more is logged and returned as a *fault.EffectError.
func (r *runContext) sideEffect(key string, retry agenthost.Retry, fn func(ctx context.Context) (string, error)) (string, error) {
	start, err := r.startEffect(key, retry)
	switch {
	case err != nil:
		return "", err
	case start.Ended != nil && start.Ended.Err != nil:
		return "", start.Ended.Err
	case start.Ended != nil:
		var out string
		if err := json.Unmarshal(start.Ended.Value, &out); err != nil {
			return "", r.fail(fmt.Errorf("side effect %q: its record is not a string: %w", key, err))
		}
		return out, nil
	}
	var out string
	err = attempts(r.ctx, start.Timeout, start.Failed, func(ctx context.Context) error {
		var err error
		out, err = fn(ctx)
		return err
	}, func(failed int, err error) (time.Duration, error) {
		v, wait, ended, recErr := r.failEffect(r.ctx, key, retry, failed, fault.KindOf(err), err.Error())
		switch {
		case recErr != nil:
			return 0, recErr
		case v == agenthost.VerdictRetry:
			return wait, nil
		case v == agenthost.VerdictStop:
			return 0, err
		}
		return 0, ended
	})
	if err != nil {
		return "", err
	}
	raw, _ := json.Marshal(out)
	return out, r.record(r.ctx, effect{Key: key, Value: raw})
}
