package tacklr

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/session"
)

// Effect is the record of one side effect of a call, by its key: the
// value it ended with as JSON, or its terminal error; while it runs
// again, how many of its attempts failed. A job the call queued is one of
// its side effects, by the job's key: its record is the job's end.
type Effect struct {
	Key    string          `json:"key"`
	Value  json.RawMessage `json:"value,omitempty"`
	Err    *EffectError    `json:"err,omitempty"`
	Failed int             `json:"failed,omitempty"`
}

// EffectError is the terminal error of a side effect, as its record keeps
// it and SideEffect returns it, when it ran and on every rerun: the text
// and the kind of the error its last attempt failed with, and whether it
// failed its call. errors.Is matches the sentinel of its kind.
type EffectError struct {
	Text  string    `json:"text"`
	Kind  ErrorKind `json:"kind"`
	Fatal bool      `json:"fatal,omitempty"`
}

func (e *EffectError) Error() string { return e.Text }

func (e *EffectError) Is(target error) bool {
	i := slices.IndexFunc(kinds, func(k sentinel) bool { return k.kind == e.Kind })
	return i >= 0 && kinds[i].err == target
}

// Effects are the side effects of a call, or of one of its jobs, as its
// session's log holds them, by key (KeepEffect), and Record, which logs
// one before SideEffect goes on: a side effect that ended, or a failed
// attempt of one that runs again. Record is required; its error ends the
// side effect with it, unrecorded.
type Effects struct {
	Recorded map[string]Effect
	Record   func(ctx context.Context, e Effect) error
}

// KeepEffect is recorded with rec as the record of its key, the one a
// rerun gets: of the records logged for a key, the last wins. A nil
// recorded is a new map.
func KeepEffect(recorded map[string]Effect, rec Effect) map[string]Effect {
	if recorded == nil {
		recorded = map[string]Effect{}
	}
	recorded[rec.Key] = rec
	return recorded
}

// Attempt is one attempt of a side effect: its stable key, and the
// credentials of the session's user it reads (Credential).
type Attempt struct {
	// Key is stable across reruns (the session's id, the call's id, a
	// job's key in a job, and the side effect's key), for an API that
	// takes an idempotency key.
	Key string
	run *credentialRun
}

// Credential is the credential name of the session's user, which the
// host's Credentials gives for the root of the session's tree, and
// records that the attempt used it: once SideEffect refreshed it, the
// refreshed one. With no Credentials, and when the user has none, it is
// a *credential.Expired naming it; Get's other errors are its own. Never log
// its token.
func (at Attempt) Credential(ctx context.Context, name string) (credential.Credential, error) {
	r := at.run
	r.mu.Lock()
	c, fresh := r.fresh[name]
	r.read[name] = cmp.Or(c, credential.Credential{Name: name})
	r.mu.Unlock()
	switch {
	case fresh:
		return c, nil
	case r.creds == nil:
		return credential.Credential{}, &credential.Expired{Credentials: []string{name}}
	}
	c, err := r.creds.Get(ctx, r.session, name)
	if err != nil {
		return credential.Credential{}, credential.Named(name, err)
	}
	r.mu.Lock()
	r.read[name] = c
	r.mu.Unlock()
	return c, nil
}

// credentialRun is the credentials of one side effect's run: the host's
// source, by the root session, what its attempt read, by name, and the
// ones it refreshed.
type credentialRun struct {
	creds   credential.Credentials
	session string

	mu    sync.Mutex
	read  map[string]credential.Credential
	fresh map[string]credential.Credential
}

// refresh refreshes the credentials an attempt's err expired: the ones
// err names (a *credential.Expired), else the ones the attempt read, each at
// most once per attempt (done). It fails with a *credential.Expired naming
// the ones that lapsed, which are all of them with no Credentials, with
// a transient error of a refresh, and with ErrFailed when err names none
// and the attempt read none, so there is nothing to renew.
func (r *credentialRun) refresh(ctx context.Context, err error, done map[string]bool) error {
	r.mu.Lock()
	names := slices.Sorted(maps.Keys(r.read))
	read := maps.Clone(r.read)
	r.mu.Unlock()
	if exp, ok := errors.AsType[*credential.Expired](err); ok && len(exp.Credentials) > 0 {
		names = exp.Credentials
	}
	if len(names) == 0 {
		return fmt.Errorf("%w: credentials expired (%s), but the side effect read none with Attempt.Credential and named none in a *credential.Expired, so none can be renewed", ErrFailed, err.Error())
	}
	lapsed := &credential.Expired{}
	for _, name := range names {
		if done[name] || r.creds == nil {
			lapsed.Credentials = append(lapsed.Credentials, name)
			continue
		}
		done[name] = true
		c, err := r.creds.Refresh(ctx, r.session, cmp.Or(read[name], credential.Credential{Name: name}))
		switch {
		case errors.Is(err, credential.ErrExpired):
			lapsed.Credentials = append(lapsed.Credentials, name)
		case err != nil:
			return err
		default:
			r.mu.Lock()
			r.fresh[name] = c
			r.mu.Unlock()
		}
	}
	if len(lapsed.Credentials) > 0 {
		return lapsed
	}
	return nil
}

// SideEffect runs fn, one external effect of a tool's call (the send, the
// charge, the fetch), once for the call: once it ended, its outcome is
// logged, and a run of the call again after a crash gets that outcome
// back without running fn. Wrap only the external effect in it, and keep
// the rest of the tool in its body, which must do the same between side
// effects on each run: a rerun runs the tool from the top, and each side
// effect whose key has a record returns it. key names the side effect in
// its call; each side effect of a run needs its own (a key used twice
// fails the call), and side effects with keys of their own may run from
// goroutines at once. A record no side effect of a rerun asks for is not
// used.
//
// fn gets the call's context and its Attempt: a key stable across reruns,
// and the user's credentials it reads (Attempt.Credential). retry is how
// fn runs again when it fails (see Retry): an error of a kind in RetryOn
// runs it again after a backoff, and each failed attempt is logged, so a
// rerun goes on with the attempts left. An error that runs it no more is
// logged and returned as an *EffectError: a fatal one (FailOn) also fails
// the call whatever the tool returns. A cancel ends it with fn's error,
// and logs nothing. fn's value is logged as JSON.
//
// An attempt that fails with the user's credentials expired refreshes
// them as KindAuthExpired says.
func SideEffect[T any](rc RunContext, key string, retry Retry, fn func(ctx context.Context, at Attempt) (T, error)) (T, error) {
	var v T
	r := rc.run()
	start, err := r.begin(key, retry)
	switch {
	case err != nil:
		return v, err
	case start.Ended != nil && start.Ended.Err != nil:
		return v, start.Ended.Err
	case start.Ended != nil:
		if err := json.Unmarshal(start.Ended.Value, &v); err != nil {
			return v, r.fail(fmt.Errorf("side effect %q: its record is not a %T: %w", key, v, err))
		}
		return v, nil
	}
	run := &credentialRun{creds: r.creds, session: r.root, fresh: map[string]credential.Credential{}}
	err = Retry{Timeout: start.Timeout}.loop(r.ctx, start.Failed, func(ctx context.Context) error {
		done := map[string]bool{}
		for {
			run.mu.Lock()
			run.read = map[string]credential.Credential{}
			run.mu.Unlock()
			var err error
			v, err = fn(ctx, Attempt{Key: start.Stable, run: run})
			if err == nil || !start.Refresh || KindOf(err) != KindAuthExpired {
				return err
			}
			if err := run.refresh(ctx, err, done); err != nil {
				return err
			}
		}
	}, func(failed int, err error) (time.Duration, error) {
		return r.failed(key, retry, failed, err)
	})
	if err != nil {
		var zero T
		return zero, err
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return v, r.fail(fmt.Errorf("side effect %q: its value cannot be logged: %w", key, err))
	}
	return v, r.ended(key, raw)
}

// effectStart is how a side effect of a run starts: Ended is its record
// when it ended before; else Failed is how many of its attempts failed
// before, Stable its key across reruns, Timeout bounds each attempt and
// Refresh says whether an attempt whose credentials expired refreshes
// them.
type effectStart struct {
	Ended   *Effect
	Failed  int
	Stable  string
	Timeout time.Duration
	Refresh bool
}

// begin starts side effect key of the run under retry: through its
// agent host's engine for a run in an agent host (effect.begin), else startEffect.
func (r *runContext) begin(key string, retry Retry) (effectStart, error) {
	if r.hooks != nil {
		return r.hooks.begin(r, key, retry)
	}
	return r.startEffect(key, retry)
}

// failed is what follows the failed-th failed attempt of side effect key
// under retry, which failed with err: the wait before the next attempt, or
// the error that ends the side effect (then). Its engine decides it for a
// run in an agent host (effect.fail), and failEffect for any other.
func (r *runContext) failed(key string, retry Retry, failed int, err error) (time.Duration, error) {
	if r.hooks != nil {
		return r.hooks.fail(r, key, err)
	}
	v, wait, ended, recErr := r.failEffect(r.ctx, key, retry, failed, KindOf(err), err.Error())
	if recErr != nil {
		return 0, recErr
	}
	return v.then(wait, ended, err)
}

// ended logs raw as the value side effect key ended with: through its
// agent host's engine for a run in an agent host (effect.end), else with Record.
func (r *runContext) ended(key string, raw json.RawMessage) error {
	if r.hooks != nil {
		return r.hooks.request(r.ctx, r.job, agenthost.TypeEffectEnd, agenthost.EffectEnd{Key: key, Value: raw}, new(struct{}))
	}
	return r.effects.Record(r.ctx, Effect{Key: key, Value: raw})
}

// startEffect starts side effect key of the run under retry (beginEffect):
// its record once it ended, else how its attempts run. A run that replays
// fails with ErrInvalid for a key with no record, without running it.
func (r *runContext) startEffect(key string, retry Retry) (effectStart, error) {
	rec, err := r.beginEffect(key)
	running := rec.Value == nil && rec.Err == nil
	switch {
	case err != nil:
		return effectStart{}, err
	case !running:
		return effectStart{Ended: &rec}, nil
	case r.replay:
		return effectStart{}, fmt.Errorf("%w: side effect %q of call %s has no record to replay. A tool must run the same side effects on every run", ErrInvalid, key, r.callID)
	}
	return effectStart{Failed: rec.Failed, Stable: r.scope + "/" + key, Timeout: retry.Timeout, Refresh: slices.Contains(retry.retryOn(), KindAuthExpired)}, nil
}

// beginEffect starts side effect key of the run: its record, which has
// its outcome once it ended, or how many of its attempts failed. A key
// the run used already fails the run, and so does a fatal outcome.
func (r *runContext) beginEffect(key string) (Effect, error) {
	r.mu.Lock()
	used := r.used[key]
	if r.used == nil {
		r.used = map[string]bool{}
	}
	r.used[key] = true
	r.mu.Unlock()
	if used {
		return Effect{}, r.fail(fmt.Errorf("%w: side effect %q ran twice in one run of call %s. Give each side effect of a call its own key", ErrInvalid, key, r.callID))
	}
	rec, ok := r.effects.Recorded[key]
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
// with Record's error.
func (r *runContext) failEffect(ctx context.Context, key string, retry Retry, failed int, kind ErrorKind, text string) (verdict, time.Duration, *EffectError, error) {
	v, wait := retry.next(failed, kind)
	rec := Effect{Key: key}
	switch v {
	case verdictStop:
		return v, 0, nil, nil
	case verdictRetry:
		rec.Failed = failed
	default:
		rec.Err = &EffectError{Text: text, Kind: kind, Fatal: v == verdictFatal}
	}
	if err := r.effects.Record(ctx, rec); err != nil {
		return v, 0, nil, err
	}
	switch v {
	case verdictRetry:
		r.emit(session.Event{Type: session.EventRetrying, MessageID: r.callID, Retrying: &session.Retrying{Key: key, Attempt: failed, Wait: wait, Kind: string(kind)}})
	case verdictFatal:
		_ = r.fail(rec.Err)
	}
	return v, wait, rec.Err, nil
}
