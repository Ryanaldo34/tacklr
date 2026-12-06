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

	"github.com/ryanaldo34/tacklr/vfs/mount"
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
// session's log holds them, by key, and Record, which logs one before
// SideEffect goes on: a side effect that ended, or a failed attempt of one
// that runs again. Record's error ends the side effect with it,
// unrecorded. A nil Record logs nothing.
type Effects struct {
	Recorded map[string]Effect
	Record   func(ctx context.Context, e Effect) error
}

// Attempt is one attempt of a side effect: its stable key, and the
// credentials of the session's user it reads (Credential).
type Attempt struct {
	// Key is stable across reruns (the session's id, the call's id, a
	// job's key in a job, and the side effect's key), for an API that
	// takes an idempotency key.
	Key string
	ctx context.Context
	run *credentialRun
}

// Credential is the credential name of the session's user, which the
// host's Credentials gives for the root of the session's tree, and
// records that the attempt used it: once SideEffect refreshed it, the
// refreshed one. With no Credentials, and when the user has none, it is
// ErrAuthExpired; Get's other errors are its own. Never log its token.
func (at Attempt) Credential(name string) (mount.Credential, error) {
	r := at.run
	r.mu.Lock()
	c, fresh := r.fresh[name]
	r.read[name] = cmp.Or(c, mount.Credential{Name: name})
	r.mu.Unlock()
	switch {
	case fresh:
		return c, nil
	case r.creds == nil:
		return mount.Credential{}, &mount.Expired{Credentials: []string{name}}
	}
	c, err := r.creds.Get(at.ctx, r.session, name)
	if err != nil {
		return mount.Credential{}, err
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
	creds   mount.Credentials
	session string

	mu    sync.Mutex
	read  map[string]mount.Credential
	fresh map[string]mount.Credential
}

// refresh refreshes the credentials an attempt's err expired: the ones
// err names (a *mount.Expired), else the ones the attempt read, each at
// most once per attempt (done). It fails with a *mount.Expired naming
// the ones that lapsed, which are all of them with no Credentials, and
// with a transient error of a refresh.
func (r *credentialRun) refresh(ctx context.Context, err error, done map[string]bool) error {
	r.mu.Lock()
	names := slices.Sorted(maps.Keys(r.read))
	read := maps.Clone(r.read)
	r.mu.Unlock()
	if exp, ok := errors.AsType[*mount.Expired](err); ok && len(exp.Credentials) > 0 {
		names = exp.Credentials
	}
	lapsed := &mount.Expired{}
	for _, name := range names {
		if done[name] || r.creds == nil {
			lapsed.Credentials = append(lapsed.Credentials, name)
			continue
		}
		done[name] = true
		c, err := r.creds.Refresh(ctx, r.session, cmp.Or(read[name], mount.Credential{Name: name}))
		switch {
		case errors.Is(err, ErrAuthExpired):
			lapsed.Credentials = append(lapsed.Credentials, name)
		case err != nil:
			return err
		default:
			r.mu.Lock()
			r.fresh[name] = c
			r.mu.Unlock()
		}
	}
	if len(names) == 0 || len(lapsed.Credentials) > 0 {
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
// An attempt that fails with the user's credentials expired
// (ErrAuthExpired), when RetryOn has KindAuthExpired, refreshes them with
// the host's Credentials: the ones a *mount.Expired names, else the ones
// the attempt read, each at most once per attempt. Then fn runs again at
// once, with the refreshed ones, and that takes none of retry's
// Attempts. Credentials that could not refresh end the side effect with
// a *mount.Expired naming them, logged by nothing: the call has no
// result, and its session waits until the host renews them
// (engine.Engine.Renewed) or a prompt or resume comes, then runs it again.
func SideEffect[T any](cc *CallContext, key string, retry Retry, fn func(ctx context.Context, at Attempt) (T, error)) (T, error) {
	var v T
	rec, err := cc.beginEffect(key)
	switch {
	case err != nil:
		return v, err
	case rec.Err != nil:
		return v, rec.Err
	case rec.Value != nil:
		if err := json.Unmarshal(rec.Value, &v); err != nil {
			return v, cc.fail(fmt.Errorf("side effect %q: its record is not a %T: %w", key, v, err))
		}
		return v, nil
	}
	stable := cc.scope + "/" + key
	run := &credentialRun{creds: cc.creds, session: cc.root, fresh: map[string]mount.Credential{}}
	refreshes := slices.Contains(retry.retryOn(), KindAuthExpired)
	err = retry.loop(cc.ctx, rec.Failed, func(ctx context.Context) error {
		done := map[string]bool{}
		for {
			run.mu.Lock()
			run.read = map[string]mount.Credential{}
			run.mu.Unlock()
			var err error
			v, err = fn(ctx, Attempt{Key: stable, ctx: ctx, run: run})
			if err == nil || !refreshes || KindOf(err) != KindAuthExpired {
				return err
			}
			if err := run.refresh(ctx, err, done); err != nil {
				return err
			}
		}
	}, func(failed int, err error) (time.Duration, error) {
		rec, wait, recErr := cc.failEffect(cc.ctx, key, retry, failed, KindOf(err), err.Error())
		switch {
		case recErr != nil:
			return 0, recErr
		case rec.Err != nil:
			return 0, rec.Err
		case rec.Failed == 0:
			return 0, err
		}
		return wait, nil
	})
	if err != nil {
		var zero T
		return zero, err
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return v, cc.fail(fmt.Errorf("side effect %q: its value cannot be logged: %w", key, err))
	}
	return v, cc.record(cc.ctx, Effect{Key: key, Value: raw})
}

// beginEffect starts side effect key of the run: its record, which has
// its outcome once it ended, or how many of its attempts failed. A key
// the run used already fails the call, and so does a fatal outcome.
func (cc *CallContext) beginEffect(key string) (Effect, error) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if cc.used[key] {
		return Effect{}, cc.failLocked(fmt.Errorf("%w: side effect %q ran twice in one run of call %s. Give each side effect of a call its own key", ErrInvalid, key, cc.in.Tool.ID))
	}
	if cc.used == nil {
		cc.used = map[string]bool{}
	}
	cc.used[key] = true
	rec, ok := cc.effects.Recorded[key]
	if !ok {
		rec.Key = key
	}
	if rec.Err != nil && rec.Err.Fatal {
		_ = cc.failLocked(rec.Err)
	}
	return rec, nil
}

// failEffect is what follows the failed-th failed attempt of side effect
// key under retry, whose error was of kind with text: the record it
// logged and the backoff before its next attempt. The record has Failed
// for an attempt that runs again, and Err for the error that ends the
// side effect, which a fatal one fails the call with; it has neither for
// an end nothing logs (a cancel, credentials that lapsed). It fails with
// Record's error.
func (cc *CallContext) failEffect(ctx context.Context, key string, retry Retry, failed int, kind ErrorKind, text string) (Effect, time.Duration, error) {
	v, wait := retry.next(failed, kind)
	rec := Effect{Key: key}
	switch v {
	case verdictStop:
		return rec, 0, nil
	case verdictRetry:
		rec.Failed = failed
	default:
		rec.Err = &EffectError{Text: text, Kind: kind, Fatal: v == verdictFatal}
	}
	if err := cc.record(ctx, rec); err != nil {
		return Effect{}, 0, err
	}
	if v == verdictFatal {
		_ = cc.fail(rec.Err)
	}
	return rec, wait, nil
}

// record logs rec. Once the run ended, it logs nothing.
func (cc *CallContext) record(ctx context.Context, rec Effect) error {
	cc.mu.Lock()
	sealed := cc.sealed
	cc.mu.Unlock()
	if sealed || cc.effects.Record == nil {
		return nil
	}
	return cc.effects.Record(ctx, rec)
}

// fail fails the call with err, unless it failed already, and returns
// err.
func (cc *CallContext) fail(err error) error {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return cc.failLocked(err)
}

func (cc *CallContext) failLocked(err error) error {
	cc.fatal = cmp.Or(cc.fatal, err)
	return err
}

// failure is the error the call failed with, if any.
func (cc *CallContext) failure() error {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return cc.fatal
}
