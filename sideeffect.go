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

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
)

// Attempt is one attempt of a side effect: its stable key, and the
// credentials of the session's user it reads (Credential).
type Attempt struct {
	// Key is stable across reruns (the session's id, the call's id, a
	// job's key in a job, and the side effect's key), for an API that
	// takes an idempotency key.
	Key string
	run *credentialRun
}

// Credential is the credential name of the session's user, which
// AgentHost.Credentials gives for the root of the session's tree, and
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
		return credential.Credential{}, fault.Named(name, err)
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
	var start agenthost.EffectStart
	err := r.hooks.request(r.ctx, r.job, agenthost.TypeEffectBegin, agenthost.EffectBegin{Key: key, Retry: wireRetry(retry)}, &start)
	switch {
	case err != nil:
		return v, err
	case start.Record != nil && start.Record.Error != nil:
		return v, start.Record.Error.Effect()
	case start.Record != nil:
		if err := json.Unmarshal(start.Record.Value, &v); err != nil {
			return v, r.fail(fmt.Errorf("side effect %q: its record is not a %T: %w", key, v, err))
		}
		return v, nil
	}
	run := &credentialRun{creds: r.creds, session: r.root, fresh: map[string]credential.Credential{}}
	var zero T
	for {
		if v, err = attempt(r.ctx, run, start.Go, fn); err == nil {
			break
		}
		w := agenthost.ErrorOf(err)
		var got agenthost.Verdict
		if reqErr := r.hooks.request(r.ctx, r.job, agenthost.TypeEffectFail, agenthost.EffectFail{Key: key, Kind: w.Kind, Text: w.Text, Expired: w.Expired}, &got); reqErr != nil {
			return zero, reqErr
		}
		switch got.Verdict {
		case agenthost.VerdictRetry:
			continue
		case agenthost.VerdictStop:
			return zero, err
		}
		return zero, got.Error.Effect()
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return v, r.fail(fmt.Errorf("side effect %q: its value cannot be logged: %w", key, err))
	}
	return v, r.hooks.request(r.ctx, r.job, agenthost.TypeEffectEnd, agenthost.EffectEnd{Key: key, Value: raw}, new(struct{}))
}

// attempt is one attempt of fn under start, bounded by its timeout in
// ctx: an attempt that ran out of a deadline, its own or one of its
// requests', failed on the network. An attempt whose credentials expired
// refreshes them, when start says so, and runs fn again at once with
// them, as KindAuthExpired says.
func attempt[T any](ctx context.Context, run *credentialRun, start *agenthost.Go, fn func(ctx context.Context, at Attempt) (T, error)) (T, error) {
	attemptCtx, cancel := ctx, context.CancelFunc(func() {})
	if start.TimeoutMS > 0 {
		attemptCtx, cancel = context.WithTimeout(ctx, agenthost.Duration(start.TimeoutMS))
	}
	defer cancel()
	done := map[string]bool{}
	for {
		run.mu.Lock()
		run.read = map[string]credential.Credential{}
		run.mu.Unlock()
		v, err := fn(attemptCtx, Attempt{Key: start.StableKey, run: run})
		if err != nil && start.Refresh && KindOf(err) == KindAuthExpired {
			if err = run.refresh(attemptCtx, err, done); err == nil {
				continue
			}
		}
		if err != nil && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
			err = fault.Network(err)
		}
		return v, err
	}
}
