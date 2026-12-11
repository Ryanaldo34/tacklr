package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/harness"
	"github.com/ryanaldo34/tacklr/internal/ledger"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// Attributes of a job's span.
const (
	operationRunJob = "run_job"
	attrJobKey      = "tacklr.job.key"
)

// sideEffects are the records of the side effects of sc, and their
// Record, which logs one through add and keeps it once it is logged. Call
// it with s.mu held.
func (s *sess) sideEffects(sc effectScope, add func(ctx context.Context, entries []ledger.Entry, appended func()) error) harness.Effects {
	return harness.Effects{Recorded: maps.Clone(s.records[sc]), Record: func(ctx context.Context, rec harness.Effect) error {
		return add(ctx, []ledger.Entry{effectEntry(sc, rec)}, func() { s.records[sc] = harness.KeepEffect(s.records[sc], rec) })
	}}
}

// lost are the session's jobs that run in no goroutine of this process,
// have not ended and wait for no credentials: a restart stopped them, or
// the credentials they waited for were renewed. Call it with s.mu held.
func (s *sess) lost() []jobRef {
	var out []jobRef
	for _, j := range s.state.Jobs {
		lapsed := slices.ContainsFunc(s.state.Mail, func(q queued) bool { return q.Wake.Kind == wakeLapsed && q.Wake.Job.ID == string(j.ID) })
		if j.Kind != jobQueued || j.Expired != nil || lapsed || s.jobs[j.ID] != nil {
			continue
		}
		if end := s.records[effectScope{Call: j.Call.ID}][j.Name]; end.Value == nil && end.Err == nil {
			out = append(out, j)
		}
	}
	return out
}

// resume runs again the jobs a restart or a lost agent host stream stopped
// (lost): the tool of each one's call runs again (harness.Harness.Replay)
// and gives back the job's run, which starts. A job the tool did not queue
// again, and each one when the session's harness cannot be built, runs to
// fail with why. It fails with registry.ErrLost when a replay's agent host was
// lost, and with why the harness's registration could not be had, which
// stops the run: the next one resumes them.
func (r *run) resume() error {
	s := r.s
	s.mu.Lock()
	lost := s.lost()
	s.mu.Unlock()
	if len(lost) == 0 {
		return nil
	}
	calls := map[string]message.ToolCall{}
	for _, j := range lost {
		calls[j.Call.ID] = *j.Call
	}
	ctx := r.stepContext()
	h, bindings, err, stop := r.harness(ctx)
	if stop != nil {
		return stop
	}
	runs := map[string]harness.JobRun{}
	for id, call := range calls {
		if err == nil {
			s.mu.Lock()
			recorded := maps.Clone(s.records[effectScope{Call: id}])
			s.mu.Unlock()
			replayed, err := h.Replay(ctx, r.st, bindings, call, recorded)
			if err != nil {
				failed(ctx, s.id, "lost", err)
				return err
			}
			maps.Copy(runs, replayed)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range lost {
		run := runs[string(j.ID)]
		if run == nil {
			why := cmp.Or(err, fmt.Errorf("job %s did not run again after a restart: the tool of call %s did not queue %q when it ran again. A tool must queue each of its jobs, with the same key, on every run", j.ID, j.Call.ID, j.Name))
			run = func(_ context.Context, _ harness.Effects, _ func(session.Event), end func(string, error) error) error {
				return end("", why)
			}
		}
		s.startJob(j, run)
	}
	return nil
}

// startJob runs job ref with run in the background, in the span of the
// session's turn, until it ends (runJob), a cancel stops it (stopJob), or
// the engine shuts down. An append that fails runs it again from its log
// after a backoff (retry). Call it with s.mu held.
func (s *sess) startJob(ref jobRef, run harness.JobRun) {
	ctx, cancel := context.WithCancel(s.span.Context(s.e.ctx))
	if s.jobs == nil {
		s.jobs = map[session.ID]context.CancelFunc{}
	}
	s.jobs[ref.ID] = cancel
	s.e.wg.Go(func() {
		defer cancel()
		ctx, span := telemetry.Tracer().Start(ctx, telemetry.SpanName(operationRunJob, ref.Call.Name), trace.WithAttributes(
			attribute.String(telemetry.AttrGenAIConversationID, string(s.id)),
			attribute.String(telemetry.AttrGenAIToolName, ref.Call.Name),
			attribute.String(telemetry.AttrGenAIToolCallID, ref.Call.ID),
			attribute.String(attrJobKey, ref.Name),
		))
		defer span.End()
		if err := retry(ctx, s.e.cfg.Backoff, func() error { return s.runJob(ctx, ref, run) }); err != nil {
			span.SetAttributes(attribute.String(telemetry.AttrOutcome, telemetry.OutcomeCancelled))
		}
	})
}

// runJob is one run of job ref: run, on the job's side effects as the
// session's log holds them, which ends the job: its end (endJob). A cancel
// ends it with nothing logged. A job whose credentials lapsed (a
// *credential.Expired naming them) logs its lapse to the session, and
// waits for them: the session runs it again once they are renewed. A job
// whose agent host stream was lost runs in no goroutine: the session runs it
// again (resume). It fails with the ledger's error.
func (s *sess) runJob(ctx context.Context, ref jobRef, run harness.JobRun) error {
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	s.mu.Lock()
	effects := s.sideEffects(effectScope{Call: ref.Call.ID, Job: ref.Name}, func(ctx context.Context, entries []ledger.Entry, appended func()) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if _, err := s.append(ctx, ledger.Write{Entries: entries}); err != nil {
			stop(err)
			return err
		}
		appended()
		return nil
	})
	s.mu.Unlock()
	err := run(ctx, effects, s.publish, func(out string, err error) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		outcome := telemetry.OutcomeOK
		exp, lapsed := errors.AsType[*credential.Expired](err)
		switch {
		case lapsed:
			trace.SpanFromContext(ctx).SetAttributes(attribute.String(telemetry.AttrOutcome, telemetry.OutcomeExpired))
			return s.wakeFromJob(ctx, ref, wake{Kind: wakeLapsed, Job: harness.JobEnd{Job: harness.Job{ID: string(ref.ID), Name: ref.Name}}, Expired: exp, Trace: telemetry.Inject(ctx)})
		case err != nil:
			outcome = telemetry.OutcomeError
			trace.SpanFromContext(ctx).SetStatus(codes.Error, err.Error())
		}
		trace.SpanFromContext(ctx).SetAttributes(attribute.String(telemetry.AttrOutcome, outcome))
		return s.endJob(ctx, ref, out, err)
	})
	if errors.Is(err, registry.ErrLost) {
		slog.Warn("the agent host's job stream was lost; the job runs again", "area", telemetry.AreaRuntime, "session", s.id, "call", ref.Call.ID, "job", ref.ID, "error", err)
		trace.SpanFromContext(ctx).SetAttributes(attribute.String(telemetry.AttrOutcome, telemetry.OutcomeLost))
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.jobs, ref.ID)
		s.startLocked()
		return nil
	}
	return err
}

// endJob logs the end of job ref, its output or err, as the record of its
// call's side effect by its key, with its wake to the session, in one
// append; the session then takes the wake. It fails with the ledger's
// error. Call it with s.mu held.
func (s *sess) endJob(ctx context.Context, ref jobRef, out string, err error) error {
	rec, end := harness.Effect{Key: ref.Name, Value: encode(out)}, harness.JobEnd{Job: harness.Job{ID: string(ref.ID), Name: ref.Name}, Output: out}
	if err != nil {
		rec.Value, rec.Err = nil, &fault.EffectError{Text: err.Error(), Kind: fault.KindOf(err)}
		end.Output, end.Failed = err.Error(), true
	}
	sc := effectScope{Call: ref.Call.ID}
	if err := s.wakeFromJob(ctx, ref, wake{Kind: wakeJob, Job: end, Trace: telemetry.Inject(ctx)}, effectEntry(sc, rec)); err != nil {
		return err
	}
	s.records[sc] = harness.KeepEffect(s.records[sc], rec)
	return nil
}

// wakeFromJob logs entries and w, job ref's wake to the session, in one
// append, and ends the job here; the session then takes the wake. It
// fails with the ledger's error. Call it with s.mu held.
func (s *sess) wakeFromJob(ctx context.Context, ref jobRef, w wake, entries ...ledger.Entry) error {
	if _, err := s.append(ctx, ledger.Write{Entries: append(entries, wakeEntry(w))}); err != nil {
		return err
	}
	delete(s.jobs, ref.ID)
	s.queue(s.tail, w)
	return nil
}

// stopJob stops job id when it runs in this process. Call it with s.mu
// held.
func (s *sess) stopJob(id session.ID) {
	if cancel := s.jobs[id]; cancel != nil {
		cancel()
		delete(s.jobs, id)
	}
}

// stopJobs stops every job of the session that runs in this process. Call
// it with s.mu held.
func (s *sess) stopJobs() {
	for id := range s.jobs {
		s.stopJob(id)
	}
}
