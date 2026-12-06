package engine

import (
	"cmp"
	"context"
	"fmt"
	"maps"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/ryanaldo34/tacklr"
	"github.com/ryanaldo34/tacklr/ledger"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// Attributes of a job's span.
const (
	operationRunJob = "run_job"
	attrJobKey      = "tacklr.job.key"
)

// effects are the records of the side effects of sc, and their Record,
// which logs one through add and keeps it once it is logged. Call it with
// s.mu held.
func (s *sess) effects(sc effectScope, add func(ctx context.Context, entries []ledger.Entry, renewed []mount.Binding, appended func()) error) tacklr.Effects {
	return tacklr.Effects{Recorded: maps.Clone(s.records[sc]), Record: func(ctx context.Context, rec tacklr.Effect, renewed []mount.Binding) error {
		return add(ctx, []ledger.Entry{effectEntry(sc, rec)}, renewed, func() { keepEffect(s.records, sc, rec) })
	}}
}

// appendSealed appends entries, with the tokens renewed renewed sealed
// with the session's credentials in the last, and keeps the credentials.
// It fails with the Sealer's error and the ledger's. Call it with s.mu
// held.
func (s *sess) appendSealed(ctx context.Context, entries []ledger.Entry, renewed []mount.Binding) error {
	secrets := s.secrets
	var err error
	if len(renewed) > 0 {
		secrets.Auth = secrets.Auth.Renew(renewed)
		entries[len(entries)-1].Secrets, err = secrets.Seal(ctx, s.e.cfg.Sealer, s.id)
	}
	if err == nil {
		_, err = s.append(ctx, entries)
	}
	if err != nil {
		return err
	}
	s.secrets = secrets
	return nil
}

// lost are the session's jobs that run in no goroutine of this process
// and have not ended: a restart stopped them. Call it with s.mu held.
func (s *sess) lost() []jobRef {
	var out []jobRef
	for _, j := range s.state.Jobs {
		if j.Call == nil || s.jobs[j.ID] != nil {
			continue
		}
		if end := s.records[effectScope{Call: j.Call.ID}][j.Name]; end.Value == nil && end.Err == nil {
			out = append(out, j)
		}
	}
	return out
}

// resume runs again the jobs a restart stopped (lost): the tool of each
// one's call runs again (tacklr.Harness.Replay) and gives back the job's
// run, which starts. A job the tool did not queue again, and each one
// when the session's harness cannot be built, runs to fail with why.
func (r *run) resume() {
	s := r.s
	s.mu.Lock()
	lost, st := s.lost(), s.st
	s.mu.Unlock()
	if len(lost) == 0 {
		return
	}
	calls := map[string]message.ToolCall{}
	for _, j := range lost {
		calls[j.Call.ID] = *j.Call
	}
	ctx := r.stepContext()
	h, bindings, err := r.harness(ctx)
	runs := map[string]tacklr.JobRun{}
	for id, call := range calls {
		if err == nil {
			s.mu.Lock()
			effects := tacklr.Effects{Recorded: maps.Clone(s.records[effectScope{Call: id}])}
			s.mu.Unlock()
			maps.Copy(runs, h.Replay(ctx, st, bindings, call, effects))
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range lost {
		run := runs[string(j.ID)]
		if run == nil {
			why := cmp.Or(err, fmt.Errorf("job %s did not run again after a restart: the tool of call %s did not queue %q when it ran again. A tool must queue each of its jobs, with the same key, on every run", j.ID, j.Call.ID, j.Name))
			run = func(context.Context, tacklr.Effects, func(session.Event)) (string, []mount.Binding, error) {
				return "", nil, why
			}
		}
		s.startJob(j, run)
	}
}

// startJob runs job ref with run in the background, in the span of the
// session's turn, until it ends (runJob), a cancel stops it (stopJob), or
// the engine shuts down. An append that fails runs it again from its log
// (Engine.reload). Call it with s.mu held.
func (s *sess) startJob(ref jobRef, run tacklr.JobRun) {
	ctx, cancel := context.WithCancel(s.state.Span.Context(s.e.ctx))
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
		if err := s.e.reload.Run(ctx, func(ctx context.Context) error { return s.runJob(ctx, ref, run) }); err != nil {
			span.SetAttributes(attribute.String(telemetry.AttrOutcome, telemetry.OutcomeCancelled))
		}
	})
}

// runJob is one run of job ref: run, on the job's side effects as the
// session's log holds them, then its end (endJob). A cancel ends it with
// nothing logged. It fails with the ledger's error.
func (s *sess) runJob(ctx context.Context, ref jobRef, run tacklr.JobRun) error {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	var failed error
	s.mu.Lock()
	effects := s.effects(effectScope{Call: ref.Call.ID, Job: ref.Name}, func(ctx context.Context, entries []ledger.Entry, renewed []mount.Binding, appended func()) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if err := s.appendSealed(ctx, entries, renewed); err != nil {
			failed = cmp.Or(failed, err)
			stop()
			return err
		}
		appended()
		return nil
	})
	s.mu.Unlock()
	out, renewed, err := run(ctx, effects, s.publish)
	s.mu.Lock()
	defer s.mu.Unlock()
	if stopped := cmp.Or(failed, ctx.Err()); stopped != nil {
		return stopped
	}
	outcome := telemetry.OutcomeOK
	if err != nil {
		outcome = telemetry.OutcomeError
		trace.SpanFromContext(ctx).SetStatus(codes.Error, err.Error())
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.String(telemetry.AttrOutcome, outcome))
	return s.endJob(ctx, ref, out, renewed, err)
}

// endJob logs the end of job ref, its output or err, as the record of its
// call's side effect by its key, with its wake to the session and the
// tokens it renewed, in one append; the session then takes the wake. It
// fails with the ledger's error. Call it with s.mu held.
func (s *sess) endJob(ctx context.Context, ref jobRef, out string, renewed []mount.Binding, err error) error {
	rec, end := tacklr.Effect{Key: ref.Name, Value: encode(out)}, tacklr.JobEnd{Job: tacklr.Job{ID: string(ref.ID), Name: ref.Name}, Output: out}
	if err != nil {
		rec.Value, rec.Err = nil, &tacklr.EffectError{Text: err.Error(), Kind: tacklr.KindOf(err)}
		end.Output, end.Failed = err.Error(), true
	}
	sc, w := effectScope{Call: ref.Call.ID}, Wake{Kind: WakeJob, Job: end, Trace: telemetry.Inject(ctx)}
	if err := s.appendSealed(ctx, []ledger.Entry{effectEntry(sc, rec), wakeEntry(w)}, renewed); err != nil {
		return err
	}
	keepEffect(s.records, sc, rec)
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
