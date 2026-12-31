package hostapi

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus"
	"github.com/ryanaldo34/tacklr/internal/telemetry"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/fault"
	wire "github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/session"
)

// queueActions are the commands a queue takes: a backend's, which change
// sessions. Reads, subscriptions and ingests go over HTTP.
var queueActions = []string{wire.ActionCreate, wire.ActionPrompt, wire.ActionResume, wire.ActionInterrupt, wire.ActionClose, wire.ActionDelete, wire.ActionRenewed}

// Consume takes the commands of the configured queue until ctx ends, and
// returns ctx's error then. Each message is a Command, which do runs for
// the caller its attributes name, in the queue's order: a message is
// acked once its command is done or its rejection is on the engine's bus
// (Engine.Reject), so a message whose outcome is lost, as ctx ends, is
// delivered again.
// The Command's ID names its prompt, resume or interrupt for good: the
// session takes a redelivery of it once (Engine.Prompt). A queue that fails
// is received from again after a backoff; a failed ack is logged, and its
// messages are delivered again.
func (s *Server) Consume(ctx context.Context) error {
	for failed := 0; ; {
		ds, err := s.cfg.Queue.Receive(ctx)
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case err != nil:
			failed++
			queueFailed(ctx, "receive", err)
			_ = fault.Sleep(ctx, fault.Backoff(s.cfg.Backoff, 0, failed))
			continue
		}
		failed = 0
		done := make([]bus.Delivery, 0, len(ds))
		for _, d := range ds {
			if s.consume(ctx, d) == nil {
				done = append(done, d)
			}
		}
		if len(done) > 0 {
			queueFailed(ctx, "ack", s.cfg.Queue.Ack(ctx, done))
		}
	}
}

// consume runs the command of d and, when it is rejected, logs and
// publishes its rejection. It fails with ctx's error when ctx ends before
// the bus has the rejection.
func (s *Server) consume(ctx context.Context, d bus.Delivery) error {
	var c wire.Command
	err := json.Unmarshal(d.Body, &c)
	switch {
	case err != nil:
		err = &session.Rejection{Kind: session.RejectInvalid, Text: "a queue message is a command: " + err.Error()}
	case !slices.Contains(queueActions, c.Action):
		err = &session.Rejection{Kind: session.RejectInvalid, Text: fmt.Sprintf("a queue takes no %s; it takes %v", c.Action, queueActions)}
	default:
		caller := agenthost.Caller{Subject: d.Attributes[s.cfg.SubjectAttribute]}
		_ = json.Unmarshal([]byte(d.Attributes[s.cfg.ClaimsAttribute]), &caller.Claims)
		_, err = s.do(ctx, caller, c)
	}
	if err == nil {
		return nil
	}
	r := rejection(err)
	slog.WarnContext(ctx, "the engine rejected a queued command", "area", telemetry.AreaRuntime, "action", c.Action, "session", c.Session, "command", c.ID, "kind", r.Kind, "error", r.Text)
	return s.cfg.Engine.Reject(ctx, d.Receipt, c.ID, c.Session, r)
}

// queueFailed logs and counts err, a failure of the queue at op, unless
// it is nil or ctx ended.
func queueFailed(ctx context.Context, op string, err error) {
	if err == nil || ctx.Err() != nil {
		return
	}
	slog.Warn("the command queue failed", "area", telemetry.AreaRuntime, "op", op, "error", err)
	failures, _ := telemetry.Meter().Int64Counter(telemetry.MetricQueueFailures, metric.WithDescription("Receives and acks of the command queue that failed, by op"))
	failures.Add(ctx, 1, metric.WithAttributes(attribute.String(telemetry.LabelReason, op)))
}
