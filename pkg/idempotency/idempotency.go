package idempotency

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/metrics"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
)

// Event is one decoded envelope delivered to a consumer handler.
type Event struct {
	ID            uuid.UUID
	Type          string
	Producer      string
	AggregateID   uuid.UUID
	CorrelationID uuid.UUID
	CausationID   string
	TraceID       string
	Subject       string
	Payload       []byte
	PayloadType   string
	ReceivedAt    time.Time
}

// Tx is the database unit of work for an idempotent consumer handler.
type Tx interface {
	outbox.Tx
	InsertProcessedEvent(ctx context.Context, consumer string, eventID uuid.UUID) (bool, error)
}

// Store runs an idempotent consumer transaction.
type Store[T Tx] interface {
	RunIdempotentTx(ctx context.Context, fn func(tx T) error) error
}

// Outcome classifies how the handler finished.
type Outcome int

const (
	// OutcomeOK means the handler succeeded (or safely ignored a stale event); commit and ack.
	OutcomeOK Outcome = iota
	// OutcomeBusiness means the handler produced a business failure event; commit and ack.
	OutcomeBusiness
	// OutcomeRetryable means a transient failure occurred; rollback and nak with backoff.
	OutcomeRetryable
	// OutcomePoison means the message is malformed or violates invariants; rollback, DLQ, and term.
	OutcomePoison
)

// Handler processes one event inside an idempotent transaction.
type Handler[T Tx] func(ctx context.Context, tx T, ev Event) (out []outbox.Event, outcome Outcome, err error)

// Result reports the outcome of Run.
type Result struct {
	Skipped  bool
	Business bool
	Poison   bool
	Err      error
}

// Run executes h inside a single transaction guarded by processed_events.
// Outbox rows returned by h are written in the same transaction before commit.
func Run[T Tx](ctx context.Context, store Store[T], consumer string, ev Event, h Handler[T]) Result {
	if ev.ID == uuid.Nil {
		return Result{Poison: true, Err: errors.New("idempotency: missing event id")}
	}
	var outcome Outcome
	err := store.RunIdempotentTx(ctx, func(tx T) error {
		inserted, err := tx.InsertProcessedEvent(ctx, consumer, ev.ID)
		if err != nil {
			return err
		}
		if !inserted {
			return errAlreadyDone{}
		}
		rows, out, err := h(ctx, tx, ev)
		outcome = out
		switch out {
		case OutcomeOK, OutcomeBusiness:
			if err != nil {
				return err
			}
			w := outbox.Writer{}
			for _, row := range rows {
				if err := w.Write(ctx, tx, row); err != nil {
					return err
				}
			}
			return nil
		case OutcomePoison:
			if err == nil {
				err = errors.New("idempotency: poison message")
			}
			return errPoison{err: err}
		case OutcomeRetryable:
			if err == nil {
				err = errors.New("idempotency: retryable error")
			}
			return err
		default:
			return fmt.Errorf("idempotency: unknown outcome %d", out)
		}
	})
	if err != nil {
		if errors.As(err, &errAlreadyDone{}) {
			return Result{Skipped: true}
		}
		var pz errPoison
		if errors.As(err, &pz) {
			return Result{Poison: true, Err: pz.err}
		}
		return Result{Err: err}
	}
	return Result{Business: outcome == OutcomeBusiness}
}

// Consume runs the consumer wrapper for each message, counting processed and
// redelivered messages per consumer. It is the one emission point shared by
// every service's consume goroutine.
func Consume[T Tx](ctx context.Context, js jetstream.JetStream, store Store[T], consumer string, cfg eventbus.Config, msg jetstream.Msg, h Handler[T]) Result {
	if meta, err := msg.Metadata(); err == nil && meta.NumDelivered > 1 {
		metrics.IncConsumerRedelivery(consumer)
	}
	res := HandleMsg(ctx, js, store, consumer, cfg, msg, h)
	metrics.IncConsumerProcessed(consumer, consumedResult(res))
	return res
}

func consumedResult(res Result) string {
	switch {
	case res.Poison:
		return "poison"
	case res.Err != nil:
		return "error"
	case res.Skipped:
		return "duplicate"
	case res.Business:
		return "business"
	default:
		return "ok"
	}
}

// HandleMsg decodes a JetStream message envelope, runs h idempotently, and
// applies Ack / NakWithDelay / DLQ+Term according to the outcome.
func HandleMsg[T Tx](ctx context.Context, js jetstream.JetStream, store Store[T], consumer string, cfg eventbus.Config, msg jetstream.Msg, h Handler[T]) Result {
	var attempt uint64 = 1
	if meta, metaErr := msg.Metadata(); metaErr == nil && meta.NumDelivered > 0 {
		attempt = meta.NumDelivered
	}
	ev, err := EventFromMsg(msg)
	if err != nil {
		if !routeToDLQ(ctx, js, consumer, msg, err.Error()) {
			_ = msg.NakWithDelay(eventbus.BackoffDelay(attempt, cfg.BackOff))
			return Result{Poison: true, Err: err}
		}
		_ = msg.TermWithReason(err.Error())
		return Result{Poison: true, Err: err}
	}
	res := Run(ctx, store, consumer, ev, h)
	switch {
	case res.Poison:
		reason := "poison"
		if res.Err != nil {
			reason = res.Err.Error()
		}
		if !routeToDLQ(ctx, js, consumer, msg, reason) {
			_ = msg.NakWithDelay(eventbus.BackoffDelay(attempt, cfg.BackOff))
			return res
		}
		_ = msg.TermWithReason(reason)
	case res.Err != nil:
		if cfg.MaxDeliver > 0 && attempt >= uint64(cfg.MaxDeliver) {
			if !routeToDLQ(ctx, js, consumer, msg, res.Err.Error()) {
				_ = msg.NakWithDelay(eventbus.BackoffDelay(attempt, cfg.BackOff))
				return res
			}
			_ = msg.TermWithReason(res.Err.Error())
			return res
		}
		_ = msg.NakWithDelay(eventbus.BackoffDelay(attempt, cfg.BackOff))
	default:
		_ = msg.Ack()
	}
	return res
}

// routeToDLQ moves msg to the DLQ stream and counts it; false means the caller
// should nak instead.
func routeToDLQ(ctx context.Context, js jetstream.JetStream, consumer string, msg jetstream.Msg, reason string) bool {
	if err := eventbus.RouteToDLQ(ctx, js, consumer, msg, reason); err != nil {
		return false
	}
	if js != nil {
		metrics.IncDLQ(consumer)
	}
	return true
}

// EventFromMsg decodes a JetStream message carrying a serialized EventEnvelope.
func EventFromMsg(msg jetstream.Msg) (Event, error) {
	env, err := eventbus.UnmarshalEnvelope(msg.Data())
	if err != nil {
		return Event{}, err
	}
	return EventFromEnvelope(msg.Subject(), env, eventbus.HeaderValue(msg, eventbus.HeaderTraceparent), eventbus.HeaderValue(msg, eventbus.HeaderCorrelationID))
}

// EventFromEnvelope converts a protobuf EventEnvelope into Event.
func EventFromEnvelope(subject string, env *pb.EventEnvelope, headerTrace, headerCorr string) (Event, error) {
	id, err := uuid.Parse(env.GetEventId())
	if err != nil {
		return Event{}, fmt.Errorf("idempotency: invalid event_id %q: %w", env.GetEventId(), err)
	}
	var aggID uuid.UUID
	if raw := env.GetAggregateId(); raw != "" {
		aggID, err = uuid.Parse(raw)
		if err != nil {
			return Event{}, fmt.Errorf("idempotency: invalid aggregate_id %q: %w", raw, err)
		}
	}
	var corrID uuid.UUID
	corrRaw := env.GetCorrelationId()
	if corrRaw == "" {
		corrRaw = headerCorr
	}
	if corrRaw != "" {
		corrID, err = uuid.Parse(corrRaw)
		if err != nil {
			return Event{}, fmt.Errorf("idempotency: invalid correlation_id %q: %w", corrRaw, err)
		}
	}
	traceID := env.GetTraceId()
	if traceID == "" {
		traceID = headerTrace
	}
	return Event{
		ID:            id,
		Type:          env.GetEventType(),
		Producer:      env.GetProducer(),
		AggregateID:   aggID,
		CorrelationID: corrID,
		CausationID:   env.GetCausationId(),
		TraceID:       traceID,
		Subject:       subject,
		Payload:       env.GetPayload(),
		PayloadType:   env.GetPayloadType(),
		ReceivedAt:    time.Now().UTC(),
	}, nil
}

type errAlreadyDone struct{}

func (errAlreadyDone) Error() string { return "idempotency: event already processed" }

type errPoison struct{ err error }

func (e errPoison) Error() string { return e.err.Error() }
func (e errPoison) Unwrap() error { return e.err }
