package outbox_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
)

type pgRelayStore struct{ pool *pgxpool.Pool }

func (s *pgRelayStore) RunRelayTx(ctx context.Context, fn func(outbox.RelayTx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := fn(&pgRelayTx{tx: tx}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type pgRelayTx struct{ tx pgx.Tx }

func (t *pgRelayTx) ClaimUnpublished(ctx context.Context, limit int) ([]outbox.Event, error) {
	rows, err := t.tx.Query(ctx, `
		SELECT id, aggregate_type, aggregate_id, subject, payload, headers, created_at
		FROM outbox
		WHERE published_at IS NULL
		ORDER BY created_at, id
		FOR UPDATE SKIP LOCKED
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []outbox.Event
	for rows.Next() {
		var e outbox.Event
		var headers []byte
		if err := rows.Scan(&e.ID, &e.AggregateType, &e.AggregateID, &e.Subject, &e.Payload, &headers, &e.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (t *pgRelayTx) MarkPublished(ctx context.Context, id uuid.UUID) error {
	_, err := t.tx.Exec(ctx, "UPDATE outbox SET published_at = now() WHERE id = $1", id)
	return err
}

// T-07: a row committed before the relay started (simulating a crash between
// commit and publish) is published on the next relay run.
func TestRelayRecoversCommittedUnpublishedRow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, _ := testdb.Schema(t)
	if _, err := pool.Exec(ctx, `
		CREATE TABLE outbox (
			id UUID PRIMARY KEY,
			aggregate_type TEXT NOT NULL,
			aggregate_id UUID NOT NULL,
			subject TEXT NOT NULL,
			payload BYTEA NOT NULL,
			headers JSONB NOT NULL DEFAULT '{}',
			created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
			published_at TIMESTAMPTZ
		)`); err != nil {
		t.Fatalf("create outbox: %v", err)
	}

	transferID := uuid.Must(uuid.NewV7())
	eventID := uuid.Must(uuid.NewV7())
	_, raw, err := eventbus.NewEnvelope(eventID, "transfer.initiated", 1, "transfer-service",
		transferID, transferID, "", "trace-t07", &pb.TransferInitiated{TransferId: transferID.String(), AmountMinor: 1000})
	if err != nil {
		t.Fatalf("envelope: %v", err)
	}
	// Committed before the relay ever runs: the crash window.
	if _, err := pool.Exec(ctx, `
		INSERT INTO outbox (id, aggregate_type, aggregate_id, subject, payload, headers, created_at)
		VALUES ($1, 'transfer', $2, $3, $4, '{}', now())`,
		eventID, transferID, eventbus.SubjectTransferInitiated, raw); err != nil {
		t.Fatalf("insert outbox: %v", err)
	}

	url := testdb.NATS(t)
	nc, err := eventbus.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer nc.Close()
	js, err := eventbus.JetStream(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	cfg := eventbus.DefaultConfig()
	if err := eventbus.EnsureStreams(ctx, js, cfg); err != nil {
		t.Fatalf("ensure streams: %v", err)
	}
	cons, err := eventbus.EnsureConsumer(ctx, js, eventbus.ConsumerConfig{
		Stream:        eventbus.StreamTransfer,
		Durable:       "t07-consumer",
		FilterSubject: eventbus.SubjectTransferInitiated,
		MaxDeliver:    cfg.MaxDeliver,
		AckWait:       cfg.AckWait,
		MaxAckPending: cfg.MaxAckPending,
	})
	if err != nil {
		t.Fatalf("ensure consumer: %v", err)
	}

	relay := outbox.NewRelay(&pgRelayStore{pool: pool}, outbox.Config{PollInterval: 20 * time.Millisecond, BatchSize: 10},
		func(cctx context.Context, e outbox.Event) error {
			return eventbus.PublishRaw(cctx, js, e.Subject, e.ID.String(), e.Payload, e.Headers)
		})
	if n, err := relay.Drain(ctx); err != nil || n != 1 {
		t.Fatalf("drain = %d, %v; want 1", n, err)
	}

	batch, err := cons.Fetch(1, jetstream.FetchMaxWait(2*time.Second))
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	received := 0
	for msg := range batch.Messages() {
		received++
		_ = msg.Ack()
	}
	if received != 1 {
		t.Fatalf("received %d messages, want 1 (T-07)", received)
	}
	var published bool
	if err := pool.QueryRow(ctx, "SELECT published_at IS NOT NULL FROM outbox WHERE id = $1", eventID).Scan(&published); err != nil {
		t.Fatalf("published: %v", err)
	}
	if !published {
		t.Error("outbox row not marked published")
	}
}
