package app_test

// Consumer tests pin FR-NTF-01 and FR-NTF-02, TRD v1 §4.6.

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/notification/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/notification/internal/app"
	"github.com/rohmantr/saga-pattern/services/notification/migrations"
)

const consumerName = "notification-transfer-events"

type fixture struct {
	pool      *pgxpool.Pool
	store     *postgres.Store
	svc       *app.Service
	transfer  uuid.UUID
	sender    uuid.UUID
	receiver  uuid.UUID
	completed []byte
	failed    []byte
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	pool := testdb.Pool(t, migrations.Up)
	transferID := uuid.Must(uuid.NewV7())
	senderID := uuid.Must(uuid.NewV7())
	receiverID := uuid.Must(uuid.NewV7())

	completed, err := proto.Marshal(&pb.TransferCompleted{
		TransferId:        transferID.String(),
		SenderAccountId:   senderID.String(),
		ReceiverAccountId: receiverID.String(),
		AmountMinor:       150_000,
		Currency:          "IDR",
	})
	if err != nil {
		t.Fatalf("marshal transfer.completed: %v", err)
	}
	failed, err := proto.Marshal(&pb.TransferFailed{
		TransferId: transferID.String(),
		Reason:     "INSUFFICIENT_FUNDS",
	})
	if err != nil {
		t.Fatalf("marshal transfer.failed: %v", err)
	}
	store := postgres.New(pool)
	return fixture{
		pool:      pool,
		store:     store,
		svc:       app.New(store, time.Millisecond),
		transfer:  transferID,
		sender:    senderID,
		receiver:  receiverID,
		completed: completed,
		failed:    failed,
	}
}

func (f fixture) event(id uuid.UUID, subject, eventType string, payload []byte) idempotency.Event {
	return idempotency.Event{
		ID:            id,
		Type:          eventType,
		Producer:      "transfer-service",
		Subject:       subject,
		Payload:       payload,
		CorrelationID: f.transfer,
		TraceID:       "trace-notification",
		ReceivedAt:    time.Now(),
	}
}

func (f fixture) run(t *testing.T, ev idempotency.Event) idempotency.Result {
	t.Helper()
	return idempotency.Run(context.Background(), f.store, consumerName, ev, f.svc.HandleTransferResult())
}

// A repeated transfer.completed leaves exactly one notification row.
func TestNotificationHandlerDuplicateEvent(t *testing.T) {
	f := newFixture(t)
	ev := f.event(uuid.Must(uuid.NewV7()), eventbus.SubjectTransferCompleted, "transfer.completed", f.completed)

	for i := range 5 {
		res := f.run(t, ev)
		if res.Err != nil || res.Poison || res.Skipped != (i > 0) {
			t.Fatalf("delivery %d: %+v", i, res)
		}
	}

	assertNotificationCount(t, context.Background(), f.pool, f.transfer, 1)
}

// A completed transfer stores the payload fields and stays PENDING for delivery.
func TestNotificationHandlerCompleted(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	res := f.run(t, f.event(uuid.Must(uuid.NewV7()), eventbus.SubjectTransferCompleted, "transfer.completed", f.completed))
	if res.Err != nil || res.Poison || res.Skipped {
		t.Fatalf("run: %+v", res)
	}

	var got struct {
		status, eventType, currency string
		amount                      int64
		sender, receiver            uuid.UUID
		attempts                    int32
	}
	if err := f.pool.QueryRow(ctx, `
		SELECT status, event_type, currency, amount_minor, sender_account_id, receiver_account_id, attempts
		FROM notifications WHERE transfer_id = $1`, f.transfer).
		Scan(&got.status, &got.eventType, &got.currency, &got.amount, &got.sender, &got.receiver, &got.attempts); err != nil {
		t.Fatalf("notification row: %v", err)
	}
	if got.status != "PENDING" {
		t.Errorf("status = %q, want PENDING", got.status)
	}
	if got.eventType != "transfer.completed" {
		t.Errorf("event_type = %q, want transfer.completed", got.eventType)
	}
	if got.currency != "IDR" || got.amount != 150_000 || got.sender != f.sender || got.receiver != f.receiver {
		t.Errorf("payload = %s/%d/%s/%s, want IDR/150000/%s/%s", got.currency, got.amount, got.sender, got.receiver, f.sender, f.receiver)
	}
	if got.attempts != 0 {
		t.Errorf("attempts = %d, want 0 before delivery", got.attempts)
	}
}

// A failed transfer stores the reason and stays PENDING for delivery.
func TestNotificationHandlerFailed(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	res := f.run(t, f.event(uuid.Must(uuid.NewV7()), eventbus.SubjectTransferFailed, "transfer.failed", f.failed))
	if res.Err != nil || res.Poison || res.Skipped {
		t.Fatalf("run: %+v", res)
	}

	var status, reason string
	if err := f.pool.QueryRow(ctx, `
		SELECT status, reason FROM notifications WHERE transfer_id = $1`, f.transfer).
		Scan(&status, &reason); err != nil {
		t.Fatalf("notification row: %v", err)
	}
	if status != "PENDING" {
		t.Errorf("status = %q, want PENDING", status)
	}
	if reason != "INSUFFICIENT_FUNDS" {
		t.Errorf("reason = %q, want INSUFFICIENT_FUNDS", reason)
	}
}

// An unknown event type is poison: it is never recorded as a notification.
func TestNotificationHandlerUnknownEventPoison(t *testing.T) {
	f := newFixture(t)
	res := f.run(t, f.event(uuid.Must(uuid.NewV7()), "payflow.transfer.nope.v1", "transfer.nope", f.completed))
	if !res.Poison {
		t.Fatalf("result = %+v, want poison", res)
	}
	assertNotificationCount(t, context.Background(), f.pool, f.transfer, 0)
}

func assertNotificationCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, transferID uuid.UUID, want int) {
	t.Helper()
	var got int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM notifications WHERE transfer_id = $1", transferID).Scan(&got); err != nil {
		t.Fatalf("count notifications: %v", err)
	}
	if got != want {
		t.Errorf("notifications = %d, want %d", got, want)
	}
}
