package app_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/app"
	"github.com/rohmantr/saga-pattern/services/ledger/migrations"
)

// T-06: the same hold.requested event delivered five times creates exactly one hold.
func TestLedgerHandlerDuplicateEvent(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	store := postgres.New(pool)
	svc := app.New(store, time.Minute)

	sender, err := svc.CreateAccount(ctx, uuid.Must(uuid.NewV7()))
	if err != nil {
		t.Fatalf("create sender: %v", err)
	}
	receiver, err := svc.CreateAccount(ctx, uuid.Must(uuid.NewV7()))
	if err != nil {
		t.Fatalf("create receiver: %v", err)
	}
	if _, err := svc.TopUp(ctx, uuid.Must(uuid.NewV7()), sender.ID, 100_000); err != nil {
		t.Fatalf("top-up: %v", err)
	}

	transferID := uuid.Must(uuid.NewV7())
	payload, err := proto.Marshal(&pb.LedgerHoldRequested{
		TransferId:        transferID.String(),
		SenderAccountId:   sender.ID.String(),
		ReceiverAccountId: receiver.ID.String(),
		AmountMinor:       10_000,
		OwnerId:           sender.OwnerID.String(),
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	ev := idempotency.Event{
		ID:         uuid.Must(uuid.NewV7()),
		Type:       "ledger.hold.requested",
		Producer:   "transfer-service",
		Subject:    eventbus.SubjectLedgerHoldRequested,
		Payload:    payload,
		ReceivedAt: time.Now(),
	}
	handler := svc.EventHandler()
	for i := range 5 {
		res := idempotency.Run(ctx, store, "ledger-saga", ev, handler)
		if res.Err != nil || res.Poison {
			t.Fatalf("delivery %d: %+v", i, res)
		}
	}

	var holds int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM holds WHERE transfer_id = $1", transferID).Scan(&holds); err != nil {
		t.Fatalf("count holds: %v", err)
	}
	if holds != 1 {
		t.Errorf("holds = %d, want 1 (T-06)", holds)
	}
	var held int64
	if err := pool.QueryRow(ctx, "SELECT held_amount FROM accounts WHERE id = $1", sender.ID).Scan(&held); err != nil {
		t.Fatalf("held: %v", err)
	}
	if held != 10_000 {
		t.Errorf("held_amount = %d, want 10000", held)
	}
	var heldEvents int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE subject = $1", eventbus.SubjectLedgerFundsHeld).Scan(&heldEvents); err != nil {
		t.Fatalf("count funds.held: %v", err)
	}
	if heldEvents != 1 {
		t.Errorf("funds.held outbox rows = %d, want 1", heldEvents)
	}
}
