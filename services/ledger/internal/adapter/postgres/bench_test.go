package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/app"
	"github.com/rohmantr/saga-pattern/services/ledger/migrations"
)

func BenchmarkTopUp(b *testing.B) {
	ctx := context.Background()
	svc := app.New(postgres.New(testdb.Pool(b, migrations.Up)), time.Minute)
	acc := mustCreateAccount(b, svc)
	b.ResetTimer()
	for range b.N {
		if _, err := svc.TopUp(ctx, uuid.Must(uuid.NewV7()), acc.ID, 100); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkHoldCapture(b *testing.B) {
	ctx := context.Background()
	svc := app.New(postgres.New(testdb.Pool(b, migrations.Up)), time.Minute)
	sender := mustCreateAccount(b, svc)
	receiver := mustCreateAccount(b, svc)
	topUp(b, svc, sender.ID, 10_000_000)
	b.ResetTimer()
	for range b.N {
		id := uuid.Must(uuid.NewV7())
		if _, err := svc.Hold(ctx, app.HoldInput{
			TransferID: id,
			SenderID:   sender.ID,
			ReceiverID: receiver.ID,
			Amount:     100,
			Fee:        2,
		}); err != nil {
			b.Fatal(err)
		}
		if _, err := svc.Capture(ctx, id, receiver.ID); err != nil {
			b.Fatal(err)
		}
	}
}
