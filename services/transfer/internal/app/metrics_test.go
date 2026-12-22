package app_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/app"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/domain"
)

type metricTx struct {
	tr   domain.Transfer
	next domain.Status
}

func (t *metricTx) InsertProcessedEvent(context.Context, string, uuid.UUID) (bool, error) {
	return true, nil
}
func (t *metricTx) InsertOutbox(context.Context, outbox.Event) error { return nil }
func (t *metricTx) InsertTransfer(context.Context, domain.Transfer) (domain.Transfer, error) {
	return domain.Transfer{}, nil
}
func (t *metricTx) InsertStatusChange(context.Context, domain.StatusChange) error { return nil }
func (t *metricTx) InsertIdempotencyKey(context.Context, domain.IdempotencyRecord) (bool, error) {
	return true, nil
}
func (t *metricTx) IdempotencyRecord(context.Context, uuid.UUID, string) (domain.IdempotencyRecord, error) {
	return domain.IdempotencyRecord{}, nil
}
func (t *metricTx) CompleteIdempotencyKey(context.Context, domain.IdempotencyRecord) error {
	return nil
}
func (t *metricTx) LockTransfer(context.Context, uuid.UUID) (domain.Transfer, error) {
	return t.tr, nil
}
func (t *metricTx) LockDueTransfers(context.Context, int) ([]domain.Transfer, error) { return nil, nil }
func (t *metricTx) UpdateTransferStatus(_ context.Context, _ uuid.UUID, _ int64, _, next domain.Status, _ *string) (bool, error) {
	t.next = next
	return true, nil
}

type metricStore struct{ tx *metricTx }

func (s *metricStore) RunIdempotentTx(_ context.Context, fn func(app.Tx) error) error {
	return fn(s.tx)
}
func (s *metricStore) RunTx(_ context.Context, fn func(app.Tx) error) error         { return fn(s.tx) }
func (s *metricStore) RunRelayTx(context.Context, func(outbox.RelayTx) error) error { return nil }
func (s *metricStore) Transfer(context.Context, uuid.UUID) (domain.Transfer, error) {
	return s.tx.tr, nil
}
func (s *metricStore) History(context.Context, uuid.UUID) ([]domain.StatusChange, error) {
	return nil, nil
}
func (s *metricStore) List(context.Context, uuid.UUID, app.ListQuery) ([]domain.Transfer, error) {
	return nil, nil
}

// A COMPLETED transition records the saga step, the terminal transfer count and
// the end-to-end duration from the transfer's creation time.
func TestSagaHandlerRecordsStepAndTerminalMetrics(t *testing.T) {
	tr := domain.Transfer{
		ID:         uuid.Must(uuid.NewV7()),
		UserID:     uuid.Must(uuid.NewV7()),
		Currency:   domain.CurrencyIDR,
		Status:     domain.StatusFundsHeld,
		Version:    1,
		CreatedAt:  time.Now().Add(-2 * time.Second),
		DeadlineAt: time.Now().Add(time.Minute),
	}
	raw, err := proto.Marshal(&pb.LedgerTransferCaptured{TransferId: tr.ID.String()})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	ev := idempotency.Event{
		ID: uuid.Must(uuid.NewV7()), Subject: eventbus.SubjectLedgerTransferCaptured,
		Type: "ledger.transfer.captured", Payload: raw,
	}
	svc := app.New(&metricStore{tx: &metricTx{tr: tr}}, time.Minute, time.Hour)

	stepsBefore := histogramCount(t, "payflow_saga_step_duration_seconds", "step", "ledger.transfer.captured")
	completedBefore := counterValue(t, "payflow_transfers_total", "status", "COMPLETED")
	e2eBefore := histogramCount(t, "payflow_transfer_e2e_duration_seconds", "outcome", "COMPLETED")

	res := idempotency.Run(context.Background(), &metricStore{tx: &metricTx{tr: tr}}, "test", ev, svc.SagaHandler("transfer-saga-risk", nil))
	if res.Err != nil {
		t.Fatalf("run: %v", res.Err)
	}

	if got := histogramCount(t, "payflow_saga_step_duration_seconds", "step", "ledger.transfer.captured"); got != stepsBefore+1 {
		t.Errorf("saga step samples %d -> %d, want +1", stepsBefore, got)
	}
	if got := counterValue(t, "payflow_transfers_total", "status", "COMPLETED"); got != completedBefore+1 {
		t.Errorf("transfers_total COMPLETED %v -> %v, want +1", completedBefore, got)
	}
	if got := histogramCount(t, "payflow_transfer_e2e_duration_seconds", "outcome", "COMPLETED"); got != e2eBefore+1 {
		t.Errorf("e2e samples %d -> %d, want +1", e2eBefore, got)
	}
}

func gather(t *testing.T) []*dto.MetricFamily {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	return families
}

func counterValue(t *testing.T, name, label, value string) uint64 {
	t.Helper()
	for _, family := range gather(t) {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == label && l.GetValue() == value {
					return uint64(m.GetCounter().GetValue())
				}
			}
		}
	}
	return 0
}

func histogramCount(t *testing.T, name, label, value string) uint64 {
	t.Helper()
	for _, family := range gather(t) {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == label && l.GetValue() == value {
					return m.GetHistogram().GetSampleCount()
				}
			}
		}
	}
	return 0
}
