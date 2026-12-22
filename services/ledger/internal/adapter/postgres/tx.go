package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/rohmantr/saga-pattern/pkg/metrics"
	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/postgres/sqlc"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
)

type tx struct {
	q *sqlc.Queries
}

func (t *tx) InsertAccount(ctx context.Context, a domain.Account) (bool, error) {
	rows, err := t.q.InsertAccount(ctx, sqlc.InsertAccountParams{
		ID:       a.ID,
		OwnerID:  a.OwnerID,
		Type:     string(a.Type),
		Currency: string(a.Currency),
		Status:   string(a.Status),
	})
	if err != nil {
		return false, err
	}
	return rows > 0, nil
}

func (t *tx) AccountByOwner(ctx context.Context, ownerID uuid.UUID, currency domain.Currency) (domain.Account, error) {
	row, err := t.q.AccountByOwner(ctx, sqlc.AccountByOwnerParams{
		OwnerID:  ownerID,
		Currency: string(currency),
	})
	if noRows(err) {
		return domain.Account{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Account{}, err
	}
	return toAccount(row), nil
}

func (t *tx) LockAccounts(ctx context.Context, ids []uuid.UUID) ([]domain.Account, error) {
	start := time.Now()
	rows, err := t.q.LockAccounts(ctx, ids)
	metrics.ObserveDBLockWait("ledger-service", time.Since(start))
	if err != nil {
		return nil, err
	}
	accounts := make([]domain.Account, 0, len(rows))
	for _, row := range rows {
		accounts = append(accounts, toAccount(row))
	}
	return accounts, nil
}

func (t *tx) InsertTransaction(ctx context.Context, in domain.Transaction) (domain.Transaction, error) {
	row, err := t.q.InsertTransaction(ctx, sqlc.InsertTransactionParams{
		ID:         in.ID,
		TransferID: in.TransferID,
		Kind:       string(in.Kind),
	})
	if isUniqueViolation(err) {
		return domain.Transaction{}, domain.ErrConflict
	}
	if err != nil {
		return domain.Transaction{}, err
	}
	return toTransaction(row), nil
}

func (t *tx) InsertEntry(ctx context.Context, e domain.Entry) error {
	return t.q.InsertEntry(ctx, sqlc.InsertEntryParams{
		TransactionID: e.TransactionID,
		AccountID:     e.AccountID,
		Direction:     string(e.Direction),
		EntryAmount:   int64(e.Amount),
		EntryRole:     string(e.Role),
		BalanceAfter:  int64(e.BalanceAfter),
	})
}

func (t *tx) ApplyBalance(ctx context.Context, accountID uuid.UUID, balanceDelta, heldDelta money.Amount) error {
	return t.q.ApplyBalance(ctx, sqlc.ApplyBalanceParams{
		ID:         accountID,
		Balance:    int64(balanceDelta),
		HeldAmount: int64(heldDelta),
	})
}

func (t *tx) TransactionByTransfer(ctx context.Context, transferID uuid.UUID, kind domain.TxKind) (domain.Transaction, error) {
	row, err := t.q.TransactionByTransfer(ctx, sqlc.TransactionByTransferParams{
		TransferID: transferID,
		Kind:       string(kind),
	})
	if noRows(err) {
		return domain.Transaction{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Transaction{}, err
	}
	out := toTransaction(row)
	entries, err := t.q.EntriesByTransaction(ctx, out.ID)
	if err != nil {
		return domain.Transaction{}, err
	}
	for _, entry := range entries {
		out.Entries = append(out.Entries, toEntry(entry))
	}
	return out, nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func (t *tx) InsertHold(ctx context.Context, h domain.Hold) (domain.Hold, error) {
	row, err := t.q.InsertHold(ctx, sqlc.InsertHoldParams{
		ID:         h.ID,
		TransferID: h.TransferID,
		AccountID:  h.AccountID,
		HoldAmount: int64(h.Total()),
		FeeAmount:  int64(h.FeeAmount),
		ExpiresAt:  h.ExpiresAt,
	})
	if isUniqueViolation(err) {
		return domain.Hold{}, domain.ErrConflict
	}
	if err != nil {
		return domain.Hold{}, err
	}
	return toHold(row), nil
}

func (t *tx) LockHold(ctx context.Context, transferID uuid.UUID) (domain.Hold, error) {
	row, err := t.q.LockHold(ctx, transferID)
	if noRows(err) {
		return domain.Hold{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Hold{}, err
	}
	return toHold(row), nil
}

func (t *tx) SetHoldStatus(ctx context.Context, holdID uuid.UUID, status domain.HoldStatus) error {
	return t.q.SetHoldStatus(ctx, sqlc.SetHoldStatusParams{ID: holdID, Status: string(status)})
}

func (t *tx) LockExpiredHolds(ctx context.Context, limit int) ([]domain.Hold, error) {
	rows, err := t.q.LockExpiredHolds(ctx, int64(limit))
	if err != nil {
		return nil, err
	}
	holds := make([]domain.Hold, 0, len(rows))
	for _, row := range rows {
		holds = append(holds, toHold(row))
	}
	return holds, nil
}

func (t *tx) LockTransfer(ctx context.Context, transferID uuid.UUID) error {
	return t.q.AdvisoryLockTransfer(ctx, transferID.String())
}

func (t *tx) InsertTombstone(ctx context.Context, transferID uuid.UUID, reason string) error {
	var code pgtype.Text
	if reason != "" {
		code = pgtype.Text{String: reason, Valid: true}
	}
	return t.q.InsertReleaseTombstone(ctx, sqlc.InsertReleaseTombstoneParams{
		TransferID: transferID,
		Reason:     code,
	})
}

func (t *tx) TombstoneExists(ctx context.Context, transferID uuid.UUID) (bool, error) {
	return t.q.ReleaseTombstoneExists(ctx, transferID)
}

func (t *tx) InsertOutbox(ctx context.Context, e outbox.Event) error {
	headers := []byte("{}")
	if len(e.Headers) > 0 {
		raw, err := json.Marshal(e.Headers)
		if err != nil {
			return err
		}
		headers = raw
	}
	return t.q.InsertOutbox(ctx, sqlc.InsertOutboxParams{
		ID:            e.ID,
		AggregateType: e.AggregateType,
		AggregateID:   e.AggregateID,
		Subject:       e.Subject,
		Payload:       e.Payload,
		Headers:       headers,
		CreatedAt:     e.CreatedAt,
	})
}

func (t *tx) InsertProcessedEvent(ctx context.Context, consumer string, eventID uuid.UUID) (bool, error) {
	rows, err := t.q.InsertProcessedEvent(ctx, sqlc.InsertProcessedEventParams{
		Consumer: consumer,
		EventID:  eventID,
	})
	if err != nil {
		return false, err
	}
	return rows > 0, nil
}
