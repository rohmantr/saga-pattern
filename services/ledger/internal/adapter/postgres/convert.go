package postgres

import (
	"encoding/json"

	"github.com/jackc/pgx/v5"

	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/postgres/sqlc"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
)

func newQueries(tx pgx.Tx) *sqlc.Queries { return sqlc.New(tx) }

func toAccount(a sqlc.Account) domain.Account {
	return domain.Account{
		ID:         a.ID,
		OwnerID:    a.OwnerID,
		Type:       domain.AccountType(a.Type),
		Currency:   domain.Currency(a.Currency),
		Status:     domain.AccountStatus(a.Status),
		Balance:    money.Amount(a.Balance),
		HeldAmount: money.Amount(a.HeldAmount),
		Version:    a.Version,
		CreatedAt:  a.CreatedAt,
		UpdatedAt:  a.UpdatedAt,
	}
}

func toTransaction(t sqlc.LedgerTransaction) domain.Transaction {
	return domain.Transaction{
		ID:         t.ID,
		TransferID: t.TransferID,
		Kind:       domain.TxKind(t.Kind),
		CreatedAt:  t.CreatedAt,
	}
}

func toEntry(e sqlc.LedgerEntry) domain.Entry {
	return domain.Entry{
		ID:            e.ID,
		TransactionID: e.TransactionID,
		AccountID:     e.AccountID,
		Direction:     domain.Direction(e.Direction),
		Amount:        money.Amount(e.EntryAmount),
		BalanceAfter:  money.Amount(e.BalanceAfter),
		Role:          domain.EntryRole(e.EntryRole),
		CreatedAt:     e.CreatedAt,
	}
}

func toHold(h sqlc.Hold) domain.Hold {
	total := money.Amount(h.HoldAmount)
	return domain.Hold{
		ID:         h.ID,
		TransferID: h.TransferID,
		AccountID:  h.AccountID,
		Amount:     total - money.Amount(h.FeeAmount),
		FeeAmount:  money.Amount(h.FeeAmount),
		Status:     domain.HoldStatus(h.Status),
		ExpiresAt:  h.ExpiresAt,
		CreatedAt:  h.CreatedAt,
		UpdatedAt:  h.UpdatedAt,
	}
}

func toOutboxEvent(row sqlc.ClaimUnpublishedOutboxRow) (outbox.Event, error) {
	var headers map[string]string
	if len(row.Headers) > 0 {
		if err := json.Unmarshal(row.Headers, &headers); err != nil {
			return outbox.Event{}, err
		}
	}
	return outbox.Event{
		ID:            row.ID,
		AggregateType: row.AggregateType,
		AggregateID:   row.AggregateID,
		Subject:       row.Subject,
		Payload:       row.Payload,
		Headers:       headers,
		CreatedAt:     row.CreatedAt,
	}, nil
}
