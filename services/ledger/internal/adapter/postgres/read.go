package postgres

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/postgres/sqlc"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/app"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
)

func (s *Store) Account(ctx context.Context, id uuid.UUID) (domain.Account, error) {
	row, err := sqlc.New(s.pool).AccountByID(ctx, id)
	if noRows(err) {
		return domain.Account{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Account{}, err
	}
	return toAccount(row), nil
}

func (s *Store) Entries(ctx context.Context, accountID uuid.UUID, q app.EntriesQuery) ([]domain.Entry, error) {
	params := sqlc.ListEntriesParams{
		AccountID: accountID,
		//nolint:gosec // app.Entries validates 1..200 before calling the store
		PageLimit: int32(q.Limit + 1),
	}
	if q.BeforeID != nil {
		params.BeforeID = pgtype.Int8{Int64: *q.BeforeID, Valid: true}
	}
	if q.From != nil {
		params.FromTs = pgtype.Timestamptz{Time: *q.From, Valid: true}
	}
	if q.To != nil {
		params.ToTs = pgtype.Timestamptz{Time: *q.To, Valid: true}
	}
	rows, err := sqlc.New(s.pool).ListEntries(ctx, params)
	if err != nil {
		return nil, err
	}
	entries := make([]domain.Entry, 0, len(rows))
	for _, row := range rows {
		entries = append(entries, toEntry(row))
	}
	return entries, nil
}
