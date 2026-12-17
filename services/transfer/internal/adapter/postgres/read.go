package postgres

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/rohmantr/saga-pattern/services/transfer/internal/adapter/postgres/sqlc"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/app"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/domain"
)

func (s *Store) Transfer(ctx context.Context, id uuid.UUID) (domain.Transfer, error) {
	row, err := sqlc.New(s.pool).TransferByID(ctx, id)
	if noRows(err) {
		return domain.Transfer{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Transfer{}, err
	}
	return toTransfer(row), nil
}

func (s *Store) History(ctx context.Context, transferID uuid.UUID) ([]domain.StatusChange, error) {
	rows, err := sqlc.New(s.pool).ListStatusHistory(ctx, transferID)
	if err != nil {
		return nil, err
	}
	changes := make([]domain.StatusChange, 0, len(rows))
	for _, row := range rows {
		changes = append(changes, toStatusChange(row))
	}
	return changes, nil
}

func (s *Store) List(ctx context.Context, userID uuid.UUID, q app.ListQuery) ([]domain.Transfer, error) {
	params := sqlc.ListTransfersParams{
		UserID:    userID,
		PageLimit: int64(q.Limit + 1),
	}
	if q.BeforeID != nil {
		params.BeforeID = pgtype.UUID{Bytes: *q.BeforeID, Valid: true}
	}
	rows, err := sqlc.New(s.pool).ListTransfers(ctx, params)
	if err != nil {
		return nil, err
	}
	transfers := make([]domain.Transfer, 0, len(rows))
	for _, row := range rows {
		transfers = append(transfers, toTransfer(row))
	}
	return transfers, nil
}
