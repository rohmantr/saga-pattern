package postgres

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/rohmantr/saga-pattern/services/transfer/internal/adapter/postgres/sqlc"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/domain"
)

type tx struct {
	q *sqlc.Queries
}

func (t *tx) InsertTransfer(ctx context.Context, in domain.Transfer) (domain.Transfer, error) {
	note := pgtype.Text{}
	if in.Note != nil {
		note = pgtype.Text{String: *in.Note, Valid: true}
	}
	row, err := t.q.InsertTransfer(ctx, sqlc.InsertTransferParams{
		ID:                in.ID,
		UserID:            in.UserID,
		SenderAccountID:   in.SenderAccountID,
		ReceiverAccountID: in.ReceiverAccountID,
		Amount:            int64(in.Amount),
		Currency:          string(in.Currency),
		Status:            string(in.Status),
		Note:              note,
		TraceID:           text(in.TraceID),
		DeadlineAt:        in.DeadlineAt,
		CreatedAt:         in.CreatedAt,
	})
	if err != nil {
		return domain.Transfer{}, err
	}
	return toTransfer(row), nil
}

func (t *tx) InsertIdempotencyKey(ctx context.Context, r domain.IdempotencyRecord) (bool, error) {
	rows, err := t.q.InsertIdempotencyKey(ctx, sqlc.InsertIdempotencyKeyParams{
		UserID:      r.UserID,
		IdemKey:     r.Key,
		RequestHash: r.RequestHash,
		ExpiresAt:   r.ExpiresAt,
	})
	if err != nil {
		return false, err
	}
	return rows > 0, nil
}

func (t *tx) IdempotencyRecord(ctx context.Context, userID uuid.UUID, key string) (domain.IdempotencyRecord, error) {
	row, err := t.q.GetIdempotencyKey(ctx, sqlc.GetIdempotencyKeyParams{UserID: userID, IdemKey: key})
	if err != nil {
		return domain.IdempotencyRecord{}, err
	}
	return toIdempotencyRecord(row), nil
}

func (t *tx) CompleteIdempotencyKey(ctx context.Context, r domain.IdempotencyRecord) error {
	status := pgtype.Int4{}
	if r.ResponseStatus != nil {
		status = pgtype.Int4{Int32: int32(*r.ResponseStatus), Valid: true} // #nosec G115 -- HTTP status code fits in int32
	}
	transferID := pgtype.UUID{}
	if r.TransferID != nil {
		transferID = pgtype.UUID{Bytes: *r.TransferID, Valid: true}
	}
	return t.q.CompleteIdempotencyKey(ctx, sqlc.CompleteIdempotencyKeyParams{
		UserID:         r.UserID,
		IdemKey:        r.Key,
		ResponseStatus: status,
		ResponseBody:   r.ResponseBody,
		TransferID:     transferID,
	})
}

func (t *tx) InsertStatusChange(ctx context.Context, c domain.StatusChange) error {
	var from, reason pgtype.Text
	if c.FromStatus != nil {
		from = pgtype.Text{String: string(*c.FromStatus), Valid: true}
	}
	if c.Reason != nil {
		reason = pgtype.Text{String: *c.Reason, Valid: true}
	}
	return t.q.InsertStatusChange(ctx, sqlc.InsertStatusChangeParams{
		TransferID: c.TransferID,
		FromStatus: from,
		ToStatus:   string(c.ToStatus),
		Reason:     reason,
	})
}
