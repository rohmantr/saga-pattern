package postgres

import (
	"context"
	"encoding/json"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/rohmantr/saga-pattern/pkg/outbox"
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

func (t *tx) LockTransfer(ctx context.Context, id uuid.UUID) (domain.Transfer, error) {
	row, err := t.q.LockTransfer(ctx, id)
	if noRows(err) {
		return domain.Transfer{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Transfer{}, err
	}
	return toTransfer(row), nil
}

func (t *tx) LockDueTransfers(ctx context.Context, limit int) ([]domain.Transfer, error) {
	rows, err := t.q.LockDueTransfers(ctx, int64(limit))
	if err != nil {
		return nil, err
	}
	transfers := make([]domain.Transfer, 0, len(rows))
	for _, row := range rows {
		transfers = append(transfers, toTransfer(row))
	}
	return transfers, nil
}

func (t *tx) UpdateTransferStatus(ctx context.Context, id uuid.UUID, expectedVersion int64, expectedStatus, nextStatus domain.Status, failureReason *string) (bool, error) {
	var reason pgtype.Text
	if failureReason != nil {
		reason = pgtype.Text{String: *failureReason, Valid: true}
	}
	rows, err := t.q.UpdateTransferStatus(ctx, sqlc.UpdateTransferStatusParams{
		ID:              id,
		ExpectedVersion: expectedVersion,
		ExpectedStatus:  string(expectedStatus),
		NextStatus:      string(nextStatus),
		FailureReason:   reason,
	})
	if err != nil {
		return false, err
	}
	return rows > 0, nil
}
