package postgres

import (
	"encoding/json"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/adapter/postgres/sqlc"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/domain"
)

func newQueries(tx pgx.Tx) *sqlc.Queries { return sqlc.New(tx) }

func text(s string) pgtype.Text { return pgtype.Text{String: s, Valid: s != ""} }

func fromText(t pgtype.Text) *string {
	if !t.Valid {
		return nil
	}
	s := t.String
	return &s
}

func toTransfer(t sqlc.Transfer) domain.Transfer {
	return domain.Transfer{
		ID:                t.ID,
		UserID:            t.UserID,
		SenderAccountID:   t.SenderAccountID,
		ReceiverAccountID: t.ReceiverAccountID,
		Amount:            money.Amount(t.Amount),
		Currency:          domain.Currency(t.Currency),
		FeeAmount:         money.Amount(t.FeeAmount),
		Status:            domain.Status(t.Status),
		FailureReason:     fromText(t.FailureReason),
		Version:           t.Version,
		Note:              fromText(t.Note),
		TraceID:           t.TraceID.String,
		DeadlineAt:        t.DeadlineAt,
		CreatedAt:         t.CreatedAt,
		UpdatedAt:         t.UpdatedAt,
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

func toIdempotencyRecord(r sqlc.IdempotencyKey) domain.IdempotencyRecord {
	record := domain.IdempotencyRecord{
		UserID:      r.UserID,
		Key:         r.IdemKey,
		RequestHash: r.RequestHash,
		CreatedAt:   r.CreatedAt,
		ExpiresAt:   r.ExpiresAt,
	}
	if r.ResponseStatus.Valid {
		status := int(r.ResponseStatus.Int32)
		record.ResponseStatus = &status
	}
	if r.ResponseBody != nil {
		record.ResponseBody = r.ResponseBody
	}
	if r.TransferID.Valid {
		id := uuid.UUID(r.TransferID.Bytes)
		record.TransferID = &id
	}
	return record
}

func toStatusChange(h sqlc.TransferStatusHistory) domain.StatusChange {
	var from *domain.Status
	if h.FromStatus.Valid {
		s := domain.Status(h.FromStatus.String)
		from = &s
	}
	var reason *string
	if h.Reason.Valid {
		r := h.Reason.String
		reason = &r
	}
	return domain.StatusChange{
		ID:         h.ID,
		TransferID: h.TransferID,
		FromStatus: from,
		ToStatus:   domain.Status(h.ToStatus),
		Reason:     reason,
		CreatedAt:  h.CreatedAt,
	}
}
