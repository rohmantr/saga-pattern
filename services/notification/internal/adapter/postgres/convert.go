package postgres

import (
	"github.com/jackc/pgx/v5"

	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/services/notification/internal/adapter/postgres/sqlc"
	"github.com/rohmantr/saga-pattern/services/notification/internal/domain"
)

func newQueries(tx pgx.Tx) *sqlc.Queries { return sqlc.New(tx) }

func toNotification(row sqlc.Notification) domain.Notification {
	return domain.Notification{
		ID:                row.ID,
		EventID:           row.EventID,
		EventType:         row.EventType,
		TransferID:        row.TransferID,
		Status:            domain.Status(row.Status),
		SenderAccountID:   row.SenderAccountID,
		ReceiverAccountID: row.ReceiverAccountID,
		Amount:            money.Amount(row.AmountMinor),
		Currency:          row.Currency,
		Reason:            row.Reason,
		Attempts:          int(row.Attempts),
		NextAttemptAt:     row.NextAttemptAt,
		LastError:         row.LastError,
		CreatedAt:         row.CreatedAt,
	}
}
