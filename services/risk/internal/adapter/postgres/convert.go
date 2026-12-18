package postgres

import (
	"encoding/json"

	"github.com/jackc/pgx/v5"

	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/risk/internal/adapter/postgres/sqlc"
)

func newQueries(tx pgx.Tx) *sqlc.Queries { return sqlc.New(tx) }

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
