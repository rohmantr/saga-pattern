package postgres

import (
	"encoding/json"

	"github.com/jackc/pgx/v5"

	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/risk/internal/adapter/postgres/sqlc"
	"github.com/rohmantr/saga-pattern/services/risk/internal/domain"
)

func newQueries(tx pgx.Tx) *sqlc.Queries { return sqlc.New(tx) }

func toRules(rows []sqlc.RiskRule) []domain.RiskRule {
	rules := make([]domain.RiskRule, 0, len(rows))
	for _, row := range rows {
		rules = append(rules, domain.RiskRule{Code: row.Code, Params: row.Params, Enabled: row.Enabled})
	}
	return rules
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
