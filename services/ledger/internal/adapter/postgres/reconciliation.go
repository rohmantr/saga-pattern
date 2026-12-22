package postgres

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/postgres/sqlc"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/app"
)

func (s *Store) GlobalBalanceMismatches(ctx context.Context) (int64, error) {
	return sqlc.New(s.pool).GlobalBalanceMismatches(ctx)
}

func (s *Store) AccountBalanceMismatches(ctx context.Context) (int64, error) {
	return sqlc.New(s.pool).AccountBalanceMismatches(ctx)
}

func (s *Store) HoldSumMismatches(ctx context.Context) (int64, error) {
	return sqlc.New(s.pool).HoldSumMismatches(ctx)
}

func (s *Store) HoldBoundsMismatches(ctx context.Context) (int64, error) {
	return sqlc.New(s.pool).HoldBoundsMismatches(ctx)
}

func (s *Store) TotalBalanceMismatches(ctx context.Context) (int64, error) {
	return sqlc.New(s.pool).TotalBalanceMismatches(ctx)
}

func (s *Store) CountTransferTransactions(ctx context.Context, ids []uuid.UUID) (int64, error) {
	return sqlc.New(s.pool).CountTransferTransactions(ctx, ids)
}

func (s *Store) SaveReconciliationRun(ctx context.Context, run app.ReconRun) error {
	checks, err := json.Marshal(run.Checks)
	if err != nil {
		return err
	}
	return sqlc.New(s.pool).SaveReconciliationRun(ctx, sqlc.SaveReconciliationRunParams{
		ID:         run.ID,
		StartedAt:  run.StartedAt,
		FinishedAt: run.FinishedAt,
		Mode:       run.Mode,
		Checks:     checks,
	})
}

func (s *Store) PruneReconciliationRuns(ctx context.Context, before time.Time) (int64, error) {
	return sqlc.New(s.pool).PruneReconciliationRuns(ctx, before)
}

// TransferReader queries the transfer database read-only, limited to
// id/status/deadline_at (ADR-022).
type TransferReader struct {
	pool *pgxpool.Pool
}

func NewTransferReader(pool *pgxpool.Pool) *TransferReader { return &TransferReader{pool: pool} }

func (r *TransferReader) CompletedTransferIDs(ctx context.Context) ([]uuid.UUID, error) {
	return r.ids(ctx, "SELECT id FROM transfers WHERE status = 'COMPLETED'")
}

func (r *TransferReader) FailedTransferIDs(ctx context.Context) ([]uuid.UUID, error) {
	return r.ids(ctx, "SELECT id FROM transfers WHERE status = 'FAILED'")
}

func (r *TransferReader) DanglingTransferCount(ctx context.Context, cutoff time.Time) (int64, error) {
	var n int64
	err := r.pool.QueryRow(ctx, `SELECT count(*) FROM transfers
		WHERE status IN ('PENDING','RISK_APPROVED','FUNDS_HELD') AND deadline_at < $1`, cutoff).Scan(&n)
	return n, err
}

func (r *TransferReader) ids(ctx context.Context, query string) ([]uuid.UUID, error) {
	rows, err := r.pool.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

var _ app.ReconStore = (*Store)(nil)
var _ app.TransferReader = (*TransferReader)(nil)
