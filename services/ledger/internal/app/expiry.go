package app

import (
	"context"
	"log/slog"
	"time"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/metrics"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/pkg/reason"
)

// RunHoldExpiryOnce releases expired holds through the same release path as the handler.
func (s *Service) RunHoldExpiryOnce(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	// Events from this worker react to older holds; consumers link them to
	// the original trace instead of restarting it.
	ctx = eventbus.MarkReactive(ctx)
	released := 0
	err := s.store.RunTx(ctx, func(tx Tx) error {
		holds, err := tx.LockExpiredHolds(ctx, limit)
		if err != nil {
			return err
		}
		for _, h := range holds {
			hold, did, err := s.ReleaseTx(ctx, tx, h.TransferID, reason.HoldExpired)
			if err != nil {
				return err
			}
			if !did {
				continue
			}
			ev, err := buildLedgerEvent(ctx, h.TransferID, "", "", eventbus.SubjectLedgerFundsReleased,
				"ledger.funds.released",
				&pb.LedgerFundsReleased{TransferId: h.TransferID.String(), HoldId: hold.ID.String()})
			if err != nil {
				return err
			}
			if err := (outbox.Writer{}).Write(ctx, tx, ev); err != nil {
				return err
			}
			released++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	for range released {
		metrics.IncHoldExpired()
	}
	return released, nil
}

func RunHoldExpiry(ctx context.Context, svc *Service, interval time.Duration, limit int, log *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n, err := svc.RunHoldExpiryOnce(ctx, limit)
			if err != nil {
				log.ErrorContext(ctx, "hold expiry sweep", "error", err)
				continue
			}
			if n > 0 {
				log.InfoContext(ctx, "hold expiry released", "holds", n)
			}
		}
	}
}
