package app

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/metrics"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/domain"
)

// RunTimeoutOnce fails a batch of due transfers through the same transition path as
// the saga consumer; SKIP LOCKED plus the version guard make concurrent workers safe.
func (s *Service) RunTimeoutOnce(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	// Events from this worker react to older transfers; consumers link them
	// to the original trace instead of restarting it.
	ctx = eventbus.MarkReactive(ctx)
	failed := 0
	err := s.store.RunTx(ctx, func(tx Tx) error {
		due, err := tx.LockDueTransfers(ctx, limit)
		if err != nil {
			return err
		}
		for _, tr := range due {
			events, res, err := s.applySagaEvent(ctx, tx, tr, domain.EventTimeout, "", "")
			if errors.Is(err, domain.ErrVersionConflict) {
				continue
			}
			if err != nil {
				return err
			}
			if res.Stale {
				continue
			}
			w := outbox.Writer{}
			for _, ev := range events {
				if err := w.Write(ctx, tx, ev); err != nil {
					return err
				}
			}
			failed++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	for range failed {
		metrics.IncTimeout(transferProducer)
	}
	return failed, nil
}

func RunTimeout(ctx context.Context, svc *Service, interval time.Duration, limit int, log *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n, err := svc.RunTimeoutOnce(ctx, limit)
			if err != nil {
				log.ErrorContext(ctx, "timeout sweep", "error", err)
				continue
			}
			if n > 0 {
				log.InfoContext(ctx, "transfers timed out", "count", n)
			}
		}
	}
}
