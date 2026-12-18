package app

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/rohmantr/saga-pattern/pkg/metrics"
	"github.com/rohmantr/saga-pattern/services/notification/internal/domain"
)

// RunDeliveryOnce delivers the notifications due now, at most batch of them,
// and returns how many the target accepted.
func (s *Service) RunDeliveryOnce(ctx context.Context, sender Sender, batch int) (int, error) {
	if batch <= 0 {
		return 0, nil
	}
	due, err := s.store.ListDue(ctx, time.Now().UTC(), batch)
	if err != nil {
		return 0, fmt.Errorf("notification: list due: %w", err)
	}
	delivered := 0
	for _, n := range due {
		attempts := n.Attempts + 1
		if err := sender.Send(ctx, n); err != nil {
			if uerr := s.store.RecordAttempt(ctx, n.ID, attempts, err.Error(), time.Now().UTC()); uerr != nil {
				return delivered, fmt.Errorf("notification: record attempt: %w", uerr)
			}
			metrics.IncNotification(string(domain.StatusPending))
			continue
		}
		if err := s.store.MarkSent(ctx, n.ID, attempts); err != nil {
			return delivered, fmt.Errorf("notification: mark sent: %w", err)
		}
		metrics.IncNotification(string(domain.StatusSent))
		delivered++
	}
	return delivered, nil
}

// RunDelivery sweeps due notifications immediately and then on every tick
// until ctx is cancelled.
func RunDelivery(ctx context.Context, svc *Service, sender Sender, interval time.Duration, batch int, log *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		sent, err := svc.RunDeliveryOnce(ctx, sender, batch)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			log.Error("notification delivery sweep", "error", err)
		case sent > 0:
			log.Info("notifications delivered", "count", sent)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
