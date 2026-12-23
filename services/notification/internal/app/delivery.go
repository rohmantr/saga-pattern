package app

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/rohmantr/saga-pattern/pkg/metrics"
	"github.com/rohmantr/saga-pattern/services/notification/internal/domain"
)

// backoffSchedule is the fixed delay before the next attempt, keyed by the
// number of failed attempts so far.
var backoffSchedule = []time.Duration{
	time.Second,
	5 * time.Second,
	30 * time.Second,
	2 * time.Minute,
	5 * time.Minute,
	15 * time.Minute,
}

// maxAttempts is the number of failed attempts after which a notification is
// permanently FAILED.
const maxAttempts = 6

// attemptTimeout bounds one delivery attempt.
const attemptTimeout = 5 * time.Second

func backoff(attempts int) time.Duration {
	if attempts < 1 {
		return backoffSchedule[0]
	}
	if attempts > len(backoffSchedule) {
		return backoffSchedule[len(backoffSchedule)-1]
	}
	return backoffSchedule[attempts-1]
}

// RunDeliveryOnce delivers the notifications due now, at most batch of them,
// and returns how many the target accepted. A retryable failure is rescheduled
// on the backoff schedule; a permanent one, or the last allowed attempt, marks
// the notification FAILED.
func (s *Service) RunDeliveryOnce(ctx context.Context, sender Sender, batch int) (int, error) {
	if batch <= 0 {
		return 0, nil
	}
	now := time.Now().UTC()
	delivered := 0
	err := s.store.WithDue(ctx, now, batch, func(locked DeliveryStore, due []domain.Notification) error {
		for _, n := range due {
			if !s.breaker.allow(now) {
				if err := locked.DeferAttempt(ctx, n.ID, now.Add(s.breaker.deferral(now))); err != nil {
					return fmt.Errorf("notification: defer attempt: %w", err)
				}
				continue
			}
			attempts := n.Attempts + 1
			sendErr := s.deliver(ctx, sender, n)
			if sendErr == nil {
				s.breaker.success()
				if err := locked.MarkSent(ctx, n.ID, attempts); err != nil {
					return fmt.Errorf("notification: mark sent: %w", err)
				}
				metrics.IncNotification(string(domain.StatusSent))
				delivered++
				continue
			}
			s.breaker.failure(time.Now().UTC())
			if !domain.Retryable(sendErr) || attempts >= maxAttempts {
				if err := locked.MarkFailed(ctx, n.ID, attempts, sendErr.Error()); err != nil {
					return fmt.Errorf("notification: mark failed: %w", err)
				}
				metrics.IncNotification(string(domain.StatusFailed))
				continue
			}
			nextAttemptAt := time.Now().UTC().Add(backoff(attempts))
			if err := locked.RecordAttempt(ctx, n.ID, attempts, sendErr.Error(), nextAttemptAt); err != nil {
				return fmt.Errorf("notification: record attempt: %w", err)
			}
			metrics.IncNotification(string(domain.StatusPending))
		}
		return nil
	})
	if err != nil {
		return delivered, fmt.Errorf("notification: deliver due: %w", err)
	}
	return delivered, nil
}

func (s *Service) deliver(ctx context.Context, sender Sender, n domain.Notification) error {
	attemptCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	return sender.Send(attemptCtx, n)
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
			log.ErrorContext(ctx, "notification delivery sweep", "error", err)
		case sent > 0:
			log.InfoContext(ctx, "notifications delivered", "count", sent)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
