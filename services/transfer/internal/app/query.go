package app

import (
	"context"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/services/transfer/internal/domain"
)

type ListQuery struct {
	BeforeID *uuid.UUID
	Limit    int
}

type TransferPage struct {
	Transfers []domain.Transfer
	NextID    *uuid.UUID
}

// Transfer reads a transfer the caller owns; another user's transfer is
// ErrNotFound so existence never leaks.
func (s *Service) Transfer(ctx context.Context, userID, transferID uuid.UUID) (domain.Transfer, error) {
	t, err := s.store.Transfer(ctx, transferID)
	if err != nil {
		return domain.Transfer{}, err
	}
	if t.UserID != userID {
		return domain.Transfer{}, domain.ErrNotFound
	}
	return t, nil
}

func (s *Service) History(ctx context.Context, userID, transferID uuid.UUID) ([]domain.StatusChange, error) {
	if _, err := s.Transfer(ctx, userID, transferID); err != nil {
		return nil, err
	}
	return s.store.History(ctx, transferID)
}

// List reads one keyset page and derives the next cursor from the last id.
func (s *Service) List(ctx context.Context, userID uuid.UUID, q ListQuery) (TransferPage, error) {
	if q.Limit < 1 || q.Limit > 200 {
		return TransferPage{}, domain.ErrInvalidPage
	}
	rows, err := s.store.List(ctx, userID, q)
	if err != nil {
		return TransferPage{}, err
	}
	page := TransferPage{Transfers: rows}
	if len(rows) > q.Limit {
		page.Transfers = rows[:q.Limit]
		last := page.Transfers[len(page.Transfers)-1].ID
		page.NextID = &last
	}
	return page, nil
}
