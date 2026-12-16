package app

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
)

type EntriesQuery struct {
	BeforeID *int64
	From     *time.Time
	To       *time.Time
	Limit    int
}

type EntryPage struct {
	Entries []domain.Entry
	NextID  *int64
}

func (s *Service) Account(ctx context.Context, id uuid.UUID) (domain.Account, error) {
	return s.store.Account(ctx, id)
}

// Entries reads one keyset page and derives the next cursor from the last id.
func (s *Service) Entries(ctx context.Context, accountID uuid.UUID, q EntriesQuery) (EntryPage, error) {
	if q.Limit < 1 || q.Limit > 200 {
		return EntryPage{}, domain.ErrInvalidPage
	}
	rows, err := s.store.Entries(ctx, accountID, q)
	if err != nil {
		return EntryPage{}, err
	}
	page := EntryPage{Entries: rows}
	if len(rows) > q.Limit {
		page.Entries = rows[:q.Limit]
		next := page.Entries[len(page.Entries)-1].ID
		page.NextID = &next
	}
	return page, nil
}
