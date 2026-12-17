package app

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/audit"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
)

const ledgerProducer = "ledger-service"

type Service struct {
	store   Store
	holdTTL time.Duration
}

func New(store Store, holdTTL time.Duration) *Service {
	return &Service{store: store, holdTTL: holdTTL}
}

// CreateAccount is idempotent per owner: one wallet per owner per currency (FR-ACC-01).
func (s *Service) CreateAccount(ctx context.Context, ownerID uuid.UUID) (domain.Account, error) {
	if ownerID == uuid.Nil {
		return domain.Account{}, domain.ErrInvalidOwner
	}
	id, err := domain.NewID()
	if err != nil {
		return domain.Account{}, err
	}
	var acc domain.Account
	err = s.store.RunTx(ctx, func(tx Tx) error {
		inserted, err := tx.InsertAccount(ctx, domain.Account{
			ID:       id,
			OwnerID:  ownerID,
			Type:     domain.AccountTypeUser,
			Currency: domain.CurrencyIDR,
			Status:   domain.AccountStatusActive,
		})
		if err != nil {
			return err
		}
		acc, err = tx.AccountByOwner(ctx, ownerID, domain.CurrencyIDR)
		if err != nil {
			return err
		}
		if inserted {
			return (audit.Emitter{Producer: ledgerProducer}).Emit(ctx, tx, audit.Record{
				ActorType:    audit.ActorService,
				ActorID:      ownerID,
				Action:       "account.create",
				ResourceType: "account",
				ResourceID:   acc.ID.String(),
				Outcome:      audit.OutcomeSuccess,
			})
		}
		return nil
	})
	return acc, err
}
