package app

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
)

// Hold withholds sender funds; idempotent per transfer id and safe under
// concurrent retries (unique holds.transfer_id).
func (s *Service) Hold(ctx context.Context, in HoldInput) (domain.Hold, error) {
	if in.TransferID == uuid.Nil {
		return domain.Hold{}, domain.ErrInvalidOperation
	}
	if in.SenderID == uuid.Nil || in.ReceiverID == uuid.Nil {
		return domain.Hold{}, domain.ErrInvalidOwner
	}
	if in.SenderID == in.ReceiverID {
		return domain.Hold{}, domain.ErrSelfTransfer
	}
	if in.Amount <= 0 {
		return domain.Hold{}, domain.ErrInvalidAmount
	}
	if in.Fee < 0 {
		return domain.Hold{}, domain.ErrInvalidFee
	}
	total := in.Amount + in.Fee

	var out domain.Hold
	for attempt := 1; attempt <= 2; attempt++ {
		err := s.store.RunTx(ctx, func(tx Tx) error {
			existing, err := tx.LockHold(ctx, in.TransferID)
			if err == nil {
				out = existing
				return nil
			}
			if !errors.Is(err, domain.ErrNotFound) {
				return err
			}

			accounts, err := tx.LockAccounts(ctx, []uuid.UUID{in.SenderID, in.ReceiverID})
			if err != nil {
				return err
			}
			if len(accounts) != 2 {
				return domain.ErrNotFound
			}
			sender, receiver := byID(accounts, in.SenderID, in.ReceiverID)
			if !sender.Active() || !receiver.Active() {
				return domain.ErrAccountNotActive
			}
			if sender.Currency != domain.CurrencyIDR || receiver.Currency != domain.CurrencyIDR {
				return domain.ErrCurrencyMismatch
			}
			if sender.Available() < total {
				return domain.ErrInsufficientFunds
			}

			id, err := domain.NewID()
			if err != nil {
				return err
			}
			hold, err := tx.InsertHold(ctx, domain.Hold{
				ID:         id,
				TransferID: in.TransferID,
				AccountID:  in.SenderID,
				Amount:     in.Amount,
				FeeAmount:  in.Fee,
				Status:     domain.HoldStatusHeld,
				ExpiresAt:  time.Now().UTC().Add(s.holdTTL),
			})
			if err != nil {
				return err
			}
			if err := tx.ApplyBalance(ctx, in.SenderID, 0, total); err != nil {
				return err
			}
			out = hold
			return nil
		})
		if err == nil {
			return out, nil
		}
		if !errors.Is(err, domain.ErrConflict) {
			return domain.Hold{}, err
		}
	}
	return domain.Hold{}, domain.ErrConflict
}

// Capture finalizes the hold: 2 entries, or 3 when the hold carries a fee (FR-LDG-06).
func (s *Service) Capture(ctx context.Context, transferID, receiverID uuid.UUID) (domain.Transaction, error) {
	if transferID == uuid.Nil {
		return domain.Transaction{}, domain.ErrInvalidOperation
	}
	if receiverID == uuid.Nil {
		return domain.Transaction{}, domain.ErrInvalidOwner
	}

	var out domain.Transaction
	err := s.store.RunTx(ctx, func(tx Tx) error {
		hold, err := tx.LockHold(ctx, transferID)
		if err != nil {
			return err
		}
		switch hold.Status {
		case domain.HoldStatusCaptured:
			out, err = tx.TransactionByTransfer(ctx, transferID, domain.KindTransfer)
			return err
		case domain.HoldStatusReleased:
			return domain.ErrHoldReleased
		}
		if hold.AccountID == receiverID {
			return domain.ErrSelfTransfer
		}

		accounts, err := tx.LockAccounts(ctx, []uuid.UUID{hold.AccountID, receiverID})
		if err != nil {
			return err
		}
		if len(accounts) != 2 {
			return domain.ErrNotFound
		}
		sender, receiver := byID(accounts, hold.AccountID, receiverID)
		if !sender.Active() || !receiver.Active() {
			return domain.ErrAccountNotActive
		}
		if sender.Currency != domain.CurrencyIDR || receiver.Currency != domain.CurrencyIDR {
			return domain.ErrCurrencyMismatch
		}
		total := hold.Total()
		if sender.HeldAmount < total || sender.Balance < total {
			return domain.ErrInsufficientFunds
		}

		lines := []postLine{
			{accountID: hold.AccountID, direction: domain.Debit, amount: total, role: domain.RolePrincipal},
			{accountID: receiverID, direction: domain.Credit, amount: hold.Amount, role: domain.RolePrincipal},
		}
		if hold.FeeAmount > 0 {
			lines = append(lines, postLine{accountID: domain.FeeRevenueID, direction: domain.Credit, amount: hold.FeeAmount, role: domain.RoleFee})
		}
		out, err = postTransaction(ctx, tx, transferID, domain.KindTransfer, lines,
			map[uuid.UUID]money.Amount{hold.AccountID: -total})
		if err != nil {
			return err
		}
		return tx.SetHoldStatus(ctx, hold.ID, domain.HoldStatusCaptured)
	})
	return out, err
}

// Release returns withheld funds; no ledger entries because nothing moved (I-4).
func (s *Service) Release(ctx context.Context, transferID uuid.UUID) (domain.Hold, error) {
	if transferID == uuid.Nil {
		return domain.Hold{}, domain.ErrInvalidOperation
	}
	var out domain.Hold
	err := s.store.RunTx(ctx, func(tx Tx) error {
		hold, err := tx.LockHold(ctx, transferID)
		if err != nil {
			return err
		}
		switch hold.Status {
		case domain.HoldStatusReleased:
			out = hold
			return nil
		case domain.HoldStatusCaptured:
			return domain.ErrHoldCaptured
		}
		accounts, err := tx.LockAccounts(ctx, []uuid.UUID{hold.AccountID})
		if err != nil {
			return err
		}
		if len(accounts) != 1 {
			return domain.ErrNotFound
		}
		if accounts[0].HeldAmount < hold.Total() {
			return domain.ErrInsufficientFunds
		}
		if err := tx.ApplyBalance(ctx, hold.AccountID, 0, -hold.Total()); err != nil {
			return err
		}
		if err := tx.SetHoldStatus(ctx, hold.ID, domain.HoldStatusReleased); err != nil {
			return err
		}
		out = hold
		out.Status = domain.HoldStatusReleased
		return nil
	})
	return out, err
}

func byID(accounts []domain.Account, senderID, receiverID uuid.UUID) (domain.Account, domain.Account) {
	var sender, receiver domain.Account
	for _, a := range accounts {
		switch a.ID {
		case senderID:
			sender = a
		case receiverID:
			receiver = a
		}
	}
	return sender, receiver
}
