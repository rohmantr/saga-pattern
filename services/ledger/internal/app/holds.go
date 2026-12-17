package app

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/audit"
	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
)

// Hold withholds sender funds; idempotent per transfer id and safe under
// concurrent retries (unique holds.transfer_id).
func (s *Service) Hold(ctx context.Context, in HoldInput) (domain.Hold, error) {
	var out domain.Hold
	for attempt := 1; attempt <= 2; attempt++ {
		err := s.store.RunTx(ctx, func(tx Tx) error {
			hold, err := s.HoldTx(ctx, tx, in)
			if err != nil {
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

// HoldTx executes Hold inside the caller's transaction.
func (s *Service) HoldTx(ctx context.Context, tx Tx, in HoldInput) (domain.Hold, error) {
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
	total, err := in.Amount.Add(in.Fee)
	if err != nil {
		return domain.Hold{}, domain.ErrInvalidAmount
	}

	existing, err := tx.LockHold(ctx, in.TransferID)
	if err == nil {
		return existing, nil
	}
	if !errors.Is(err, domain.ErrNotFound) {
		return domain.Hold{}, err
	}

	accounts, err := tx.LockAccounts(ctx, []uuid.UUID{in.SenderID, in.ReceiverID})
	if err != nil {
		return domain.Hold{}, err
	}
	if len(accounts) != 2 {
		return domain.Hold{}, domain.ErrNotFound
	}
	sender, receiver := byID(accounts, in.SenderID, in.ReceiverID)
	if in.OwnerID != uuid.Nil && sender.OwnerID != in.OwnerID {
		return domain.Hold{}, domain.ErrUnauthorizedOwner
	}
	if !sender.Active() || !receiver.Active() {
		return domain.Hold{}, domain.ErrAccountNotActive
	}
	if sender.Currency != domain.CurrencyIDR || receiver.Currency != domain.CurrencyIDR {
		return domain.Hold{}, domain.ErrCurrencyMismatch
	}
	if sender.Available() < total {
		return domain.Hold{}, domain.ErrInsufficientFunds
	}

	id, err := domain.NewID()
	if err != nil {
		return domain.Hold{}, err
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
		return domain.Hold{}, err
	}
	if err := tx.ApplyBalance(ctx, in.SenderID, 0, total); err != nil {
		return domain.Hold{}, err
	}
	if err := (audit.Emitter{Producer: ledgerProducer}).Emit(ctx, tx, audit.Record{
		ActorType:    audit.ActorService,
		ActorID:      in.OwnerID,
		Action:       "ledger.hold",
		ResourceType: "hold",
		ResourceID:   hold.ID.String(),
		Outcome:      audit.OutcomeSuccess,
		Metadata:     map[string]string{"transfer_id": in.TransferID.String()},
	}); err != nil {
		return domain.Hold{}, err
	}
	return hold, nil
}

// Capture finalizes the hold: 2 entries, or 3 when the hold carries a fee (FR-LDG-06).
func (s *Service) Capture(ctx context.Context, transferID, receiverID uuid.UUID) (domain.Transaction, error) {
	var out domain.Transaction
	err := s.store.RunTx(ctx, func(tx Tx) error {
		txn, err := s.CaptureTx(ctx, tx, transferID, receiverID)
		if err != nil {
			return err
		}
		out = txn
		return nil
	})
	return out, err
}

// CaptureTx executes Capture inside the caller's transaction.
func (s *Service) CaptureTx(ctx context.Context, tx Tx, transferID, receiverID uuid.UUID) (domain.Transaction, error) {
	if transferID == uuid.Nil {
		return domain.Transaction{}, domain.ErrInvalidOperation
	}
	if receiverID == uuid.Nil {
		return domain.Transaction{}, domain.ErrInvalidOwner
	}

	hold, err := tx.LockHold(ctx, transferID)
	if err != nil {
		return domain.Transaction{}, err
	}
	switch hold.Status {
	case domain.HoldStatusCaptured:
		return tx.TransactionByTransfer(ctx, transferID, domain.KindTransfer)
	case domain.HoldStatusReleased:
		return domain.Transaction{}, domain.ErrHoldReleased
	}
	if hold.AccountID == receiverID {
		return domain.Transaction{}, domain.ErrSelfTransfer
	}

	accounts, err := tx.LockAccounts(ctx, []uuid.UUID{hold.AccountID, receiverID})
	if err != nil {
		return domain.Transaction{}, err
	}
	if len(accounts) != 2 {
		return domain.Transaction{}, domain.ErrNotFound
	}
	sender, receiver := byID(accounts, hold.AccountID, receiverID)
	if !sender.Active() || !receiver.Active() {
		return domain.Transaction{}, domain.ErrAccountNotActive
	}
	if sender.Currency != domain.CurrencyIDR || receiver.Currency != domain.CurrencyIDR {
		return domain.Transaction{}, domain.ErrCurrencyMismatch
	}
	total := hold.Total()
	if sender.HeldAmount < total || sender.Balance < total {
		return domain.Transaction{}, domain.ErrInsufficientFunds
	}

	lines := []postLine{
		{accountID: hold.AccountID, direction: domain.Debit, amount: total, role: domain.RolePrincipal},
		{accountID: receiverID, direction: domain.Credit, amount: hold.Amount, role: domain.RolePrincipal},
	}
	if hold.FeeAmount > 0 {
		lines = append(lines, postLine{accountID: domain.FeeRevenueID, direction: domain.Credit, amount: hold.FeeAmount, role: domain.RoleFee})
	}
	out, err := postTransaction(ctx, tx, transferID, domain.KindTransfer, lines,
		map[uuid.UUID]money.Amount{hold.AccountID: -total})
	if err != nil {
		return domain.Transaction{}, err
	}
	if err := tx.SetHoldStatus(ctx, hold.ID, domain.HoldStatusCaptured); err != nil {
		return domain.Transaction{}, err
	}
	if err := (audit.Emitter{Producer: ledgerProducer}).Emit(ctx, tx, audit.Record{
		ActorType:    audit.ActorService,
		Action:       "ledger.capture",
		ResourceType: "ledger_transaction",
		ResourceID:   out.ID.String(),
		Outcome:      audit.OutcomeSuccess,
		Metadata:     map[string]string{"transfer_id": transferID.String()},
	}); err != nil {
		return domain.Transaction{}, err
	}
	return out, nil
}

// Release returns withheld funds; no ledger entries because nothing moved (I-4).
func (s *Service) Release(ctx context.Context, transferID uuid.UUID) (domain.Hold, error) {
	var out domain.Hold
	err := s.store.RunTx(ctx, func(tx Tx) error {
		hold, err := s.ReleaseTx(ctx, tx, transferID)
		if err != nil {
			return err
		}
		out = hold
		return nil
	})
	return out, err
}

// ReleaseTx executes Release inside the caller's transaction.
func (s *Service) ReleaseTx(ctx context.Context, tx Tx, transferID uuid.UUID) (domain.Hold, error) {
	if transferID == uuid.Nil {
		return domain.Hold{}, domain.ErrInvalidOperation
	}
	hold, err := tx.LockHold(ctx, transferID)
	if err != nil {
		return domain.Hold{}, err
	}
	switch hold.Status {
	case domain.HoldStatusReleased:
		return hold, nil
	case domain.HoldStatusCaptured:
		return domain.Hold{}, domain.ErrHoldCaptured
	}
	accounts, err := tx.LockAccounts(ctx, []uuid.UUID{hold.AccountID})
	if err != nil {
		return domain.Hold{}, err
	}
	if len(accounts) != 1 {
		return domain.Hold{}, domain.ErrNotFound
	}
	if accounts[0].HeldAmount < hold.Total() {
		return domain.Hold{}, domain.ErrInsufficientFunds
	}
	if err := tx.ApplyBalance(ctx, hold.AccountID, 0, -hold.Total()); err != nil {
		return domain.Hold{}, err
	}
	if err := tx.SetHoldStatus(ctx, hold.ID, domain.HoldStatusReleased); err != nil {
		return domain.Hold{}, err
	}
	hold.Status = domain.HoldStatusReleased
	if err := (audit.Emitter{Producer: ledgerProducer}).Emit(ctx, tx, audit.Record{
		ActorType:    audit.ActorService,
		Action:       "ledger.release",
		ResourceType: "hold",
		ResourceID:   hold.ID.String(),
		Outcome:      audit.OutcomeSuccess,
		Metadata:     map[string]string{"transfer_id": transferID.String()},
	}); err != nil {
		return domain.Hold{}, err
	}
	return hold, nil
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
