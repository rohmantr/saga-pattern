package app

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/audit"
	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
)

type postLine struct {
	accountID uuid.UUID
	direction domain.Direction
	amount    money.Amount
	role      domain.EntryRole
}

// TopUp is idempotent per operation id (FR-TOP-02): BANK_CLEARING DEBIT, wallet CREDIT.
func (s *Service) TopUp(ctx context.Context, operationID, accountID uuid.UUID, amount money.Amount) (domain.Transaction, error) {
	if operationID == uuid.Nil {
		return domain.Transaction{}, domain.ErrInvalidOperation
	}
	if amount <= 0 {
		return domain.Transaction{}, domain.ErrInvalidAmount
	}
	var out domain.Transaction
	for attempt := 1; attempt <= 2; attempt++ {
		err := s.store.RunTx(ctx, func(tx Tx) error {
			existing, err := tx.TransactionByTransfer(ctx, operationID, domain.KindTopup)
			if err == nil {
				out = existing
				return nil
			}
			if !errors.Is(err, domain.ErrNotFound) {
				return err
			}
			out, err = postTransaction(ctx, tx, operationID, domain.KindTopup, []postLine{
				{accountID: domain.BankClearingID, direction: domain.Debit, amount: amount, role: domain.RoleTopup},
				{accountID: accountID, direction: domain.Credit, amount: amount, role: domain.RoleTopup},
			}, nil)
			if err != nil {
				return err
			}
			return (audit.Emitter{Producer: ledgerProducer}).Emit(ctx, tx, audit.Record{
				ActorType:    audit.ActorService,
				Action:       "ledger.topup",
				ResourceType: "account",
				ResourceID:   accountID.String(),
				Outcome:      audit.OutcomeSuccess,
				Metadata:     map[string]string{"operation_id": operationID.String()},
			})
		})
		if err == nil {
			return out, nil
		}
		if !errors.Is(err, domain.ErrConflict) {
			return domain.Transaction{}, err
		}
	}
	return domain.Transaction{}, domain.ErrConflict
}

// postTransaction locks every account in id order, validates, and writes one
// balanced transaction in the caller's Tx. heldDeltas adjust withheld funds in
// the same account update that moves the balance.
func postTransaction(ctx context.Context, tx Tx, transferID uuid.UUID, kind domain.TxKind, lines []postLine, heldDeltas map[uuid.UUID]money.Amount) (domain.Transaction, error) {
	ids := make([]uuid.UUID, 0, len(lines))
	seen := make(map[uuid.UUID]bool, len(lines))
	for _, l := range lines {
		if l.amount <= 0 {
			return domain.Transaction{}, domain.ErrInvalidAmount
		}
		if !seen[l.accountID] {
			seen[l.accountID] = true
			ids = append(ids, l.accountID)
		}
	}

	locked, err := tx.LockAccounts(ctx, ids)
	if err != nil {
		return domain.Transaction{}, err
	}
	if len(locked) != len(ids) {
		return domain.Transaction{}, domain.ErrNotFound
	}
	accounts := make(map[uuid.UUID]domain.Account, len(locked))
	for _, a := range locked {
		accounts[a.ID] = a
	}

	after := make(map[uuid.UUID]money.Amount, len(locked))
	deltas := make(map[uuid.UUID]money.Amount, len(locked))
	var net money.Amount
	for _, l := range lines {
		acc := accounts[l.accountID]
		if acc.Currency != domain.CurrencyIDR {
			return domain.Transaction{}, domain.ErrCurrencyMismatch
		}
		if !acc.Active() {
			return domain.Transaction{}, domain.ErrAccountNotActive
		}
		current, ok := after[l.accountID]
		if !ok {
			current = acc.Balance
		}
		var next money.Amount
		switch l.direction {
		case domain.Debit:
			next = current - l.amount
			net -= l.amount
			deltas[l.accountID] -= l.amount
		case domain.Credit:
			next = current + l.amount
			net += l.amount
			deltas[l.accountID] += l.amount
		default:
			return domain.Transaction{}, domain.ErrInvalidAmount
		}
		if acc.Type == domain.AccountTypeUser && next < 0 {
			return domain.Transaction{}, domain.ErrInsufficientFunds
		}
		after[l.accountID] = next
	}
	if net != 0 {
		return domain.Transaction{}, domain.ErrUnbalanced
	}

	id, err := domain.NewID()
	if err != nil {
		return domain.Transaction{}, err
	}
	created, err := tx.InsertTransaction(ctx, domain.Transaction{ID: id, TransferID: transferID, Kind: kind})
	if err != nil {
		return domain.Transaction{}, err
	}
	for _, l := range lines {
		entry := domain.Entry{
			TransactionID: id,
			AccountID:     l.accountID,
			Direction:     l.direction,
			Amount:        l.amount,
			BalanceAfter:  after[l.accountID],
			Role:          l.role,
		}
		if err := tx.InsertEntry(ctx, entry); err != nil {
			return domain.Transaction{}, err
		}
		created.Entries = append(created.Entries, entry)
	}
	for accountID, delta := range deltas {
		if err := tx.ApplyBalance(ctx, accountID, delta, heldDeltas[accountID]); err != nil {
			return domain.Transaction{}, err
		}
	}
	return created, nil
}
