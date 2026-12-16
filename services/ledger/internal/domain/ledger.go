package domain

import (
	"time"

	"github.com/google/uuid"
	"github.com/rohmantr/saga-pattern/pkg/money"
)

type Direction string

const (
	Debit  Direction = "DEBIT"
	Credit Direction = "CREDIT"
)

// EntryRole labels an entry for statement read models (TRD v2 8.1).
type EntryRole string

const (
	RolePrincipal EntryRole = "PRINCIPAL"
	RoleFee       EntryRole = "FEE"
	RoleTopup     EntryRole = "TOPUP"
	RoleReversal  EntryRole = "REVERSAL"
)

type TxKind string

const (
	KindTransfer TxKind = "TRANSFER"
	KindTopup    TxKind = "TOPUP"
	KindReversal TxKind = "REVERSAL"
	KindFee      TxKind = "FEE"
)

type Entry struct {
	ID            int64
	TransactionID uuid.UUID
	AccountID     uuid.UUID
	Direction     Direction
	Amount        money.Amount
	BalanceAfter  money.Amount
	Role          EntryRole
	CreatedAt     time.Time
}

type Transaction struct {
	ID         uuid.UUID
	TransferID uuid.UUID
	Kind       TxKind
	CreatedAt  time.Time
	Entries    []Entry
}
