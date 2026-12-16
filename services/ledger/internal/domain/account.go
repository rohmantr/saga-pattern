package domain

import (
	"time"

	"github.com/google/uuid"
	"github.com/rohmantr/saga-pattern/pkg/money"
)

type AccountType string

const (
	AccountTypeUser         AccountType = "USER"
	AccountTypeBankClearing AccountType = "BANK_CLEARING"
	AccountTypeFeeRevenue   AccountType = "FEE_REVENUE"
	AccountTypeSuspense     AccountType = "SUSPENSE"
)

type AccountStatus string

const (
	AccountStatusActive AccountStatus = "ACTIVE"
	AccountStatusFrozen AccountStatus = "FROZEN"
	AccountStatusClosed AccountStatus = "CLOSED"
)

type Currency string

const CurrencyIDR Currency = "IDR"

type Account struct {
	ID         uuid.UUID
	OwnerID    uuid.UUID
	Type       AccountType
	Currency   Currency
	Status     AccountStatus
	Balance    money.Amount
	HeldAmount money.Amount
	Version    int64
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// Available is balance minus held; held never exceeds balance (chk_user_non_negative).
func (a Account) Available() money.Amount { return a.Balance - a.HeldAmount }

func (a Account) Active() bool { return a.Status == AccountStatusActive }
