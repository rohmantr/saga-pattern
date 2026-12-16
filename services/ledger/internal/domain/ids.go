package domain

import "github.com/google/uuid"

// Fixed UUIDv7 identities for seeded system accounts; migrations seed the same values.
var (
	BankClearingID = uuid.MustParse("0193c000-0000-7000-8000-000000000001")
	FeeRevenueID   = uuid.MustParse("0193c000-0000-7000-8000-000000000002")
	SuspenseID     = uuid.MustParse("0193c000-0000-7000-8000-000000000003")
)

func NewID() (uuid.UUID, error) { return uuid.NewV7() }
