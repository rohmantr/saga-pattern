package domain

import (
	"time"

	"github.com/google/uuid"
)

// IdempotencyRecord is one client key's stored outcome. A nil ResponseStatus
// means the key exists without a committed response (guard-only state).
type IdempotencyRecord struct {
	UserID         uuid.UUID
	Key            string
	RequestHash    []byte
	ResponseStatus *int
	ResponseBody   []byte
	TransferID     *uuid.UUID
	CreatedAt      time.Time
	ExpiresAt      time.Time
}
