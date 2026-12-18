// Package reason holds the canonical failure reasons; they are persisted and sent
// on failure events, so they are part of the wire contract.
package reason

const (
	Timeout            = "TIMEOUT"
	RiskRejected       = "RISK_REJECTED"
	InsufficientFunds  = "INSUFFICIENT_FUNDS"
	AccountNotActive   = "ACCOUNT_NOT_ACTIVE"
	AccountNotFound    = "ACCOUNT_NOT_FOUND"
	AccountNotOwned    = "ACCOUNT_NOT_OWNED"
	CurrencyMismatch   = "CURRENCY_MISMATCH"
	SameAccount        = "SAME_ACCOUNT"
	ValidationError    = "VALIDATION_ERROR"
	HoldExpired        = "HOLD_EXPIRED"
	HoldReleased       = "HOLD_RELEASED"
	HoldNotFound       = "HOLD_NOT_FOUND"
	MaxPerTxExceeded   = "MAX_PER_TX_EXCEEDED"
	DailyLimitExceeded = "DAILY_LIMIT_EXCEEDED"
	VelocityExceeded   = "VELOCITY_EXCEEDED"
)
