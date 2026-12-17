package domain

import "errors"

var (
	ErrNotFound          = errors.New("ledger: not found")
	ErrConflict          = errors.New("ledger: concurrent operation")
	ErrInvalidOwner      = errors.New("ledger: owner is required")
	ErrInvalidOperation  = errors.New("ledger: operation id is required")
	ErrInvalidAmount     = errors.New("ledger: amount must be positive")
	ErrInvalidFee        = errors.New("ledger: fee must be non-negative and below the amount")
	ErrInvalidExpiry     = errors.New("ledger: hold expiry is out of range")
	ErrUnbalanced        = errors.New("ledger: transaction is not balanced")
	ErrCurrencyMismatch  = errors.New("ledger: currency mismatch")
	ErrSelfTransfer      = errors.New("ledger: sender and receiver are the same account")
	ErrAccountNotActive  = errors.New("ledger: account is not active")
	ErrUnauthorizedOwner = errors.New("ledger: sender account does not belong to owner")
	ErrInsufficientFunds = errors.New("ledger: insufficient available balance")
	ErrHoldNotFound      = errors.New("ledger: hold not found")
	ErrHoldReleased      = errors.New("ledger: hold already released")
	ErrHoldCaptured      = errors.New("ledger: hold already captured")
	ErrHoldExpired       = errors.New("ledger: hold expired")
	ErrInvalidCursor     = errors.New("ledger: invalid cursor")
	ErrInvalidPage       = errors.New("ledger: page limit must be within 1..200")
)
