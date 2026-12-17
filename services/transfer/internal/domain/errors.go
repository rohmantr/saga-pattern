package domain

import "errors"

var (
	ErrNotFound             = errors.New("transfer: not found")
	ErrInvalidUser          = errors.New("transfer: user is required")
	ErrInvalidAccount       = errors.New("transfer: sender and receiver accounts are required")
	ErrSameAccount          = errors.New("transfer: sender and receiver accounts are the same")
	ErrInvalidAmount        = errors.New("transfer: amount must be positive")
	ErrUnsupportedCurrency  = errors.New("transfer: currency is not supported")
	ErrInvalidPage          = errors.New("transfer: page limit must be within 1..200")
	ErrIdempotencyKeyReused = errors.New("transfer: idempotency key reused with another payload")
	ErrRequestInProgress    = errors.New("transfer: idempotency key is recorded without a response")
	ErrVersionConflict      = errors.New("transfer: concurrent status update")
)
