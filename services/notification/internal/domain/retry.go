package domain

import "errors"

// DeliveryError is a failed webhook delivery with the HTTP status that caused
// it; StatusCode 0 means the request never got an answer (network or timeout).
type DeliveryError struct {
	StatusCode int
	Err        error
}

func (e *DeliveryError) Error() string { return e.Err.Error() }

func (e *DeliveryError) Unwrap() error { return e.Err }

// Retryable reports whether a delivery error deserves another attempt: 5xx,
// 408, 429, timeouts and network errors are transient, any other 4xx is the
// target refusing the payload for good.
func Retryable(err error) bool {
	if err == nil {
		return false
	}
	var deliveryErr *DeliveryError
	if !errors.As(err, &deliveryErr) {
		return true
	}
	switch {
	case deliveryErr.StatusCode == 0:
		return true
	case deliveryErr.StatusCode == 408 || deliveryErr.StatusCode == 429:
		return true
	case deliveryErr.StatusCode >= 500 && deliveryErr.StatusCode <= 599:
		return true
	default:
		return false
	}
}
