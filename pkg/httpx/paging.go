package httpx

import (
	"encoding/base64"
	"errors"
	"strconv"
)

const (
	DefaultPageLimit = 50
	MaxPageLimit     = 200
)

var (
	ErrInvalidLimit  = errors.New("httpx: limit must be within 1..200")
	ErrInvalidCursor = errors.New("httpx: cursor is not a valid key")
)

// Limit parses ?limit=; empty means DefaultPageLimit.
func Limit(raw string) (int, error) {
	if raw == "" {
		return DefaultPageLimit, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > MaxPageLimit {
		return 0, ErrInvalidLimit
	}
	return n, nil
}

func EncodeCursor(id int64) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(id, 10)))
}

// DecodeCursor parses ?cursor=; empty means "start from the newest row".
func DecodeCursor(raw string) (*int64, error) {
	if raw == "" {
		return nil, nil
	}
	decoded, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return nil, ErrInvalidCursor
	}
	id, err := strconv.ParseInt(string(decoded), 10, 64)
	if err != nil || id <= 0 {
		return nil, ErrInvalidCursor
	}
	return &id, nil
}
