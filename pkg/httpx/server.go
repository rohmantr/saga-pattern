package httpx

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Documented defaults for a public service: bounded header read, bounded body
// read/write, and idle keep-alive.
const (
	DefaultReadHeaderTimeout = 5 * time.Second
	DefaultReadTimeout       = 30 * time.Second
	DefaultWriteTimeout      = 30 * time.Second
	DefaultIdleTimeout       = 120 * time.Second
)

// NewServer returns an http.Server for handler with the baseline timeouts.
func NewServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: DefaultReadHeaderTimeout,
		ReadTimeout:       DefaultReadTimeout,
		WriteTimeout:      DefaultWriteTimeout,
		IdleTimeout:       DefaultIdleTimeout,
	}
}

// SecurityHeaders sets the baseline response headers on every response.
func SecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cache-Control", "no-store")
		h.Set("X-Frame-Options", "DENY")
		next.ServeHTTP(w, r)
	})
}

// DecodeJSON errors; handlers map them to 400 at the boundary.
var (
	ErrDecodeEmpty        = errors.New("httpx: empty body")
	ErrDecodeTooLarge     = errors.New("httpx: body too large")
	ErrDecodeUnknownField = errors.New("httpx: unknown field")
	ErrDecodeTrailing     = errors.New("httpx: trailing data")
	ErrDecodeInvalid      = errors.New("httpx: invalid json")
)

// DecodeJSON decodes exactly one JSON object into dst: bounded by maxBytes,
// unknown fields rejected, and trailing values or garbage rejected.
func DecodeJSON(w http.ResponseWriter, r *http.Request, dst any, maxBytes int64) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		switch {
		case errors.Is(err, io.EOF):
			return ErrDecodeEmpty
		case errors.As(err, &maxErr):
			return ErrDecodeTooLarge
		case strings.Contains(err.Error(), "unknown field"):
			return fmt.Errorf("%w: %w", ErrDecodeUnknownField, err)
		default:
			return fmt.Errorf("%w: %w", ErrDecodeInvalid, err)
		}
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return ErrDecodeTrailing
	}
	return nil
}
