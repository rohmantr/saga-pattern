package errorsx

import (
	"errors"
	"net/http"
	"testing"
)

func TestTypedError(t *testing.T) {
	base := errors.New("boom")
	err := Wrap("account_not_found", http.StatusNotFound, "account not found", base)

	if !errors.Is(err, base) {
		t.Fatal("wrapped error does not unwrap to base")
	}
	if got := Code(err); got != "account_not_found" {
		t.Fatalf("Code = %q, want account_not_found", got)
	}
	if got := Status(err); got != http.StatusNotFound {
		t.Fatalf("Status = %d, want 404", got)
	}
	if got := err.Error(); got != "account not found" {
		t.Fatalf("Error = %q, want account not found", got)
	}
}

func TestFallback(t *testing.T) {
	plain := errors.New("boom")
	if got := Code(plain); got != "internal" {
		t.Fatalf("Code = %q, want internal", got)
	}
	if got := Status(plain); got != 500 {
		t.Fatalf("Status = %d, want 500", got)
	}
	if e, ok := From(plain); ok || e != nil {
		t.Fatal("From(plain) should report no typed error")
	}
}

func TestFormattedError(t *testing.T) {
	err := Wrap("invalid_input", http.StatusBadRequest, "", errors.New("missing amount"))
	if got := err.Error(); got != "missing amount" {
		t.Fatalf("Error = %q, want underlying message", got)
	}
}
