package httpx_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rohmantr/saga-pattern/pkg/httpx"
)

func TestWriteProblem(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/accounts", nil)
	req.Header.Set(httpx.RequestIDHeader, "trace-123")

	httpx.RequestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpx.WriteProblem(w, r, http.StatusBadRequest, "VALIDATION_ERROR", "amount must be positive")
	})).ServeHTTP(rec, req)

	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json", got)
	}
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}

	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode problem: %v (%s)", err, rec.Body.String())
	}
	want := map[string]any{
		"type":     "https://saga-pattern.local/errors/VALIDATION_ERROR",
		"title":    "Bad Request",
		"status":   float64(400),
		"code":     "VALIDATION_ERROR",
		"detail":   "amount must be positive",
		"trace_id": "trace-123",
	}
	for key, value := range want {
		if body[key] != value {
			t.Errorf("%s = %v, want %v", key, body[key], value)
		}
	}
	if len(body) != len(want) {
		t.Errorf("body keys = %v, want exactly %v", body, want)
	}
}
