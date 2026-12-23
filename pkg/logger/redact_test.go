package logger

import (
	"log/slog"
	"strings"
	"testing"

	"bytes"
)

// Redacted wraps a sensitive value so slog never prints it.
type Redacted string

func (Redacted) LogValue() slog.Value { return slog.StringValue("[REDACTED]") }

func TestRedacted(t *testing.T) {
	var buf bytes.Buffer
	l, err := New(&buf, "info")
	if err != nil {
		t.Fatal(err)
	}
	l.Info("login", "user", "alice", "password", Redacted("hunter2"))

	out := buf.String()
	if strings.Contains(out, "hunter2") {
		t.Fatalf("sensitive value leaked: %s", out)
	}
	if !strings.Contains(out, "[REDACTED]") {
		t.Fatalf("redaction marker missing: %s", out)
	}
}
