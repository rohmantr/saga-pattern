package config

import "testing"

func TestNestedKeyMapsToEnv(t *testing.T) {
	t.Setenv("DB_HOST", "localhost")
	if got := String("db.host", "fallback"); got != "localhost" {
		t.Fatalf("got %q, want localhost", got)
	}
}
