package config_test

import (
	"testing"
	"time"

	"github.com/rohmantr/saga-pattern/services/transfer/internal/config"
)

func TestLoadDefaults(t *testing.T) {
	// Clear ambient process env so host configuration cannot mask defaults.
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/transfer")
	t.Setenv("HTTP_ADDR", "")
	t.Setenv("APP_ENV", "")
	t.Setenv("LOG_LEVEL", "")
	t.Setenv("TRANSFER_DEADLINE", "")
	t.Setenv("IDEMPOTENCY_TTL", "")
	t.Setenv("IDEMPOTENCY_CLEANUP_INTERVAL", "")
	t.Setenv("NATS_URL", "")
	t.Setenv("OUTBOX_POLL_INTERVAL", "")
	t.Setenv("OUTBOX_BATCH_SIZE", "")
	t.Setenv("JETSTREAM_MAX_DELIVER", "")
	t.Setenv("JETSTREAM_ACK_WAIT", "")
	t.Setenv("JETSTREAM_MAX_ACK_PENDING", "")
	t.Setenv("JETSTREAM_DEDUP_WINDOW", "")
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.HTTPAddr != ":8082" || cfg.AppEnv != "dev" || cfg.LogLevel != "info" {
		t.Errorf("defaults = %q/%q/%q", cfg.HTTPAddr, cfg.AppEnv, cfg.LogLevel)
	}
	if cfg.TransferDeadline != 60*time.Second {
		t.Errorf("deadline = %s, want 60s", cfg.TransferDeadline)
	}
	if cfg.IdempotencyTTL != 24*time.Hour {
		t.Errorf("ttl = %s, want 24h", cfg.IdempotencyTTL)
	}
	if cfg.IdempotencyCleanupInterval != 10*time.Minute {
		t.Errorf("cleanup interval = %s, want 10m", cfg.IdempotencyCleanupInterval)
	}
	if cfg.Outbox.PollInterval != 100*time.Millisecond || cfg.Outbox.BatchSize != 100 {
		t.Errorf("outbox defaults = %+v", cfg.Outbox)
	}
}

func TestLoadIdempotencyConfigValidation(t *testing.T) {
	cases := []struct {
		ttl, interval string
		wantErr       bool
	}{
		{"", "", false},
		{"48h", "5m", false},
		{"0s", "10m", true},
		{"-1h", "10m", true},
		{"junk", "10m", true},
		{"24h", "0s", true},
		{"24h", "-10m", true},
		{"24h", "soon", true},
	}
	for _, tt := range cases {
		t.Setenv("DATABASE_URL", "postgres://localhost:5432/transfer")
		t.Setenv("HTTP_ADDR", "")
		t.Setenv("APP_ENV", "")
		t.Setenv("LOG_LEVEL", "")
		t.Setenv("TRANSFER_DEADLINE", "")
		t.Setenv("IDEMPOTENCY_TTL", tt.ttl)
		t.Setenv("IDEMPOTENCY_CLEANUP_INTERVAL", tt.interval)
		cfg, err := config.Load()
		if (err != nil) != tt.wantErr {
			t.Errorf("IDEMPOTENCY_TTL=%q interval=%q err = %v, wantErr = %v", tt.ttl, tt.interval, err, tt.wantErr)
			continue
		}
		if tt.ttl == "48h" && cfg.IdempotencyTTL != 48*time.Hour {
			t.Errorf("ttl = %s, want 48h", cfg.IdempotencyTTL)
		}
		if tt.interval == "5m" && cfg.IdempotencyCleanupInterval != 5*time.Minute {
			t.Errorf("cleanup interval = %s, want 5m", cfg.IdempotencyCleanupInterval)
		}
	}
}

func TestLoadRejectsMissingDatabaseURL(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	if _, err := config.Load(); err == nil {
		t.Fatal("missing DATABASE_URL must fail")
	}
}

func TestLoadDeadlineValidation(t *testing.T) {
	cases := []struct {
		value   string
		wantErr bool
	}{
		{"", false},
		{"90s", false},
		{"10m", false},
		{"0s", true},
		{"-5s", true},
		{"10m1s", true},
		{"soon", true},
	}
	for _, tt := range cases {
		t.Setenv("DATABASE_URL", "postgres://localhost:5432/transfer")
		t.Setenv("HTTP_ADDR", "")
		t.Setenv("APP_ENV", "")
		t.Setenv("LOG_LEVEL", "")
		t.Setenv("TRANSFER_DEADLINE", tt.value)
		t.Setenv("IDEMPOTENCY_TTL", "")
		t.Setenv("IDEMPOTENCY_CLEANUP_INTERVAL", "")
		cfg, err := config.Load()
		if (err != nil) != tt.wantErr {
			t.Errorf("TRANSFER_DEADLINE=%q err = %v, wantErr = %v", tt.value, err, tt.wantErr)
			continue
		}
		if tt.value == "90s" && cfg.TransferDeadline != 90*time.Second {
			t.Errorf("deadline = %s, want 90s", cfg.TransferDeadline)
		}
	}
}

func TestLoadMigrateDatabaseURL(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://svc@localhost:5432/transfer")
	t.Setenv("MIGRATE_DATABASE_URL", "")
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.MigrateDatabaseURL != cfg.DatabaseURL {
		t.Errorf("empty MIGRATE_DATABASE_URL = %q, want fallback to DATABASE_URL %q", cfg.MigrateDatabaseURL, cfg.DatabaseURL)
	}

	t.Setenv("MIGRATE_DATABASE_URL", "postgres://owner@localhost:5432/transfer")
	cfg, err = config.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.MigrateDatabaseURL != "postgres://owner@localhost:5432/transfer" {
		t.Errorf("migrate url = %q", cfg.MigrateDatabaseURL)
	}
	if cfg.DatabaseURL != "postgres://svc@localhost:5432/transfer" {
		t.Errorf("runtime url must stay the service role: %q", cfg.DatabaseURL)
	}
}
