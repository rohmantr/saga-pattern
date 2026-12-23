package config_test

import (
	"testing"

	"github.com/rohmantr/saga-pattern/services/notification/internal/config"
)

func TestLoadMigrateDatabaseURLFallback(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://notification_svc@localhost:5432/notification")
	t.Setenv("MIGRATE_DATABASE_URL", "")
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.MigrateDatabaseURL != cfg.DatabaseURL {
		t.Errorf("migrate url = %q, want fallback %q", cfg.MigrateDatabaseURL, cfg.DatabaseURL)
	}
	t.Setenv("MIGRATE_DATABASE_URL", "postgres://bendahara@localhost:5432/notification")
	cfg, err = config.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.MigrateDatabaseURL != "postgres://bendahara@localhost:5432/notification" {
		t.Errorf("migrate url = %q", cfg.MigrateDatabaseURL)
	}
}
