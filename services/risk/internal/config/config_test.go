package config_test

import (
	"testing"

	"github.com/rohmantr/saga-pattern/services/risk/internal/config"
)

func TestLoadMigrateDatabaseURLFallback(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://risk_svc@localhost:5432/risk")
	t.Setenv("MIGRATE_DATABASE_URL", "")
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.MigrateDatabaseURL != cfg.DatabaseURL {
		t.Errorf("migrate url = %q, want fallback %q", cfg.MigrateDatabaseURL, cfg.DatabaseURL)
	}
	t.Setenv("MIGRATE_DATABASE_URL", "postgres://bendahara@localhost:5432/risk")
	cfg, err = config.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.MigrateDatabaseURL != "postgres://bendahara@localhost:5432/risk" {
		t.Errorf("migrate url = %q", cfg.MigrateDatabaseURL)
	}
}
