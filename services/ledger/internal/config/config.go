package config

import (
	"errors"
	"fmt"
	"time"

	"github.com/rohmantr/saga-pattern/pkg/config"
	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
)

const maxHoldTTL = 10 * time.Minute

type Config struct {
	DatabaseURL string
	// MigrateDatabaseURL runs migrations as the owner; runtime uses DatabaseURL.
	// Empty falls back to DatabaseURL (ADR-023).
	MigrateDatabaseURL string
	HTTPAddr           string
	AppEnv             string
	LogLevel           string
	HoldTTL            time.Duration
	ExpiryInterval     time.Duration
	ExpiryBatch        int
	EventBus           eventbus.Config
	Outbox             outbox.Config

	// TransferDatabaseURL enables reconciliation; empty disables the job.
	TransferDatabaseURL string
	ReconcileInterval   time.Duration
	ReconcileFullHour   int
	ReconcileFullMinute int
}

func Load() (Config, error) {
	cfg := Config{
		DatabaseURL: config.String("DATABASE_URL", ""),
		HTTPAddr:    config.String("HTTP_ADDR", ":8081"),
		AppEnv:      config.String("APP_ENV", "dev"),
		LogLevel:    config.String("LOG_LEVEL", "info"),
	}
	if cfg.DatabaseURL == "" {
		return Config{}, errors.New("config: DATABASE_URL is required")
	}
	cfg.MigrateDatabaseURL = config.String("MIGRATE_DATABASE_URL", cfg.DatabaseURL)
	ttl, err := time.ParseDuration(config.String("HOLD_TTL", "120s"))
	if err != nil {
		return Config{}, fmt.Errorf("config: HOLD_TTL: %w", err)
	}
	if ttl <= 0 || ttl > maxHoldTTL {
		return Config{}, fmt.Errorf("config: HOLD_TTL must be within (0, %s]", maxHoldTTL)
	}
	cfg.HoldTTL = ttl

	expiryInterval, err := config.PositiveDuration("HOLD_EXPIRY_SCAN_INTERVAL", 5*time.Second)
	if err != nil {
		return Config{}, err
	}
	cfg.ExpiryInterval = expiryInterval

	expiryBatch, err := config.Int("HOLD_EXPIRY_SCAN_BATCH", 100)
	if err != nil {
		return Config{}, err
	}
	if expiryBatch <= 0 {
		return Config{}, errors.New("config: HOLD_EXPIRY_SCAN_BATCH must be > 0")
	}
	cfg.ExpiryBatch = expiryBatch

	ebCfg, err := eventbus.LoadConfig()
	if err != nil {
		return Config{}, err
	}
	cfg.EventBus = ebCfg

	obCfg, err := outbox.LoadConfig()
	if err != nil {
		return Config{}, err
	}
	obCfg.Service = "ledger-service"
	cfg.Outbox = obCfg

	// Reconciliation is opt-in: without a transfer DB it stays off and readiness
	// stays green (ADR-022).
	cfg.TransferDatabaseURL = config.String("TRANSFER_DATABASE_URL", "")
	reconInterval, err := config.PositiveDuration("RECONCILE_INTERVAL", 5*time.Minute)
	if err != nil {
		return Config{}, err
	}
	cfg.ReconcileInterval = reconInterval
	if cfg.ReconcileFullHour, err = config.Int("RECONCILE_FULL_HOUR", 2); err != nil {
		return Config{}, err
	}
	if cfg.ReconcileFullHour < 0 || cfg.ReconcileFullHour > 23 {
		return Config{}, errors.New("config: RECONCILE_FULL_HOUR must be within [0, 23]")
	}
	if cfg.ReconcileFullMinute, err = config.Int("RECONCILE_FULL_MINUTE", 0); err != nil {
		return Config{}, err
	}
	if cfg.ReconcileFullMinute < 0 || cfg.ReconcileFullMinute > 59 {
		return Config{}, errors.New("config: RECONCILE_FULL_MINUTE must be within [0, 59]")
	}
	return cfg, nil
}
