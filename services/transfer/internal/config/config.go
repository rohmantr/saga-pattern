package config

import (
	"errors"
	"fmt"
	"time"

	"github.com/rohmantr/saga-pattern/pkg/config"
	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
)

const maxTransferDeadline = 10 * time.Minute

type Config struct {
	DatabaseURL                string
	HTTPAddr                   string
	AppEnv                     string
	LogLevel                   string
	TransferDeadline           time.Duration
	IdempotencyTTL             time.Duration
	IdempotencyCleanupInterval time.Duration
	EventBus                   eventbus.Config
	Outbox                     outbox.Config
	RiskStubEnabled            bool
}

func Load() (Config, error) {
	cfg := Config{
		DatabaseURL: config.String("DATABASE_URL", ""),
		HTTPAddr:    config.String("HTTP_ADDR", ":8082"),
		AppEnv:      config.String("APP_ENV", "dev"),
		LogLevel:    config.String("LOG_LEVEL", "info"),
	}
	if cfg.DatabaseURL == "" {
		return Config{}, errors.New("config: DATABASE_URL is required")
	}
	deadline, err := duration("TRANSFER_DEADLINE", "60s")
	if err != nil {
		return Config{}, err
	}
	if deadline > maxTransferDeadline {
		return Config{}, fmt.Errorf("config: TRANSFER_DEADLINE must be within (0, %s]", maxTransferDeadline)
	}
	cfg.TransferDeadline = deadline

	ttl, err := duration("IDEMPOTENCY_TTL", "24h")
	if err != nil {
		return Config{}, err
	}
	cfg.IdempotencyTTL = ttl

	interval, err := duration("IDEMPOTENCY_CLEANUP_INTERVAL", "10m")
	if err != nil {
		return Config{}, err
	}
	cfg.IdempotencyCleanupInterval = interval

	ebCfg, err := eventbus.LoadConfig()
	if err != nil {
		return Config{}, err
	}
	cfg.EventBus = ebCfg

	obCfg, err := outbox.LoadConfig()
	if err != nil {
		return Config{}, err
	}
	cfg.Outbox = obCfg

	stubDefault := cfg.AppEnv == "dev" || cfg.AppEnv == "stub"
	stubEnabled, err := config.Bool("RISK_STUB_ENABLED", stubDefault)
	if err != nil {
		return Config{}, err
	}
	if stubEnabled && !stubDefault {
		return Config{}, errors.New("config: RISK_STUB_ENABLED is only allowed when APP_ENV is dev or stub")
	}
	cfg.RiskStubEnabled = stubEnabled
	return cfg, nil
}

func duration(key, fallback string) (time.Duration, error) {
	d, err := time.ParseDuration(config.String(key, fallback))
	if err != nil {
		return 0, fmt.Errorf("config: %s: %w", key, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("config: %s must be > 0", key)
	}
	return d, nil
}
