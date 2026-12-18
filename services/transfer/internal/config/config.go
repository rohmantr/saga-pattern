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
	TimeoutScanInterval        time.Duration
	TimeoutScanBatch           int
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
	deadline, err := config.PositiveDuration("TRANSFER_DEADLINE", 60*time.Second)
	if err != nil {
		return Config{}, err
	}
	if deadline > maxTransferDeadline {
		return Config{}, fmt.Errorf("config: TRANSFER_DEADLINE must be within (0, %s]", maxTransferDeadline)
	}
	cfg.TransferDeadline = deadline

	ttl, err := config.PositiveDuration("IDEMPOTENCY_TTL", 24*time.Hour)
	if err != nil {
		return Config{}, err
	}
	cfg.IdempotencyTTL = ttl

	interval, err := config.PositiveDuration("IDEMPOTENCY_CLEANUP_INTERVAL", 10*time.Minute)
	if err != nil {
		return Config{}, err
	}
	cfg.IdempotencyCleanupInterval = interval

	timeoutInterval, err := config.PositiveDuration("TIMEOUT_SCAN_INTERVAL", 5*time.Second)
	if err != nil {
		return Config{}, err
	}
	cfg.TimeoutScanInterval = timeoutInterval

	timeoutBatch, err := config.Int("TIMEOUT_SCAN_BATCH", 100)
	if err != nil {
		return Config{}, err
	}
	if timeoutBatch <= 0 {
		return Config{}, errors.New("config: TIMEOUT_SCAN_BATCH must be > 0")
	}
	cfg.TimeoutScanBatch = timeoutBatch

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
