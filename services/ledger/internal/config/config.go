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
	DatabaseURL    string
	HTTPAddr       string
	AppEnv         string
	LogLevel       string
	HoldTTL        time.Duration
	ExpiryInterval time.Duration
	ExpiryBatch    int
	EventBus       eventbus.Config
	Outbox         outbox.Config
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
	cfg.Outbox = obCfg
	return cfg, nil
}
