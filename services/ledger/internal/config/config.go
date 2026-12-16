package config

import (
	"errors"
	"fmt"
	"time"

	"github.com/rohmantr/saga-pattern/pkg/config"
)

const maxHoldTTL = 10 * time.Minute

type Config struct {
	DatabaseURL string
	HTTPAddr    string
	AppEnv      string
	LogLevel    string
	HoldTTL     time.Duration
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
	return cfg, nil
}
