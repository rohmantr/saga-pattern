package config

import (
	"errors"

	"github.com/rohmantr/saga-pattern/pkg/config"
	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
)

type Config struct {
	DatabaseURL        string
	MigrateDatabaseURL string // owner role for migrations; empty falls back to DatabaseURL (ADR-023)
	HTTPAddr           string
	AppEnv             string
	LogLevel           string
	EventBus           eventbus.Config
	Outbox             outbox.Config
}

func Load() (Config, error) {
	cfg := Config{
		DatabaseURL: config.String("DATABASE_URL", ""),
		HTTPAddr:    config.String("HTTP_ADDR", ":8083"),
		AppEnv:      config.String("APP_ENV", "dev"),
		LogLevel:    config.String("LOG_LEVEL", "info"),
	}
	if cfg.DatabaseURL == "" {
		return Config{}, errors.New("config: DATABASE_URL is required")
	}
	cfg.MigrateDatabaseURL = config.String("MIGRATE_DATABASE_URL", cfg.DatabaseURL)

	ebCfg, err := eventbus.LoadConfig()
	if err != nil {
		return Config{}, err
	}
	cfg.EventBus = ebCfg

	obCfg, err := outbox.LoadConfig()
	if err != nil {
		return Config{}, err
	}
	obCfg.Service = "risk-service"
	cfg.Outbox = obCfg
	return cfg, nil
}
