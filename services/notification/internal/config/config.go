package config

import (
	"errors"
	"time"

	"github.com/rohmantr/saga-pattern/pkg/config"
	"github.com/rohmantr/saga-pattern/pkg/eventbus"
)

type Config struct {
	DatabaseURL        string
	MigrateDatabaseURL string // owner role for migrations; empty falls back to DatabaseURL (ADR-023)
	HTTPAddr           string
	AppEnv             string
	LogLevel           string
	WebhookURL         string
	ScanInterval       time.Duration
	ScanBatch          int
	EventBus           eventbus.Config
}

func Load() (Config, error) {
	cfg := Config{
		DatabaseURL: config.String("DATABASE_URL", ""),
		HTTPAddr:    config.String("HTTP_ADDR", ":8084"),
		AppEnv:      config.String("APP_ENV", "dev"),
		LogLevel:    config.String("LOG_LEVEL", "info"),
		WebhookURL:  config.String("NOTIFICATION_WEBHOOK_URL", ""),
	}
	if cfg.DatabaseURL == "" {
		return Config{}, errors.New("config: DATABASE_URL is required")
	}
	cfg.MigrateDatabaseURL = config.String("MIGRATE_DATABASE_URL", cfg.DatabaseURL)
	var err error
	if cfg.ScanInterval, err = config.PositiveDuration("NOTIFICATION_SCAN_INTERVAL", 5*time.Second); err != nil {
		return Config{}, err
	}
	if cfg.ScanBatch, err = config.Int("NOTIFICATION_SCAN_BATCH", 100); err != nil {
		return Config{}, err
	}
	if cfg.ScanBatch <= 0 {
		return Config{}, errors.New("config: NOTIFICATION_SCAN_BATCH must be > 0")
	}
	ebCfg, err := eventbus.LoadConfig()
	if err != nil {
		return Config{}, err
	}
	cfg.EventBus = ebCfg
	return cfg, nil
}
