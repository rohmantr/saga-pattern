package config

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/spf13/viper"
)

// env resolves configuration from the environment only (12-factor).
var (
	once sync.Once
	env  *viper.Viper
)

func v() *viper.Viper {
	once.Do(func() {
		env = viper.New()
		env.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
		env.AutomaticEnv()
	})
	return env
}

func String(key, fallback string) string {
	if s := v().GetString(key); s != "" {
		return s
	}
	return fallback
}

func Int(key string, fallback int) (int, error) {
	raw := v().GetString(key)
	if raw == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("config: %s: %w", key, err)
	}
	return n, nil
}

func Bool(key string, fallback bool) (bool, error) {
	raw := v().GetString(key)
	if raw == "" {
		return fallback, nil
	}
	b, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("config: %s: %w", key, err)
	}
	return b, nil
}

func Duration(key string, fallback time.Duration) (time.Duration, error) {
	raw := v().GetString(key)
	if raw == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("config: %s: %w", key, err)
	}
	return d, nil
}

func PositiveDuration(key string, fallback time.Duration) (time.Duration, error) {
	d, err := Duration(key, fallback)
	if err != nil {
		return 0, err
	}
	if d <= 0 {
		return 0, fmt.Errorf("config: %s must be > 0", key)
	}
	return d, nil
}
