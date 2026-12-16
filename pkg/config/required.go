package config

import "fmt"

// Required returns the variable or a fail-fast error naming the missing key.
func Required(key string) (string, error) {
	if s := v().GetString(key); s != "" {
		return s, nil
	}
	return "", fmt.Errorf("config: %s is required", key)
}
