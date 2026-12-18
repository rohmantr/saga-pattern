package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/rohmantr/saga-pattern/services/risk/internal/domain"
)

const (
	codeMaxPerTx   = "MAX_PER_TX"
	codeDailyLimit = "DAILY_LIMIT"
	codeVelocity   = "VELOCITY"
)

// requiredRules must all exist with valid params for riskd to start; each is
// re-read from risk_rules on every decision, never cached.
var requiredRules = []string{codeMaxPerTx, codeDailyLimit, codeVelocity}

type maxPerTxParams struct {
	AmountMinor int64 `json:"amount_minor"`
}

type dailyLimitParams struct {
	AmountMinor int64 `json:"amount_minor"`
}

type velocityParams struct {
	WindowSeconds int64 `json:"window_seconds"`
	MaxCount      int64 `json:"max_count"`
}

// RuleLister reads risk_rules without a transaction, used at startup.
type RuleLister interface {
	ListRules(ctx context.Context) ([]domain.RiskRule, error)
}

// ValidateSeed fails startup when the seed is incomplete or an enabled rule's
// params are invalid.
func ValidateSeed(ctx context.Context, lister RuleLister) error {
	rows, err := lister.ListRules(ctx)
	if err != nil {
		return fmt.Errorf("risk: read risk_rules: %w", err)
	}
	for _, code := range requiredRules {
		found := false
		for _, row := range rows {
			if row.Code != code {
				continue
			}
			found = true
			if err := validateParams(code, row.Params); err != nil {
				return fmt.Errorf("risk: rule %q: %w", code, err)
			}
		}
		if !found {
			return fmt.Errorf("risk: seed incomplete: rule %q missing", code)
		}
	}
	return nil
}

func validateParams(code string, raw []byte) error {
	switch code {
	case codeMaxPerTx:
		_, err := parseMaxPerTx(raw)
		return err
	case codeDailyLimit:
		var p dailyLimitParams
		if err := json.Unmarshal(raw, &p); err != nil {
			return err
		}
		if p.AmountMinor <= 0 {
			return errors.New("params.amount_minor must be > 0")
		}
		return nil
	case codeVelocity:
		var p velocityParams
		if err := json.Unmarshal(raw, &p); err != nil {
			return err
		}
		if p.WindowSeconds <= 0 || p.MaxCount <= 0 {
			return errors.New("params.window_seconds and params.max_count must be > 0")
		}
		return nil
	}
	return nil
}

func parseMaxPerTx(raw []byte) (maxPerTxParams, error) {
	var p maxPerTxParams
	if err := json.Unmarshal(raw, &p); err != nil {
		return p, err
	}
	if p.AmountMinor <= 0 {
		return p, errors.New("params.amount_minor must be > 0")
	}
	return p, nil
}

// ruleSet holds the enabled rules with valid params; disabled or invalid rows
// are skipped so a bad row degrades to "rule off", never to a bad decision.
type ruleSet struct {
	maxPerTx *maxPerTxParams
}

func loadRules(rows []domain.RiskRule) ruleSet {
	var rs ruleSet
	for _, row := range rows {
		if !row.Enabled || row.Code != codeMaxPerTx {
			continue
		}
		if p, err := parseMaxPerTx(row.Params); err == nil {
			rs.maxPerTx = &p
		}
	}
	return rs
}

// breached returns the codes of every active rule the amount exceeds, in
// evaluation order (MAX_PER_TX first).
func (rs ruleSet) breached(amount int64) []string {
	if rs.maxPerTx != nil && amount > rs.maxPerTx.AmountMinor {
		return []string{codeMaxPerTx}
	}
	return nil
}
