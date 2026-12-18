package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/reason"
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
			if !row.Enabled {
				break
			}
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
		_, err := parseDailyLimit(raw)
		return err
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

func parseDailyLimit(raw []byte) (dailyLimitParams, error) {
	var p dailyLimitParams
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
	maxPerTx   *money.Amount
	dailyLimit *money.Amount
	velocity   *velocityParams
}

func loadRules(rows []domain.RiskRule) ruleSet {
	var rs ruleSet
	for _, row := range rows {
		if !row.Enabled {
			continue
		}
		switch row.Code {
		case codeMaxPerTx:
			if p, err := parseMaxPerTx(row.Params); err == nil {
				amount := money.Amount(p.AmountMinor)
				rs.maxPerTx = &amount
			}
		case codeDailyLimit:
			if p, err := parseDailyLimit(row.Params); err == nil {
				amount := money.Amount(p.AmountMinor)
				rs.dailyLimit = &amount
			}
		case codeVelocity:
			var p velocityParams
			if err := json.Unmarshal(row.Params, &p); err == nil && p.WindowSeconds > 0 && p.MaxCount > 0 {
				rs.velocity = &p
			}
		}
	}
	return rs
}

// breached returns the codes of every active rule the transfer exceeds, in
// priority order (MAX_PER_TX, then DAILY_LIMIT, then VELOCITY).
func (rs ruleSet) breached(amount, spentToday money.Amount, recentCount int64) []string {
	var hit []string
	if rs.maxPerTx != nil && amount > *rs.maxPerTx {
		hit = append(hit, codeMaxPerTx)
	}
	if total, err := spentToday.Add(amount); err == nil && rs.dailyLimit != nil && total > *rs.dailyLimit {
		hit = append(hit, codeDailyLimit)
	}
	if rs.velocity != nil && recentCount >= rs.velocity.MaxCount {
		hit = append(hit, codeVelocity)
	}
	return hit
}

// reasonFor maps the first breached code, already in priority order, to its
// canonical reason.
func reasonFor(rulesHit []string) string {
	for _, code := range rulesHit {
		switch code {
		case codeMaxPerTx:
			return reason.MaxPerTxExceeded
		case codeDailyLimit:
			return reason.DailyLimitExceeded
		case codeVelocity:
			return reason.VelocityExceeded
		}
	}
	return ""
}
