package domain_test

import (
	"testing"

	"github.com/rohmantr/saga-pattern/services/transfer/internal/domain"
)

func TestTransitionTable(t *testing.T) {
	cases := []struct {
		name     string
		from     domain.Status
		event    domain.SagaEvent
		reason   string
		want     domain.Status
		failure  string
		commands []domain.SagaCommand
		stale    bool
	}{
		{
			name: "pending risk approved", from: domain.StatusPending, event: domain.EventRiskApproved,
			want: domain.StatusRiskApproved, commands: []domain.SagaCommand{domain.CmdHoldRequested},
		},
		{
			name: "pending risk rejected", from: domain.StatusPending, event: domain.EventRiskRejected, reason: "FRAUD",
			want: domain.StatusFailed, failure: "FRAUD", commands: []domain.SagaCommand{domain.CmdTransferFailed},
		},
		{
			name: "pending timeout", from: domain.StatusPending, event: domain.EventTimeout,
			want: domain.StatusFailed, failure: "TIMEOUT",
			commands: []domain.SagaCommand{domain.CmdReleaseRequested, domain.CmdTransferFailed},
		},
		{
			name: "risk approved funds held", from: domain.StatusRiskApproved, event: domain.EventLedgerFundsHeld,
			want: domain.StatusFundsHeld, commands: []domain.SagaCommand{domain.CmdCaptureRequested},
		},
		{
			name: "risk approved hold failed", from: domain.StatusRiskApproved, event: domain.EventLedgerHoldFailed, reason: "INSUFFICIENT_FUNDS",
			want: domain.StatusFailed, failure: "INSUFFICIENT_FUNDS", commands: []domain.SagaCommand{domain.CmdTransferFailed},
		},
		{
			name: "risk approved timeout", from: domain.StatusRiskApproved, event: domain.EventTimeout,
			want: domain.StatusFailed, failure: "TIMEOUT",
			commands: []domain.SagaCommand{domain.CmdReleaseRequested, domain.CmdTransferFailed},
		},
		{
			name: "funds held captured", from: domain.StatusFundsHeld, event: domain.EventLedgerTransferCaptured,
			want: domain.StatusCompleted, commands: []domain.SagaCommand{domain.CmdTransferCompleted},
		},
		{
			name: "funds held capture failed", from: domain.StatusFundsHeld, event: domain.EventLedgerCaptureFailed, reason: "HOLD_EXPIRED",
			want: domain.StatusFailed, failure: "HOLD_EXPIRED",
			commands: []domain.SagaCommand{domain.CmdReleaseRequested, domain.CmdTransferFailed},
		},
		{
			name: "funds held timeout", from: domain.StatusFundsHeld, event: domain.EventTimeout,
			want: domain.StatusFailed, failure: "TIMEOUT",
			commands: []domain.SagaCommand{domain.CmdReleaseRequested, domain.CmdTransferFailed},
		},
		{name: "completed ignores any event", from: domain.StatusCompleted, event: domain.EventRiskApproved, stale: true},
		{name: "failed ignores any event", from: domain.StatusFailed, event: domain.EventLedgerFundsHeld, stale: true},
		{name: "pending ignores captured", from: domain.StatusPending, event: domain.EventLedgerTransferCaptured, stale: true},
		{name: "risk approved ignores approved again", from: domain.StatusRiskApproved, event: domain.EventRiskApproved, stale: true},
		{name: "funds held ignores funds held again", from: domain.StatusFundsHeld, event: domain.EventLedgerFundsHeld, stale: true},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			got := domain.Transition(tt.from, tt.event, tt.reason)
			if got.Stale != tt.stale {
				t.Fatalf("stale = %v, want %v", got.Stale, tt.stale)
			}
			if tt.stale {
				return
			}
			if got.NextStatus != tt.want {
				t.Errorf("next status = %s, want %s", got.NextStatus, tt.want)
			}
			if got.FailureReason != tt.failure {
				t.Errorf("failure reason = %q, want %q", got.FailureReason, tt.failure)
			}
			if len(got.Commands) != len(tt.commands) {
				t.Fatalf("commands = %v, want %v", got.Commands, tt.commands)
			}
			for i := range tt.commands {
				if got.Commands[i] != tt.commands[i] {
					t.Errorf("command %d = %s, want %s", i, got.Commands[i], tt.commands[i])
				}
			}
		})
	}
}
