package domain

// SagaEvent identifies an incoming saga trigger for a transfer.
type SagaEvent string

const (
	EventRiskApproved           SagaEvent = "risk.approved"
	EventRiskRejected           SagaEvent = "risk.rejected"
	EventLedgerFundsHeld        SagaEvent = "ledger.funds.held"
	EventLedgerHoldFailed       SagaEvent = "ledger.hold.failed"
	EventLedgerTransferCaptured SagaEvent = "ledger.transfer.captured"
	EventLedgerCaptureFailed    SagaEvent = "ledger.capture.failed"
	EventTimeout                SagaEvent = "timeout"
)

// SagaCommand identifies an outbox command emitted by a state transition.
type SagaCommand string

const (
	CmdHoldRequested     SagaCommand = "ledger.hold.requested"
	CmdCaptureRequested  SagaCommand = "ledger.capture.requested"
	CmdReleaseRequested  SagaCommand = "ledger.release.requested"
	CmdTransferCompleted SagaCommand = "transfer.completed"
	CmdTransferFailed    SagaCommand = "transfer.failed"
)

// TransitionResult is the pure outcome of applying a SagaEvent to a Status.
type TransitionResult struct {
	NextStatus    Status
	FailureReason string
	Commands      []SagaCommand
	Stale         bool
}

// Transition evaluates the transfer saga state machine (TRD v1 §11.3).
// Events arriving in terminal or mismatched states return Stale=true.
func Transition(current Status, ev SagaEvent, reason string) TransitionResult {
	switch current {
	case StatusPending:
		switch ev {
		case EventRiskApproved:
			return TransitionResult{
				NextStatus: StatusRiskApproved,
				Commands:   []SagaCommand{CmdHoldRequested},
			}
		case EventRiskRejected:
			return TransitionResult{
				NextStatus:    StatusFailed,
				FailureReason: reasonOr(reason, "RISK_REJECTED"),
				Commands:      []SagaCommand{CmdTransferFailed},
			}
		case EventTimeout:
			return TransitionResult{
				NextStatus:    StatusFailed,
				FailureReason: "TIMEOUT",
				Commands:      []SagaCommand{CmdReleaseRequested, CmdTransferFailed},
			}
		}
	case StatusRiskApproved:
		switch ev {
		case EventLedgerFundsHeld:
			return TransitionResult{
				NextStatus: StatusFundsHeld,
				Commands:   []SagaCommand{CmdCaptureRequested},
			}
		case EventLedgerHoldFailed:
			return TransitionResult{
				NextStatus:    StatusFailed,
				FailureReason: reasonOr(reason, "HOLD_FAILED"),
				Commands:      []SagaCommand{CmdTransferFailed},
			}
		case EventTimeout:
			return TransitionResult{
				NextStatus:    StatusFailed,
				FailureReason: "TIMEOUT",
				Commands:      []SagaCommand{CmdReleaseRequested, CmdTransferFailed},
			}
		}
	case StatusFundsHeld:
		switch ev {
		case EventLedgerTransferCaptured:
			return TransitionResult{
				NextStatus: StatusCompleted,
				Commands:   []SagaCommand{CmdTransferCompleted},
			}
		case EventLedgerCaptureFailed:
			return TransitionResult{
				NextStatus:    StatusFailed,
				FailureReason: reasonOr(reason, "CAPTURE_FAILED"),
				Commands:      []SagaCommand{CmdReleaseRequested, CmdTransferFailed},
			}
		case EventTimeout:
			return TransitionResult{
				NextStatus:    StatusFailed,
				FailureReason: "TIMEOUT",
				Commands:      []SagaCommand{CmdReleaseRequested, CmdTransferFailed},
			}
		}
	}
	return TransitionResult{Stale: true}
}

func reasonOr(reason, fallback string) string {
	if reason != "" {
		return reason
	}
	return fallback
}
