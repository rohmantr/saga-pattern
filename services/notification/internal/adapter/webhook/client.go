package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/services/notification/internal/domain"
)

// MaxBody is how much of a non-2xx response is kept for last_error.
const MaxBody = 512

// Sender posts one notification to the configured webhook target. Without a
// URL it records a structured log instead and reports success, so local and
// e2e environments run without an external target.
type Sender struct {
	url    string
	client *http.Client
	log    *slog.Logger
}

func New(url string, log *slog.Logger) *Sender {
	return &Sender{
		url:    url,
		client: &http.Client{Timeout: 5 * time.Second},
		log:    log,
	}
}

type payload struct {
	EventID           string `json:"event_id"`
	EventType         string `json:"event_type"`
	TransferID        string `json:"transfer_id"`
	Status            string `json:"status"`
	SenderAccountID   string `json:"sender_account_id"`
	ReceiverAccountID string `json:"receiver_account_id"`
	AmountMinor       int64  `json:"amount_minor"`
	Currency          string `json:"currency"`
	Reason            string `json:"reason,omitempty"`
}

func newPayload(n domain.Notification) payload {
	p := payload{
		EventID:     n.EventID.String(),
		EventType:   n.EventType,
		TransferID:  n.TransferID.String(),
		Status:      n.Outcome(),
		AmountMinor: int64(n.Amount),
		Currency:    n.Currency,
		Reason:      n.Reason,
	}
	if n.SenderAccountID != uuid.Nil {
		p.SenderAccountID = n.SenderAccountID.String()
	}
	if n.ReceiverAccountID != uuid.Nil {
		p.ReceiverAccountID = n.ReceiverAccountID.String()
	}
	return p
}

// Send returns nil when the target accepted the notification (2xx) or when no
// target is configured; any other outcome is an error for the retry path.
func (s *Sender) Send(ctx context.Context, n domain.Notification) error {
	body, err := json.Marshal(newPayload(n))
	if err != nil {
		return &domain.DeliveryError{Err: fmt.Errorf("webhook: encode %s: %w", n.EventID, err)}
	}
	if s.url == "" {
		s.log.Info("notification logged: no webhook target",
			"event_id", n.EventID, "event_type", n.EventType, "transfer_id", n.TransferID,
			"status", n.Outcome(), "payload", string(body))
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("webhook: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Event-Id", n.EventID.String())
	res, err := s.client.Do(req)
	if err != nil {
		return &domain.DeliveryError{Err: fmt.Errorf("webhook: post: %w", err)}
	}
	defer func() { _ = res.Body.Close() }()
	snippet, _ := io.ReadAll(io.LimitReader(res.Body, MaxBody))
	if res.StatusCode >= 200 && res.StatusCode <= 299 {
		return nil
	}
	return &domain.DeliveryError{
		StatusCode: res.StatusCode,
		Err:        fmt.Errorf("webhook: target returned %d: %s", res.StatusCode, bytes.TrimSpace(snippet)),
	}
}
