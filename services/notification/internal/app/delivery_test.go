package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/services/notification/internal/adapter/webhook"
	"github.com/rohmantr/saga-pattern/services/notification/internal/domain"
)

// A 2xx from the target moves the notification to SENT with one attempt.
func TestDeliverySendsWebhook(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.run(t, f.event(uuid.Must(uuid.NewV7()), eventbus.SubjectTransferCompleted, "transfer.completed", f.completed))

	type request struct {
		method, eventID, contentType string
		body                         []byte
	}
	captured := make(chan request, 1)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		captured <- request{r.Method, r.Header.Get("X-Event-Id"), r.Header.Get("Content-Type"), body}
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	sent, err := f.svc.RunDeliveryOnce(ctx, webhook.New(target.URL, slog.New(slog.NewJSONHandler(io.Discard, nil))), 10)
	if err != nil {
		t.Fatalf("delivery: %v", err)
	}
	if sent != 1 {
		t.Fatalf("delivered = %d, want 1", sent)
	}
	got := <-captured
	if got.method != http.MethodPost || got.eventID == "" || got.contentType != "application/json" {
		t.Errorf("request = %s %s %q, want POST with X-Event-Id and JSON", got.method, got.eventID, got.contentType)
	}
	var body struct {
		EventID           string `json:"event_id"`
		EventType         string `json:"event_type"`
		TransferID        string `json:"transfer_id"`
		Status            string `json:"status"`
		SenderAccountID   string `json:"sender_account_id"`
		ReceiverAccountID string `json:"receiver_account_id"`
		AmountMinor       int64  `json:"amount_minor"`
		Currency          string `json:"currency"`
		Reason            string `json:"reason"`
	}
	if err := json.Unmarshal(got.body, &body); err != nil {
		t.Fatalf("decode body %q: %v", got.body, err)
	}
	if body.EventType != "transfer.completed" || body.Status != "COMPLETED" || body.TransferID != f.transfer.String() {
		t.Errorf("body = %s/%s/%s, want transfer.completed/COMPLETED/%s", body.EventType, body.Status, body.TransferID, f.transfer)
	}
	if body.SenderAccountID != f.sender.String() || body.ReceiverAccountID != f.receiver.String() {
		t.Errorf("accounts = %s/%s, want %s/%s", body.SenderAccountID, body.ReceiverAccountID, f.sender, f.receiver)
	}
	if body.AmountMinor != 150_000 || body.Currency != "IDR" {
		t.Errorf("amount/currency = %d/%s, want 150000/IDR", body.AmountMinor, body.Currency)
	}
	if body.EventID != got.eventID {
		t.Errorf("body event_id = %q, want header %q", body.EventID, got.eventID)
	}
	if body.Reason != "" {
		t.Errorf("reason = %q, want empty for a completed transfer", body.Reason)
	}
	assertStatus(t, ctx, f, domain.StatusSent, 1, "")
	if n := notificationCount(t, "SENT"); n < 1 {
		t.Errorf("payflow_notifications_total{status=SENT} = %v, want >= 1", n)
	}
}

// Without a target the delivery is logged and still marked SENT.
func TestDeliveryLogModeMarksSent(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.run(t, f.event(uuid.Must(uuid.NewV7()), eventbus.SubjectTransferFailed, "transfer.failed", f.failed))

	var buf bytes.Buffer
	sender := webhook.New("", slog.New(slog.NewJSONHandler(&buf, nil)))
	sent, err := f.svc.RunDeliveryOnce(ctx, sender, 10)
	if err != nil {
		t.Fatalf("delivery: %v", err)
	}
	if sent != 1 {
		t.Fatalf("delivered = %d, want 1", sent)
	}
	if !strings.Contains(buf.String(), f.transfer.String()) {
		t.Errorf("log = %s, want the transfer id in a structured entry", buf.String())
	}
	assertStatus(t, ctx, f, domain.StatusSent, 1, "")
}

// A target that answers 5xx keeps the notification PENDING with the error kept.
func TestDeliveryFailureStaysPending(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.run(t, f.event(uuid.Must(uuid.NewV7()), eventbus.SubjectTransferCompleted, "transfer.completed", f.completed))

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer target.Close()

	sent, err := f.svc.RunDeliveryOnce(ctx, webhook.New(target.URL, slog.New(slog.NewJSONHandler(io.Discard, nil))), 10)
	if err != nil {
		t.Fatalf("delivery: %v", err)
	}
	if sent != 0 {
		t.Fatalf("delivered = %d, want 0", sent)
	}
	assertStatus(t, ctx, f, domain.StatusPending, 1, "500")
	if n := notificationCount(t, "PENDING"); n < 1 {
		t.Errorf("payflow_notifications_total{status=PENDING} = %v, want >= 1", n)
	}
}

func assertStatus(t *testing.T, ctx context.Context, f fixture, want domain.Status, wantAttempts int, wantErrorContains string) {
	t.Helper()
	var status, lastError string
	var attempts int64
	if err := f.pool.QueryRow(ctx, "SELECT status, attempts, last_error FROM notifications WHERE transfer_id = $1", f.transfer).
		Scan(&status, &attempts, &lastError); err != nil {
		t.Fatalf("notification row: %v", err)
	}
	if domain.Status(status) != want || int(attempts) != wantAttempts {
		t.Errorf("status/attempts = %s/%d, want %s/%d", status, attempts, want, wantAttempts)
	}
	if !strings.Contains(lastError, wantErrorContains) {
		t.Errorf("last_error = %q, want it to contain %q", lastError, wantErrorContains)
	}
}

func notificationCount(t *testing.T, status string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "payflow_notifications_total" {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "status" && l.GetValue() == status {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}
