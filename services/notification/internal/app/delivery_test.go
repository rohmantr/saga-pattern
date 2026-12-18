package app_test

// Delivery tests pin FR-NTF-01 (notifikasi transfer) and FR-NTF-02 (idempoten
// dengan retry backoff), TRD v1 §4.6.

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/services/notification/internal/adapter/webhook"
	"github.com/rohmantr/saga-pattern/services/notification/internal/app"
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

// A transient failure is retried after the backoff delay and the target sees
// the same event once more; the second 2xx ends the retries.
func TestDeliveryRetriesTransientFailureThenSends(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.run(t, f.event(uuid.Must(uuid.NewV7()), eventbus.SubjectTransferCompleted, "transfer.completed", f.completed))

	var attempts int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if atomic.AddInt32(&attempts, 1) == 1 {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	sender := webhook.New(target.URL, slog.New(slog.NewJSONHandler(io.Discard, nil)))

	sent, err := f.svc.RunDeliveryOnce(ctx, sender, 10)
	if err != nil {
		t.Fatalf("first delivery: %v", err)
	}
	if sent != 0 {
		t.Fatalf("delivered = %d, want 0", sent)
	}
	assertStatus(t, ctx, f, domain.StatusPending, 1, "500")
	if got := dueIn(t, ctx, f); got < 500*time.Millisecond || got > 2*time.Second {
		t.Errorf("next attempt in %s, want about 1s", got)
	}

	// Still backing off: a sweep right away must not hit the target again.
	if sent, err = f.svc.RunDeliveryOnce(ctx, sender, 10); err != nil || sent != 0 {
		t.Fatalf("backoff sweep = %d, %v; want 0, nil", sent, err)
	}
	if got := atomic.LoadInt32(&attempts); got != 1 {
		t.Fatalf("target attempts = %d, want 1 before the backoff elapses", got)
	}

	makeDue(t, ctx, f)
	if sent, err = f.svc.RunDeliveryOnce(ctx, sender, 10); err != nil || sent != 1 {
		t.Fatalf("retry sweep = %d, %v; want 1, nil", sent, err)
	}
	assertStatus(t, ctx, f, domain.StatusSent, 2, "")
	if sent, err = f.svc.RunDeliveryOnce(ctx, sender, 10); err != nil || sent != 0 {
		t.Fatalf("post-sent sweep = %d, %v; want 0, nil", sent, err)
	}
	if got := atomic.LoadInt32(&attempts); got != 2 {
		t.Errorf("target attempts = %d, want exactly 2", got)
	}
}

// Retryable failures are rescheduled on the fixed schedule; the sixth failed
// attempt is terminal.
func TestDeliveryBackoffScheduleThenFailed(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.run(t, f.event(uuid.Must(uuid.NewV7()), eventbus.SubjectTransferCompleted, "transfer.completed", f.completed))

	var attempts int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&attempts, 1)
		http.Error(w, "boom", http.StatusServiceUnavailable)
	}))
	defer target.Close()
	sender := webhook.New(target.URL, slog.New(slog.NewJSONHandler(io.Discard, nil)))

	schedule := []time.Duration{time.Second, 5 * time.Second, 30 * time.Second, 2 * time.Minute, 5 * time.Minute}
	for i, want := range schedule {
		if sent, err := f.svc.RunDeliveryOnce(ctx, sender, 10); err != nil || sent != 0 {
			t.Fatalf("attempt %d = %d, %v; want 0, nil", i+1, sent, err)
		}
		assertStatus(t, ctx, f, domain.StatusPending, i+1, "503")
		if got := dueIn(t, ctx, f); got < want-2*time.Second || got > want+3*time.Second {
			t.Errorf("next attempt in %s after failure %d, want about %s", got, i+1, want)
		}
		makeDue(t, ctx, f)
	}

	// The sixth failed attempt is permanent: no further retry is scheduled.
	if sent, err := f.svc.RunDeliveryOnce(ctx, sender, 10); err != nil || sent != 0 {
		t.Fatalf("sixth attempt = %d, %v; want 0, nil", sent, err)
	}
	assertStatus(t, ctx, f, domain.StatusFailed, 6, "503")
	if sent, err := f.svc.RunDeliveryOnce(ctx, sender, 10); err != nil || sent != 0 {
		t.Fatalf("sweep after exhaustion = %d, %v; want 0, nil", sent, err)
	}
	if got := atomic.LoadInt32(&attempts); got != 6 {
		t.Errorf("target attempts = %d, want exactly 6", got)
	}
}

// A 4xx other than 408/429 is the target refusing the payload: FAILED at once.
func TestDeliveryPermanentFailureMarksFailed(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.run(t, f.event(uuid.Must(uuid.NewV7()), eventbus.SubjectTransferCompleted, "transfer.completed", f.completed))

	var attempts int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&attempts, 1)
		http.Error(w, "no such endpoint", http.StatusBadRequest)
	}))
	defer target.Close()
	sender := webhook.New(target.URL, slog.New(slog.NewJSONHandler(io.Discard, nil)))

	if sent, err := f.svc.RunDeliveryOnce(ctx, sender, 10); err != nil || sent != 0 {
		t.Fatalf("delivery = %d, %v; want 0, nil", sent, err)
	}
	assertStatus(t, ctx, f, domain.StatusFailed, 1, "400")
	makeDue(t, ctx, f)
	if sent, err := f.svc.RunDeliveryOnce(ctx, sender, 10); err != nil || sent != 0 {
		t.Fatalf("sweep after permanent failure = %d, %v; want 0, nil", sent, err)
	}
	if got := atomic.LoadInt32(&attempts); got != 1 {
		t.Errorf("target attempts = %d, want exactly 1", got)
	}
}

// Status classification: 5xx, 408 and 429 retry; other 4xx are permanent.
func TestDeliveryClassifiesStatus(t *testing.T) {
	cases := []struct {
		status int
		want   domain.Status
	}{
		{http.StatusInternalServerError, domain.StatusPending},
		{http.StatusBadGateway, domain.StatusPending},
		{http.StatusRequestTimeout, domain.StatusPending},
		{http.StatusTooManyRequests, domain.StatusPending},
		{http.StatusNotFound, domain.StatusFailed},
		{http.StatusUnprocessableEntity, domain.StatusFailed},
		{http.StatusUnauthorized, domain.StatusFailed},
	}
	for _, tc := range cases {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			ctx := context.Background()
			f := newFixture(t)
			f.run(t, f.event(uuid.Must(uuid.NewV7()), eventbus.SubjectTransferCompleted, "transfer.completed", f.completed))
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
			}))
			defer target.Close()
			sender := webhook.New(target.URL, slog.New(slog.NewJSONHandler(io.Discard, nil)))
			if _, err := f.svc.RunDeliveryOnce(ctx, sender, 10); err != nil {
				t.Fatalf("delivery: %v", err)
			}
			assertStatus(t, ctx, f, tc.want, 1, "")
		})
	}
}

// A target that cannot be reached is a retryable network failure.
func TestDeliveryNetworkErrorIsRetryable(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.run(t, f.event(uuid.Must(uuid.NewV7()), eventbus.SubjectTransferCompleted, "transfer.completed", f.completed))

	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := target.URL
	target.Close()

	sender := webhook.New(url, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if sent, err := f.svc.RunDeliveryOnce(ctx, sender, 10); err != nil || sent != 0 {
		t.Fatalf("delivery = %d, %v; want 0, nil", sent, err)
	}
	assertStatus(t, ctx, f, domain.StatusPending, 1, "webhook: post")
}

// A target that does not answer within the per-attempt timeout is retryable.
func TestDeliveryTimeoutIsRetryable(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the per-attempt timeout")
	}
	ctx := context.Background()
	f := newFixture(t)
	f.run(t, f.event(uuid.Must(uuid.NewV7()), eventbus.SubjectTransferCompleted, "transfer.completed", f.completed))

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(6 * time.Second)
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	sender := webhook.New(target.URL, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	start := time.Now()
	if sent, err := f.svc.RunDeliveryOnce(ctx, sender, 10); err != nil || sent != 0 {
		t.Fatalf("delivery = %d, %v; want 0, nil", sent, err)
	}
	if elapsed := time.Since(start); elapsed > 5500*time.Millisecond {
		t.Errorf("attempt took %s, want it bounded by the 5s timeout", elapsed)
	}
	assertStatus(t, ctx, f, domain.StatusPending, 1, "deadline exceeded")
}

func dueIn(t *testing.T, ctx context.Context, f fixture) time.Duration {
	t.Helper()
	var next time.Time
	if err := f.pool.QueryRow(ctx, "SELECT next_attempt_at FROM notifications WHERE transfer_id = $1", f.transfer).
		Scan(&next); err != nil {
		t.Fatalf("next_attempt_at: %v", err)
	}
	return time.Until(next)
}

func makeDue(t *testing.T, ctx context.Context, f fixture) {
	t.Helper()
	if _, err := f.pool.Exec(ctx, "UPDATE notifications SET next_attempt_at = now() - interval '1 second' WHERE transfer_id = $1", f.transfer); err != nil {
		t.Fatalf("make due: %v", err)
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

func notificationCount(t *testing.T, status string) int {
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
					return int(m.GetCounter().GetValue())
				}
			}
		}
	}
	return 0
}

// BND-023: after five consecutive failures the target is left alone and the
// held notifications are deferred without spending an attempt.
func TestDeliveryBreakerDefersWhenTargetKeepsFailing(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	for range 6 {
		f.run(t, f.event(uuid.Must(uuid.NewV7()), eventbus.SubjectTransferCompleted, "transfer.completed", f.completed))
	}

	var posts int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&posts, 1)
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer target.Close()

	svc := app.New(f.store, 30*time.Second)
	sent, err := svc.RunDeliveryOnce(ctx, webhook.New(target.URL, slog.New(slog.NewJSONHandler(io.Discard, nil))), 10)
	if err != nil {
		t.Fatalf("delivery: %v", err)
	}
	if sent != 0 {
		t.Errorf("delivered = %d, want 0", sent)
	}
	if got := atomic.LoadInt32(&posts); got != 5 {
		t.Fatalf("target posts = %d, want 5: the breaker opens on the fifth failure", got)
	}

	var pending, untouched int
	if err := f.pool.QueryRow(ctx,
		"SELECT count(*) FILTER (WHERE status = 'PENDING'), count(*) FILTER (WHERE attempts = 0) FROM notifications").
		Scan(&pending, &untouched); err != nil {
		t.Fatalf("count notifications: %v", err)
	}
	if pending != 6 || untouched != 1 {
		t.Errorf("pending/untouched = %d/%d, want 6/1", pending, untouched)
	}

	var next time.Time
	if err := f.pool.QueryRow(ctx, "SELECT next_attempt_at FROM notifications WHERE attempts = 0").Scan(&next); err != nil {
		t.Fatalf("next_attempt_at: %v", err)
	}
	if wait := time.Until(next); wait < 25*time.Second {
		t.Errorf("deferred notification waits %s, want about the 30s cooldown", wait)
	}
}
