package e2e_test

// E2E notification tests pin FR-NTF-01 and FR-NTF-02, TRD v1 §4.6.

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/reason"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
)

type hookRequest struct {
	eventID string
	body    []byte
}

type webhookHook struct {
	mu   sync.Mutex
	reqs []hookRequest
}

func newWebhook(t *testing.T) (*webhookHook, *httptest.Server) {
	t.Helper()
	h := &webhookHook{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		h.mu.Lock()
		h.reqs = append(h.reqs, hookRequest{eventID: r.Header.Get("X-Event-Id"), body: body})
		h.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(srv.Close)
	return h, srv
}

func (h *webhookHook) all() []hookRequest {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]hookRequest(nil), h.reqs...)
}

func waitPosts(t *testing.T, h *webhookHook, want int) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for len(h.all()) < want {
		if time.Now().After(deadline) {
			t.Fatalf("webhook posts = %d, want >= %d", len(h.all()), want)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// assertPostCount waits for the window to settle so a duplicate would show up.
func assertPostCount(t *testing.T, h *webhookHook, want int) {
	t.Helper()
	time.Sleep(500 * time.Millisecond)
	if got := len(h.all()); got != want {
		t.Fatalf("webhook posts = %d, want %d", got, want)
	}
}

type deliveryBody struct {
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

func decodeBody(t *testing.T, raw []byte) (deliveryBody, map[string]json.RawMessage) {
	t.Helper()
	var body deliveryBody
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("decode body %q: %v", raw, err)
	}
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(raw, &keys); err != nil {
		t.Fatalf("decode keys %q: %v", raw, err)
	}
	return body, keys
}

// One completed transfer yields exactly one webhook POST with the event payload.
func TestNotificationCompletedTransferOnePost(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	hook, target := newWebhook(t)
	ledgerPool, ledgerDSN := ledgerDB(t)
	_, transferDSN := transferDB(t)
	_, riskDSN := riskDB(t)
	_, notificationDSN := notificationDB(t)
	natsURL := testdb.NATS(t)
	senderID, receiverID, owner := seedLedger(t, ctx, ledgerPool, 100_000)

	startLedger(t, ctx, ledgerDSN, natsURL, nil)
	startRisk(t, ctx, riskDSN, natsURL, nil)
	transferAddr := startTransfer(t, ctx, transferDSN, natsURL, nil).addr
	notificationAddr := startNotification(t, ctx, notificationDSN, natsURL,
		map[string]string{"NOTIFICATION_WEBHOOK_URL": target.URL}).addr

	transferID := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "10000")
	waitTransferDetail(t, ctx, transferAddr, owner, transferID, "COMPLETED")

	waitPosts(t, hook, 1)
	assertPostCount(t, hook, 1)

	body, _ := decodeBody(t, hook.all()[0].body)
	if body.EventType != "transfer.completed" || body.Status != "COMPLETED" {
		t.Errorf("event_type/status = %s/%s, want transfer.completed/COMPLETED", body.EventType, body.Status)
	}
	if body.TransferID != transferID.String() {
		t.Errorf("transfer_id = %s, want %s", body.TransferID, transferID)
	}
	if body.SenderAccountID != senderID.String() || body.ReceiverAccountID != receiverID.String() {
		t.Errorf("accounts = %s/%s, want %s/%s", body.SenderAccountID, body.ReceiverAccountID, senderID, receiverID)
	}
	if body.AmountMinor != 10_000 {
		t.Errorf("amount_minor = %d, want 10000", body.AmountMinor)
	}
	if body.Currency != "IDR" {
		t.Errorf("currency = %q, want IDR", body.Currency)
	}
	if body.EventID == "" || body.EventID != hook.all()[0].eventID {
		t.Errorf("body event_id = %q, header = %q, want them equal and set", body.EventID, hook.all()[0].eventID)
	}
	if n := scrapeMetric(t, ctx, notificationAddr, "payflow_notifications_total"); n < 1 {
		t.Errorf("payflow_notifications_total = %v, want >= 1", n)
	}
}

// One failed transfer yields exactly one webhook POST carrying the reason.
func TestNotificationFailedTransferOnePost(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	hook, target := newWebhook(t)
	ledgerPool, ledgerDSN := ledgerDB(t)
	_, transferDSN := transferDB(t)
	_, riskDSN := riskDB(t)
	_, notificationDSN := notificationDB(t)
	natsURL := testdb.NATS(t)
	senderID, receiverID, owner := seedLedger(t, ctx, ledgerPool, 1_000)

	startLedger(t, ctx, ledgerDSN, natsURL, nil)
	startRisk(t, ctx, riskDSN, natsURL, nil)
	transferAddr := startTransfer(t, ctx, transferDSN, natsURL, nil).addr
	startNotification(t, ctx, notificationDSN, natsURL,
		map[string]string{"NOTIFICATION_WEBHOOK_URL": target.URL})

	transferID := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "5000")
	waitTransferDetail(t, ctx, transferAddr, owner, transferID, "FAILED")

	waitPosts(t, hook, 1)
	assertPostCount(t, hook, 1)

	body, _ := decodeBody(t, hook.all()[0].body)
	if body.EventType != "transfer.failed" || body.Status != "FAILED" {
		t.Errorf("event_type/status = %s/%s, want transfer.failed/FAILED", body.EventType, body.Status)
	}
	if body.TransferID != transferID.String() {
		t.Errorf("transfer_id = %s, want %s", body.TransferID, transferID)
	}
	if body.Reason != reason.InsufficientFunds {
		t.Errorf("reason = %q, want %s", body.Reason, reason.InsufficientFunds)
	}
	if body.SenderAccountID != senderID.String() || body.ReceiverAccountID != receiverID.String() {
		t.Errorf("accounts = %s/%s, want %s/%s", body.SenderAccountID, body.ReceiverAccountID, senderID, receiverID)
	}
	if body.AmountMinor != 5_000 {
		t.Errorf("amount_minor = %d, want 5000", body.AmountMinor)
	}
	if body.Currency != "IDR" {
		t.Errorf("currency = %q, want IDR", body.Currency)
	}
}

// The same event delivered twice yields one notification and one POST.
func TestNotificationDuplicateEventOnePost(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	hook, target := newWebhook(t)
	_, notificationDSN := notificationDB(t)
	natsURL := testdb.NATS(t)
	startNotification(t, ctx, notificationDSN, natsURL,
		map[string]string{"NOTIFICATION_WEBHOOK_URL": target.URL})

	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}

	transferID := uuid.Must(uuid.NewV7())
	eventID := uuid.Must(uuid.NewV7())
	_, raw, err := eventbus.NewEnvelope(eventID, "transfer.completed", 1, "transfer-service",
		transferID, transferID, "", "", &pb.TransferCompleted{
			TransferId:        transferID.String(),
			SenderAccountId:   uuid.Must(uuid.NewV7()).String(),
			ReceiverAccountId: uuid.Must(uuid.NewV7()).String(),
			AmountMinor:       150_000,
			Currency:          "IDR",
		})
	if err != nil {
		t.Fatalf("envelope: %v", err)
	}
	// Two JetStream messages carrying one event id: dedupe must come from the
	// consumer, not from the broker's message-id dedup.
	for range 2 {
		if err := eventbus.PublishRaw(ctx, js, eventbus.SubjectTransferCompleted, uuid.NewString(), raw, nil); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}

	waitPosts(t, hook, 1)
	assertPostCount(t, hook, 1)
	if body, _ := decodeBody(t, hook.all()[0].body); body.EventID != eventID.String() {
		t.Errorf("event_id = %s, want %s", body.EventID, eventID)
	}
}

// notificationd down does not affect the transfer; the notice is delivered
// after it comes back.
func TestNotificationDownTransferUnaffected(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	hook, target := newWebhook(t)
	ledgerPool, ledgerDSN := ledgerDB(t)
	_, transferDSN := transferDB(t)
	_, riskDSN := riskDB(t)
	_, notificationDSN := notificationDB(t)
	natsURL := testdb.NATS(t)
	senderID, receiverID, owner := seedLedger(t, ctx, ledgerPool, 100_000)

	startLedger(t, ctx, ledgerDSN, natsURL, nil)
	startRisk(t, ctx, riskDSN, natsURL, nil)
	transferAddr := startTransfer(t, ctx, transferDSN, natsURL, nil).addr
	np := startNotification(t, ctx, notificationDSN, natsURL,
		map[string]string{"NOTIFICATION_WEBHOOK_URL": target.URL})

	killProcessGroup(t, np.cmd)

	transferID := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "10000")
	detail := waitTransferDetail(t, ctx, transferAddr, owner, transferID, "COMPLETED")
	if detail.Status != "COMPLETED" {
		t.Fatalf("final status = %s, want COMPLETED with notificationd down", detail.Status)
	}
	wantBalance(t, ctx, ledgerPool, senderID, 90_000)
	if got := len(hook.all()); got != 0 {
		t.Fatalf("webhook posts while notificationd is down = %d, want 0", got)
	}

	np.restart(t, ctx)
	waitPosts(t, hook, 1)
	assertPostCount(t, hook, 1)
	if body, _ := decodeBody(t, hook.all()[0].body); body.TransferID != transferID.String() {
		t.Errorf("transfer_id = %s, want %s", body.TransferID, transferID)
	}
}

// A target that fails transiently recovers on its own: the retry worker sends
// the same notification again and it ends SENT without operator action.
func TestNotificationTransientFailureRecovers(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	var hits int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if atomic.AddInt32(&hits, 1) == 1 {
			http.Error(w, "boom", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(target.Close)

	pool, notificationDSN := notificationDB(t)
	natsURL := testdb.NATS(t)
	startNotification(t, ctx, notificationDSN, natsURL,
		map[string]string{"NOTIFICATION_WEBHOOK_URL": target.URL})

	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}

	transferID := uuid.Must(uuid.NewV7())
	eventID := uuid.Must(uuid.NewV7())
	_, raw, err := eventbus.NewEnvelope(eventID, "transfer.completed", 1, "transfer-service",
		transferID, transferID, "", "", &pb.TransferCompleted{
			TransferId:        transferID.String(),
			SenderAccountId:   uuid.Must(uuid.NewV7()).String(),
			ReceiverAccountId: uuid.Must(uuid.NewV7()).String(),
			AmountMinor:       150_000,
			Currency:          "IDR",
		})
	if err != nil {
		t.Fatalf("envelope: %v", err)
	}
	if err := eventbus.PublishRaw(ctx, js, eventbus.SubjectTransferCompleted, uuid.NewString(), raw, nil); err != nil {
		t.Fatalf("publish: %v", err)
	}

	var status string
	var attempts int64
	deadline := time.Now().Add(30 * time.Second)
	for {
		if err := pool.QueryRow(ctx, "SELECT status, attempts FROM notifications WHERE transfer_id = $1", transferID).
			Scan(&status, &attempts); err != nil {
			t.Fatalf("notification row: %v", err)
		}
		if status == "SENT" {
			break
		}
		if status == "FAILED" {
			t.Fatalf("status = FAILED after %d attempts, want a retry to reach SENT", attempts)
		}
		if time.Now().After(deadline) {
			t.Fatalf("status = %s after %d attempts, want SENT", status, attempts)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if attempts != 2 {
		t.Errorf("attempts = %d, want 2", attempts)
	}
	if got := atomic.LoadInt32(&hits); got != 2 {
		t.Errorf("target attempts = %d, want 2", got)
	}
}
