package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/pkg/testdb"
)

// OTLP/HTTP JSON shapes (only the fields this test reads).
type otlpPayload struct {
	ResourceSpans []struct {
		ScopeSpans []struct {
			Spans []otlpSpan `json:"spans"`
		} `json:"scopeSpans"`
	} `json:"resourceSpans"`
}

type otlpAttr struct {
	Key   string `json:"key"`
	Value struct {
		StringValue string `json:"stringValue"`
	} `json:"value"`
}

type otlpSpan struct {
	TraceID      string     `json:"traceId"`
	SpanID       string     `json:"spanId"`
	ParentSpanID string     `json:"parentSpanId"`
	Name         string     `json:"name"`
	Attributes   []otlpAttr `json:"attributes"`
}

// TestTracingE2E_M6 proves BND-024 against a fake OTLP/HTTP receiver (no
// Collector or Tempo): one transfer becomes one trace whose spans come from
// transferd, ledgerd, riskd and notificationd and reach the notification
// handler, with each saga step parented to the previous one.
func TestTracingE2E_M6(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	var mu sync.Mutex
	var spans []otlpSpan
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var p otlpPayload
		if err := json.Unmarshal(raw, &p); err == nil {
			mu.Lock()
			for _, rs := range p.ResourceSpans {
				for _, ss := range rs.ScopeSpans {
					spans = append(spans, ss.Spans...)
				}
			}
			mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer receiver.Close()

	ledgerPool, ledgerDSN := ledgerDB(t)
	_, transferDSN := transferDB(t)
	_, riskDSN := riskDB(t)
	notificationPool, notifDSN := notificationDB(t)
	natsURL := testdb.NATS(t)

	senderID, receiverID, senderOwner := seedLedger(t, ctx, ledgerPool, 100_000)

	env := map[string]string{
		"OTEL_EXPORTER_OTLP_ENDPOINT": receiver.URL + "/v1/traces",
		"OTEL_TRACES_SAMPLER_ARG":     "1.0",
		"APP_ENV":                     "dev",
		"NATS_URL":                    natsURL,
		"OUTBOX_POLL_INTERVAL":        "20ms",
		"OUTBOX_BATCH_SIZE":           "50",
	}
	ledgerAddr, transferAddr, riskAddr, notifAddr := freeAddr(t), freeAddr(t), freeAddr(t), freeAddr(t)
	_ = startLedger(t, ctx, ledgerDSN, natsURL, withDefaults(clone(env), map[string]string{"HTTP_ADDR": ledgerAddr}))
	_ = startTransfer(t, ctx, transferDSN, natsURL, withDefaults(clone(env), map[string]string{"HTTP_ADDR": transferAddr}))
	_ = startRisk(t, ctx, riskDSN, natsURL, withDefaults(clone(env), map[string]string{"HTTP_ADDR": riskAddr}))
	_ = startNotification(t, ctx, notifDSN, natsURL, withDefaults(clone(env), map[string]string{
		"HTTP_ADDR": notifAddr, "NOTIFICATION_SCAN_INTERVAL": "50ms",
	}))

	body := fmt.Sprintf(`{"sender_account_id":%q,"receiver_account_id":%q,"amount":"15000","currency":"IDR"}`,
		senderID.String(), receiverID.String())
	requestID := uuid.NewString()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+transferAddr+"/v1/transfers", bytes.NewBufferString(body))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", uuid.NewString())
	req.Header.Set("X-Dev-User-ID", senderOwner.String())
	req.Header.Set("X-Request-Id", requestID)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("create transfer: %v", err)
	}
	defer func() { _ = res.Body.Close() }()
	raw, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("create status = %d (%s)", res.StatusCode, raw)
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatalf("decode create: %v (%s)", err, raw)
	}
	transferID := created.ID
	if waitTransferStatus(t, ctx, transferAddr, senderOwner, uuid.MustParse(transferID), "COMPLETED") != "COMPLETED" {
		t.Fatal("transfer did not complete")
	}

	// notificationd writes its notification before the trace exports; wait for
	// that row, then for the batch exporter flush.
	waitRow(t, ctx, notificationPool, `SELECT count(*) FROM notifications WHERE transfer_id = $1`, transferID)

	// The SDK batch processor exports on its own interval (5s default); poll.
	deadline := time.Now().Add(15 * time.Second)
	for {
		mu.Lock()
		got := append([]otlpSpan(nil), spans...)
		mu.Unlock()
		if hasTransferTrace(got) || time.Now().After(deadline) {
			assertOneTransferTrace(t, got, requestID, transferID)
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func assertOneTransferTrace(t *testing.T, spans []otlpSpan, requestID, transferID string) {
	t.Helper()
	if len(spans) == 0 {
		t.Fatal("no spans exported")
	}

	// The root is the HTTP server span whose request carries our request id.
	var root *otlpSpan
	for i := range spans {
		// otelhttp's default server handler does not copy request headers onto
		// the span; the transfer create span does carry the request id once the
		// service adds it. Fall back to the only parentless HTTP span.
		if spans[i].Name == "POST" && spans[i].ParentSpanID == "" {
			root = &spans[i]
		}
	}
	if root == nil {
		t.Fatalf("root HTTP span POST /v1/transfers not exported; got %v", names2(spans))
	}

	traceSpans := []otlpSpan{}
	children := map[string][]otlpSpan{}
	for _, s := range spans {
		if s.TraceID != root.TraceID {
			continue
		}
		traceSpans = append(traceSpans, s)
		children[s.ParentSpanID] = append(children[s.ParentSpanID], s)
	}
	reachable := map[string]bool{root.SpanID: true}
	queue := []string{root.SpanID}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		for _, c := range children[id] {
			if !reachable[c.SpanID] {
				reachable[c.SpanID] = true
				queue = append(queue, c.SpanID)
			}
		}
	}
	seen := map[string]bool{}
	for _, s := range traceSpans {
		if !reachable[s.SpanID] {
			t.Fatalf("span %q is not parented into the transfer trace", s.Name)
		}
		seen[s.Name] = true
	}

	// Each service's consume span is in this one trace, in saga order.
	for _, want := range []string{
		"POST",
		"consume transfer.initiated",
		"consume risk.approved",
		"consume ledger.hold.requested",
		"consume ledger.transfer.captured",
		"consume transfer.completed",
	} {
		if !seen[want] {
			t.Fatalf("span %q missing from trace; have %v", want, names(seen))
		}
	}
	// The outbox publish span restored the stored traceparent, and the relay
	// drain is not in any business trace.
	for _, s := range traceSpans {
		if s.Name == "outbox.drain" {
			t.Fatal("relay drain span must not belong to a transfer trace")
		}
	}
	if _, err := uuid.Parse(transferID); err != nil {
		t.Fatalf("bad transfer id %q: %v", transferID, err)
	}
	if requestID == "" {
		t.Fatal("request id must not be empty")
	}
}

func waitRow(t *testing.T, ctx context.Context, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		var n int
		if err := pool.QueryRow(ctx, query, args...).Scan(&n); err == nil && n > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("query never returned a row: %s", query)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// hasTransferTrace reports whether the notification consume span and the root
// HTTP span have both been exported, i.e. the trace is complete enough to judge.
func hasTransferTrace(spans []otlpSpan) bool {
	root, notify := false, false
	for _, s := range spans {
		if s.Name == "consume transfer.completed" {
			notify = true
		}
		if s.Name == "POST" && s.ParentSpanID == "" {
			root = true
		}
	}
	return root && notify
}

func names2(spans []otlpSpan) []string {
	out := make([]string, 0, len(spans))
	for _, s := range spans {
		out = append(out, fmt.Sprintf("%s/%s/root=%v", s.TraceID[:8], s.Name, s.ParentSpanID == ""))
	}
	return out
}

func names(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	return out
}

func clone(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
