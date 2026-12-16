package httpapi_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/adapter/httpapi"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/app"
	"github.com/rohmantr/saga-pattern/services/transfer/migrations"
)

type harness struct {
	server   *httptest.Server
	svc      *app.Service
	pool     *pgxpool.Pool
	deadline time.Duration
}

func newHarness(t *testing.T, appEnv string, deadline time.Duration) harness {
	t.Helper()
	return newHarnessWithTTL(t, appEnv, deadline, 24*time.Hour)
}

func newHarnessWithTTL(t *testing.T, appEnv string, deadline, ttl time.Duration) harness {
	t.Helper()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), deadline, ttl)
	server := httptest.NewServer(httpapi.New(svc, appEnv, pool.Ping))
	t.Cleanup(server.Close)
	return harness{server: server, svc: svc, pool: pool, deadline: deadline}
}

type response struct {
	status int
	body   []byte
	header http.Header
}

func (h harness) request(t *testing.T, method, path string, user uuid.UUID, body string, headers map[string]string) response {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, h.server.URL+path, reader)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if user != uuid.Nil {
		req.Header.Set(httpapi.DevIdentityHeader, user.String())
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return response{status: res.StatusCode, body: raw, header: res.Header.Clone()}
}

func (h harness) get(t *testing.T, path string, user uuid.UUID) response {
	return h.request(t, http.MethodGet, path, user, "", nil)
}

// post sends a create request with a fresh idempotency key; tests that pin the
// key themselves use request directly.
func (h harness) post(t *testing.T, path string, user uuid.UUID, body string) response {
	return h.request(t, http.MethodPost, path, user, body,
		map[string]string{"Idempotency-Key": uuid.NewString()})
}

func createPayload(sender, receiver uuid.UUID, amount string) string {
	return `{"sender_account_id":"` + sender.String() + `","receiver_account_id":"` + receiver.String() +
		`","amount":"` + amount + `","currency":"IDR"}`
}

func newAccounts() (uuid.UUID, uuid.UUID) { return uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()) }

type transferBody struct {
	ID         string    `json:"id"`
	Status     string    `json:"status"`
	Amount     string    `json:"amount"`
	Currency   string    `json:"currency"`
	Note       *string   `json:"note"`
	CreatedAt  time.Time `json:"created_at"`
	DeadlineAt time.Time `json:"deadline_at"`
	Links      struct {
		Self    string `json:"self"`
		History string `json:"history"`
	} `json:"links"`
}

func decodeTransfer(t *testing.T, res response) transferBody {
	t.Helper()
	var tr transferBody
	if err := json.Unmarshal(res.body, &tr); err != nil {
		t.Fatalf("decode transfer: %v (%s)", err, res.body)
	}
	return tr
}

func problemCode(t *testing.T, res response) string {
	t.Helper()
	var p struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(res.body, &p); err != nil {
		t.Fatalf("decode problem: %v (%s)", err, res.body)
	}
	return p.Code
}

func TestProbes(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	if res := h.get(t, "/healthz", uuid.Nil); res.status != http.StatusOK {
		t.Errorf("healthz = %d, want 200", res.status)
	}
	if res := h.get(t, "/readyz", uuid.Nil); res.status != http.StatusOK {
		t.Errorf("readyz = %d, want 200", res.status)
	}
}

// FR-TRF-01/04: create returns 202 with a PENDING transfer and a deadline.
func TestCreateAcceptedAsPending(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()
	note := "rent install"

	body := `{"sender_account_id":"` + sender.String() + `","receiver_account_id":"` + receiver.String() +
		`","amount":"150000","currency":"IDR","note":` + mustJSON(t, note) + `}`
	res := h.request(t, http.MethodPost, "/v1/transfers", user, body,
		map[string]string{"X-Request-Id": "trace-create-1", "Idempotency-Key": "trace-create-key"})
	if res.status != http.StatusAccepted {
		t.Fatalf("create status = %d, want 202 (%s)", res.status, res.body)
	}
	tr := decodeTransfer(t, res)
	id, err := uuid.Parse(tr.ID)
	if err != nil {
		t.Fatalf("id %q is not a UUID: %v", tr.ID, err)
	}
	if tr.Status != "PENDING" {
		t.Errorf("status = %s, want PENDING", tr.Status)
	}
	if tr.Amount != "150000" || tr.Currency != "IDR" {
		t.Errorf("amount/currency = %s/%s, want 150000/IDR", tr.Amount, tr.Currency)
	}
	if tr.Note == nil || *tr.Note != note {
		t.Errorf("note = %v, want %q", tr.Note, note)
	}
	if got := tr.DeadlineAt.Sub(tr.CreatedAt); got != h.deadline {
		t.Errorf("deadline_at - created_at = %s, want %s", got, h.deadline)
	}
	wantSelf := "/v1/transfers/" + tr.ID
	if tr.Links.Self != wantSelf {
		t.Errorf("links.self = %q, want %q", tr.Links.Self, wantSelf)
	}
	if tr.Links.History != wantSelf+"/history" {
		t.Errorf("links.history = %q, want %q", tr.Links.History, wantSelf+"/history")
	}

	detail := h.get(t, wantSelf, user)
	if detail.status != http.StatusOK {
		t.Fatalf("detail status = %d, want 200 (%s)", detail.status, detail.body)
	}
	got := decodeTransfer(t, detail)
	if got.ID != tr.ID || got.Status != "PENDING" || got.Amount != tr.Amount {
		t.Errorf("detail = %+v, want same transfer", got)
	}
	if got.DeadlineAt.Sub(got.CreatedAt) != h.deadline {
		t.Errorf("detail deadline delta = %s, want %s", got.DeadlineAt.Sub(got.CreatedAt), h.deadline)
	}

	var traceID string
	if err := h.pool.QueryRow(t.Context(),
		"SELECT trace_id FROM transfers WHERE id = $1", id).Scan(&traceID); err != nil {
		t.Fatalf("trace_id: %v", err)
	}
	if traceID != "trace-create-1" {
		t.Errorf("trace_id = %q, want trace-create-1 (X-Request-Id)", traceID)
	}
}

func TestDeadlineFollowsConfig(t *testing.T) {
	for _, deadline := range []time.Duration{60 * time.Second, 150 * time.Second} {
		h := newHarness(t, "dev", deadline)
		user := uuid.Must(uuid.NewV7())
		sender, receiver := newAccounts()
		res := h.post(t, "/v1/transfers", user, createPayload(sender, receiver, "1000"))
		if res.status != http.StatusAccepted {
			t.Fatalf("create status = %d (%s)", res.status, res.body)
		}
		tr := decodeTransfer(t, res)
		if got := tr.DeadlineAt.Sub(tr.CreatedAt); got != deadline {
			t.Errorf("deadline %s delta = %s, want %s", deadline, got, deadline)
		}
	}
}

// FR-TRF-06: same-account and non-IDR transfers are rejected; bad payloads are 400.
func TestCreateValidationErrors(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()

	cases := []struct {
		name   string
		body   string
		status int
		code   string
	}{
		{"zero amount", createPayload(sender, receiver, "0"), 400, "VALIDATION_ERROR"},
		{"negative amount", createPayload(sender, receiver, "-500"), 400, "VALIDATION_ERROR"},
		{"amount as JSON number", strings.Replace(createPayload(sender, receiver, "15000"), `"amount":"15000"`, `"amount":15000`, 1), 400, "VALIDATION_ERROR"},
		{"amount not an integer", createPayload(sender, receiver, "12.5"), 400, "VALIDATION_ERROR"},
		{"other currency", strings.Replace(createPayload(sender, receiver, "15000"), `"currency":"IDR"`, `"currency":"USD"`, 1), 400, "VALIDATION_ERROR"},
		{"same account", createPayload(sender, sender, "15000"), 422, "SAME_ACCOUNT"},
		{"unknown field", createPayload(sender, receiver, "15000")[:len(createPayload(sender, receiver, "15000"))-1] + `,"fee":"1"}`, 400, "VALIDATION_ERROR"},
		{"malformed json", `{"sender_account_id":`, 400, "VALIDATION_ERROR"},
		{"missing accounts", `{"amount":"1000","currency":"IDR"}`, 400, "VALIDATION_ERROR"},
		{"trailing object", createPayload(sender, receiver, "15000") + `{}`, 400, "VALIDATION_ERROR"},
	}
	for _, tt := range cases {
		res := h.post(t, "/v1/transfers", user, tt.body)
		if res.status != tt.status {
			t.Errorf("%s: status = %d, want %d (%s)", tt.name, res.status, tt.status, res.body)
			continue
		}
		if code := problemCode(t, res); code != tt.code {
			t.Errorf("%s: code = %s, want %s", tt.name, code, tt.code)
		}
	}

	var count int
	if err := h.pool.QueryRow(t.Context(), "SELECT count(*) FROM transfers").Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 0 {
		t.Errorf("transfers after rejected creates = %d, want 0", count)
	}
}

func TestCreateWithoutIdempotencyKeyRejected(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()
	body := createPayload(sender, receiver, "2500")
	for _, headers := range []map[string]string{nil, {"Idempotency-Key": ""}} {
		res := h.request(t, http.MethodPost, "/v1/transfers", user, body, headers)
		if res.status != http.StatusBadRequest || problemCode(t, res) != "IDEMPOTENCY_KEY_REQUIRED" {
			t.Fatalf("headers %v: status = %d/%s, want 400 IDEMPOTENCY_KEY_REQUIRED (%s)",
				headers, res.status, problemCode(t, res), res.body)
		}
	}
}

func TestCreateInvalidIdempotencyKeyRejected(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()
	body := createPayload(sender, receiver, "2500")
	for _, key := range []string{strings.Repeat("k", 256), "abc\tdef"} {
		res := h.request(t, http.MethodPost, "/v1/transfers", user, body,
			map[string]string{"Idempotency-Key": key})
		if res.status != http.StatusBadRequest || problemCode(t, res) != "VALIDATION_ERROR" {
			t.Errorf("key %q: status = %d/%s, want 400 VALIDATION_ERROR (%s)",
				key, res.status, problemCode(t, res), res.body)
		}
	}
}

func countRows(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(t.Context(), query, args...).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

// FR-TRF-02, T-04: a repeated key with the same payload returns the stored response.
func TestReplayReturnsStoredResponse(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()
	key := "replay-key"

	first := h.request(t, http.MethodPost, "/v1/transfers", user,
		createPayload(sender, receiver, "150000"), map[string]string{"Idempotency-Key": key})
	if first.status != http.StatusAccepted {
		t.Fatalf("first status = %d, want 202 (%s)", first.status, first.body)
	}
	if first.header.Get("Idempotent-Replayed") != "" {
		t.Error("fresh response marked as replayed")
	}
	tr := decodeTransfer(t, first)
	if got := first.header.Get("Location"); got != "/v1/transfers/"+tr.ID {
		t.Errorf("Location = %q, want /v1/transfers/%s", got, tr.ID)
	}

	// Same intent, different JSON formatting/order, and an explicit empty note
	// that must hash like the absent note of the first request.
	secondBody := `{ "note":"", "currency":"IDR", "amount":"150000",
		"receiver_account_id":"` + receiver.String() + `",
		"sender_account_id":"` + sender.String() + `" }`
	second := h.request(t, http.MethodPost, "/v1/transfers", user, secondBody,
		map[string]string{"Idempotency-Key": key})
	if second.status != http.StatusAccepted {
		t.Fatalf("replay status = %d, want 202 (%s)", second.status, second.body)
	}
	if second.header.Get("Idempotent-Replayed") != "true" {
		t.Errorf("Idempotent-Replayed = %q, want true", second.header.Get("Idempotent-Replayed"))
	}
	// JSONB stores a normalized form, so the replay body matches semantically,
	// not byte for byte.
	if got := decodeTransfer(t, second); got != tr {
		t.Errorf("replay body = %+v, want stored %+v", got, tr)
	}
	if got := second.header.Get("Location"); got != first.header.Get("Location") {
		t.Errorf("replay Location = %q, want %q", got, first.header.Get("Location"))
	}
	if n := countRows(t, h.pool, "SELECT count(*) FROM transfers WHERE user_id = $1", user); n != 1 {
		t.Errorf("transfers = %d, want 1", n)
	}
	if n := countRows(t, h.pool, "SELECT count(*) FROM idempotency_keys WHERE user_id = $1", user); n != 1 {
		t.Errorf("idempotency keys = %d, want 1", n)
	}
}

func TestReplayIgnoresCurrentTransferStatus(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()
	key := "status-change-key"
	body := createPayload(sender, receiver, "4200")

	first := h.request(t, http.MethodPost, "/v1/transfers", user, body, map[string]string{"Idempotency-Key": key})
	if first.status != http.StatusAccepted {
		t.Fatalf("create status = %d (%s)", first.status, first.body)
	}
	tr := decodeTransfer(t, first)
	if _, err := h.pool.Exec(t.Context(),
		"UPDATE transfers SET status = 'COMPLETED', updated_at = now() WHERE id = $1", tr.ID); err != nil {
		t.Fatalf("update status: %v", err)
	}

	res := h.request(t, http.MethodPost, "/v1/transfers", user, body, map[string]string{"Idempotency-Key": key})
	if res.status != http.StatusAccepted {
		t.Fatalf("replay status = %d, want 202 (%s)", res.status, res.body)
	}
	if res.header.Get("Idempotent-Replayed") != "true" {
		t.Error("replay not marked")
	}
	got := decodeTransfer(t, res)
	if got.Status != "PENDING" {
		t.Errorf("replayed status = %s, want stored PENDING", got.Status)
	}
	if got != tr {
		t.Errorf("replayed body = %+v, want stored %+v", got, tr)
	}
}

// FR-TRF-03, T-05: a reused key with a different payload is 422 and creates nothing.
func TestIdempotencyKeyReusedWithDifferentPayload(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()
	otherReceiver := uuid.Must(uuid.NewV7())
	base := `{"sender_account_id":"` + sender.String() + `","receiver_account_id":"` + receiver.String() +
		`","amount":"15000","currency":"IDR","note":"rent"}`

	cases := []struct {
		name string
		body string
	}{
		{"amount", strings.Replace(base, `"15000"`, `"15001"`, 1)},
		{"receiver", strings.Replace(base, receiver.String(), otherReceiver.String(), 1)},
		{"note", strings.Replace(base, `"rent"`, `"rent 2"`, 1)},
	}
	for i, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			key := "reuse-" + tt.name
			if res := h.request(t, http.MethodPost, "/v1/transfers", user, base,
				map[string]string{"Idempotency-Key": key}); res.status != http.StatusAccepted {
				t.Fatalf("first status = %d (%s)", res.status, res.body)
			}
			res := h.request(t, http.MethodPost, "/v1/transfers", user, tt.body,
				map[string]string{"Idempotency-Key": key})
			if res.status != http.StatusUnprocessableEntity || problemCode(t, res) != "IDEMPOTENCY_KEY_REUSED" {
				t.Fatalf("status = %d/%s, want 422 IDEMPOTENCY_KEY_REUSED (%s)", res.status, problemCode(t, res), res.body)
			}
			if res.header.Get("Idempotent-Replayed") != "" {
				t.Error("reused key responded as replay")
			}
			if n := countRows(t, h.pool, "SELECT count(*) FROM transfers WHERE user_id = $1", user); n != i+1 {
				t.Errorf("transfers = %d, want %d", n, i+1)
			}
		})
	}
	if n := countRows(t, h.pool, "SELECT count(*) FROM transfers WHERE user_id = $1", user); n != len(cases) {
		t.Errorf("transfers = %d, want %d (one per distinct key)", n, len(cases))
	}
	if n := countRows(t, h.pool, "SELECT count(*) FROM idempotency_keys WHERE user_id = $1", user); n != len(cases) {
		t.Errorf("idempotency keys = %d, want %d", n, len(cases))
	}
}

// T-05, FR-TRF-03: a recorded key is compared before payload validation, so a
// second request with an invalid amount is still 422, not 400.
func TestIdempotencyKeyReusedBeforeValidation(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()
	key := "precedence-key"
	valid := createPayload(sender, receiver, "15000")

	first := h.request(t, http.MethodPost, "/v1/transfers", user, valid,
		map[string]string{"Idempotency-Key": key})
	if first.status != http.StatusAccepted {
		t.Fatalf("first status = %d (%s)", first.status, first.body)
	}

	reused := h.request(t, http.MethodPost, "/v1/transfers", user,
		createPayload(sender, receiver, "0"), map[string]string{"Idempotency-Key": key})
	if reused.status != http.StatusUnprocessableEntity || problemCode(t, reused) != "IDEMPOTENCY_KEY_REUSED" {
		t.Fatalf("same key, zero amount = %d/%s, want 422 IDEMPOTENCY_KEY_REUSED (%s)",
			reused.status, problemCode(t, reused), reused.body)
	}

	replay := h.request(t, http.MethodPost, "/v1/transfers", user, valid,
		map[string]string{"Idempotency-Key": key})
	if replay.status != http.StatusAccepted || replay.header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("same key, same payload = %d (replay %q), want 202 replay (%s)",
			replay.status, replay.header.Get("Idempotent-Replayed"), replay.body)
	}

	fresh := h.request(t, http.MethodPost, "/v1/transfers", user,
		createPayload(sender, receiver, "0"), map[string]string{"Idempotency-Key": "fresh-invalid-key"})
	if fresh.status != http.StatusBadRequest || problemCode(t, fresh) != "VALIDATION_ERROR" {
		t.Fatalf("new key, zero amount = %d/%s, want 400 VALIDATION_ERROR (%s)",
			fresh.status, problemCode(t, fresh), fresh.body)
	}
	if n := countRows(t, h.pool, "SELECT count(*) FROM transfers WHERE user_id = $1", user); n != 1 {
		t.Errorf("transfers = %d, want 1", n)
	}
	if n := countRows(t, h.pool, "SELECT count(*) FROM idempotency_keys WHERE user_id = $1", user); n != 1 {
		t.Errorf("idempotency keys = %d, want 1 (invalid payload rolled back)", n)
	}
}

type rawResult struct {
	status   int
	body     []byte
	replay   string
	location string
	err      error
}

func rawPost(url string, user uuid.UUID, key, body string) rawResult {
	req, err := http.NewRequest(http.MethodPost, url+"/v1/transfers", strings.NewReader(body))
	if err != nil {
		return rawResult{err: err}
	}
	req.Header.Set(httpapi.DevIdentityHeader, user.String())
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return rawResult{err: err}
	}
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(res.Body)
	return rawResult{
		status:   res.StatusCode,
		body:     raw,
		replay:   res.Header.Get("Idempotent-Replayed"),
		location: res.Header.Get("Location"),
		err:      err,
	}
}

// T-04: parallel identical requests create exactly one transfer.
func TestParallelIdenticalRequestsCreateOneTransfer(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()
	body := createPayload(sender, receiver, "25000")
	key := "parallel-key"

	const requests = 2
	results := make([]rawResult, requests)
	var wg sync.WaitGroup
	for i := range requests {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = rawPost(h.server.URL, user, key, body)
		}(i)
	}
	wg.Wait()

	var id string
	replays := 0
	for i, res := range results {
		if res.err != nil {
			t.Fatalf("request %d: %v", i, res.err)
		}
		if res.status != http.StatusAccepted {
			t.Fatalf("request %d status = %d (%s)", i, res.status, res.body)
		}
		var tr transferBody
		if err := json.Unmarshal(res.body, &tr); err != nil {
			t.Fatalf("request %d body: %v (%s)", i, err, res.body)
		}
		if id == "" {
			id = tr.ID
		} else if tr.ID != id {
			t.Errorf("request %d id = %s, want %s", i, tr.ID, id)
		}
		if res.replay == "true" {
			replays++
		}
	}
	if replays != 1 {
		t.Errorf("replayed responses = %d, want 1", replays)
	}
	if n := countRows(t, h.pool, "SELECT count(*) FROM transfers WHERE user_id = $1", user); n != 1 {
		t.Errorf("transfers = %d, want 1", n)
	}
	if n := countRows(t, h.pool, "SELECT count(*) FROM idempotency_keys WHERE user_id = $1", user); n != 1 {
		t.Errorf("idempotency keys = %d, want 1", n)
	}
}

func TestRequestInProgressForResponseLessRow(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()
	body := createPayload(sender, receiver, "3000")
	done := "completed-key"

	if res := h.request(t, http.MethodPost, "/v1/transfers", user, body,
		map[string]string{"Idempotency-Key": done}); res.status != http.StatusAccepted {
		t.Fatalf("create status = %d (%s)", res.status, res.body)
	}
	// Fixture: a recorded key whose response never committed (ADR-011 guard state).
	if _, err := h.pool.Exec(t.Context(), `
		INSERT INTO idempotency_keys (user_id, idem_key, request_hash, expires_at)
		SELECT user_id, 'in-progress-key', request_hash, now() + interval '24 hours'
		FROM idempotency_keys WHERE user_id = $1 AND idem_key = $2`, user, done); err != nil {
		t.Fatalf("fixture: %v", err)
	}

	res := h.request(t, http.MethodPost, "/v1/transfers", user, body,
		map[string]string{"Idempotency-Key": "in-progress-key"})
	if res.status != http.StatusConflict || problemCode(t, res) != "REQUEST_IN_PROGRESS" {
		t.Fatalf("status = %d/%s, want 409 REQUEST_IN_PROGRESS (%s)", res.status, problemCode(t, res), res.body)
	}
	if got := res.header.Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After = %q, want 1", got)
	}
	if n := countRows(t, h.pool, "SELECT count(*) FROM transfers WHERE user_id = $1", user); n != 1 {
		t.Errorf("transfers = %d, want 1 (no new transfer)", n)
	}
}

func TestIdempotencyKeyScopedPerUser(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	userA := uuid.Must(uuid.NewV7())
	userB := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()
	body := createPayload(sender, receiver, "9000")
	key := "shared-key"

	resA := h.request(t, http.MethodPost, "/v1/transfers", userA, body, map[string]string{"Idempotency-Key": key})
	resB := h.request(t, http.MethodPost, "/v1/transfers", userB, body, map[string]string{"Idempotency-Key": key})
	if resA.status != http.StatusAccepted || resB.status != http.StatusAccepted {
		t.Fatalf("statuses = %d/%d, want 202/202 (%s / %s)", resA.status, resB.status, resA.body, resB.body)
	}
	if resB.header.Get("Idempotent-Replayed") != "" {
		t.Error("another user's key replayed a response")
	}
	idA, idB := decodeTransfer(t, resA).ID, decodeTransfer(t, resB).ID
	if idA == idB {
		t.Errorf("both users got transfer %s, want distinct transfers", idA)
	}
	if n := countRows(t, h.pool, "SELECT count(*) FROM transfers"); n != 2 {
		t.Errorf("transfers = %d, want 2", n)
	}
	if n := countRows(t, h.pool, "SELECT count(*) FROM idempotency_keys"); n != 2 {
		t.Errorf("idempotency keys = %d, want 2", n)
	}
}

func TestCreateFailureRollsBackKeyAndTransfer(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()
	if _, err := h.pool.Exec(t.Context(), `
		CREATE FUNCTION inject_failure() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected failure'; END $$;
		CREATE TRIGGER inject_failure BEFORE INSERT ON transfer_status_history
		FOR EACH ROW EXECUTE FUNCTION inject_failure();`); err != nil {
		t.Fatalf("inject failure: %v", err)
	}

	res := h.post(t, "/v1/transfers", user, createPayload(sender, receiver, "7000"))
	if res.status != http.StatusInternalServerError || problemCode(t, res) != "INTERNAL" {
		t.Fatalf("status = %d/%s, want 500 INTERNAL (%s)", res.status, problemCode(t, res), res.body)
	}
	if n := countRows(t, h.pool, "SELECT count(*) FROM transfers"); n != 0 {
		t.Errorf("transfers = %d, want 0 (rolled back)", n)
	}
	if n := countRows(t, h.pool, "SELECT count(*) FROM idempotency_keys"); n != 0 {
		t.Errorf("idempotency keys = %d, want 0 (rolled back)", n)
	}
}

func TestIdentity(t *testing.T) {
	dev := newHarness(t, "dev", time.Minute)
	sender, receiver := newAccounts()
	body := createPayload(sender, receiver, "1000")

	res := dev.request(t, http.MethodPost, "/v1/transfers", uuid.Nil, body, nil)
	if res.status != http.StatusUnauthorized || problemCode(t, res) != "INVALID_IDENTITY" {
		t.Errorf("missing header = %d/%s, want 401 INVALID_IDENTITY", res.status, problemCode(t, res))
	}
	res = dev.request(t, http.MethodPost, "/v1/transfers", uuid.Nil, body,
		map[string]string{httpapi.DevIdentityHeader: "not-a-uuid"})
	if res.status != http.StatusUnauthorized || problemCode(t, res) != "INVALID_IDENTITY" {
		t.Errorf("invalid header = %d/%s, want 401 INVALID_IDENTITY", res.status, problemCode(t, res))
	}

	prod := newHarness(t, "production", time.Minute)
	res = prod.request(t, http.MethodPost, "/v1/transfers", uuid.Must(uuid.NewV7()), body, nil)
	if res.status != http.StatusUnauthorized || problemCode(t, res) != "UNAUTHENTICATED" {
		t.Errorf("production = %d/%s, want 401 UNAUTHENTICATED", res.status, problemCode(t, res))
	}
}

func TestTransferOwnership(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	owner := uuid.Must(uuid.NewV7())
	other := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()

	res := h.post(t, "/v1/transfers", owner,
		`{"sender_account_id":"`+sender.String()+`","receiver_account_id":"`+receiver.String()+`","amount":"7500","currency":"IDR","note":"secret"}`)
	if res.status != http.StatusAccepted {
		t.Fatalf("create status = %d (%s)", res.status, res.body)
	}
	tr := decodeTransfer(t, res)

	if res := h.get(t, "/v1/transfers/"+tr.ID, other); res.status != http.StatusNotFound || problemCode(t, res) != "NOT_FOUND" {
		t.Errorf("foreign detail = %d/%s, want 404 NOT_FOUND", res.status, problemCode(t, res))
	}
	if res := h.get(t, "/v1/transfers/"+tr.ID+"/history", other); res.status != http.StatusNotFound || problemCode(t, res) != "NOT_FOUND" {
		t.Errorf("foreign history = %d/%s, want 404 NOT_FOUND", res.status, problemCode(t, res))
	}
	if res := h.get(t, "/v1/transfers/"+uuid.Must(uuid.NewV7()).String(), owner); res.status != http.StatusNotFound {
		t.Errorf("unknown detail = %d, want 404", res.status)
	}
	if res := h.get(t, "/v1/transfers/not-a-uuid", owner); res.status != http.StatusNotFound {
		t.Errorf("malformed id = %d, want 404", res.status)
	}
}

// FR-TRF-07: history starts with the initial null -> PENDING transition.
func TestHistoryStartsWithInitialTransition(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()
	res := h.post(t, "/v1/transfers", user, createPayload(sender, receiver, "4200"))
	if res.status != http.StatusAccepted {
		t.Fatalf("create status = %d (%s)", res.status, res.body)
	}
	tr := decodeTransfer(t, res)

	res = h.get(t, "/v1/transfers/"+tr.ID+"/history", user)
	if res.status != http.StatusOK {
		t.Fatalf("history status = %d (%s)", res.status, res.body)
	}
	var page struct {
		History []struct {
			FromStatus *string `json:"from_status"`
			ToStatus   string  `json:"to_status"`
			CreatedAt  string  `json:"created_at"`
		} `json:"history"`
	}
	if err := json.Unmarshal(res.body, &page); err != nil {
		t.Fatalf("decode history: %v (%s)", err, res.body)
	}
	if len(page.History) != 1 {
		t.Fatalf("history rows = %d, want 1", len(page.History))
	}
	first := page.History[0]
	if first.FromStatus != nil {
		t.Errorf("from_status = %q, want null", *first.FromStatus)
	}
	if first.ToStatus != "PENDING" {
		t.Errorf("to_status = %s, want PENDING", first.ToStatus)
	}
}

type listPage struct {
	Transfers []struct {
		ID     string  `json:"id"`
		Status string  `json:"status"`
		Note   *string `json:"note"`
		Links  struct {
			Self    string `json:"self"`
			History string `json:"history"`
		} `json:"links"`
	} `json:"transfers"`
	NextCursor string `json:"next_cursor"`
}

func decodeList(t *testing.T, res response) listPage {
	t.Helper()
	var page listPage
	if err := json.Unmarshal(res.body, &page); err != nil {
		t.Fatalf("decode list: %v (%s)", err, res.body)
	}
	return page
}

// FR-TRF-07: the list is newest first, cursor-paged and scoped to the caller.
func TestListNewestFirstCursorAndOwnership(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	other := uuid.Must(uuid.NewV7())

	created := make(map[string]bool)
	for i := range 5 {
		sender, receiver := newAccounts()
		res := h.post(t, "/v1/transfers", user, createPayload(sender, receiver, "1000"))
		if res.status != http.StatusAccepted {
			t.Fatalf("create %d: %d (%s)", i, res.status, res.body)
		}
		created[decodeTransfer(t, res).ID] = true
	}
	sender, receiver := newAccounts()
	if res := h.post(t, "/v1/transfers", other, createPayload(sender, receiver, "9999")); res.status != http.StatusAccepted {
		t.Fatalf("other create: %d (%s)", res.status, res.body)
	}

	res := h.get(t, "/v1/transfers?limit=2", user)
	if res.status != http.StatusOK {
		t.Fatalf("list status = %d (%s)", res.status, res.body)
	}
	first := decodeList(t, res)
	if len(first.Transfers) != 2 || first.NextCursor == "" {
		t.Fatalf("page 1 = %d rows, cursor %q, want 2 rows and a cursor", len(first.Transfers), first.NextCursor)
	}
	seen := map[string]bool{}
	var prevID string
	for _, tr := range first.Transfers {
		if prevID != "" && !(tr.ID < prevID) {
			t.Errorf("ids not newest-first: %q after %q", tr.ID, prevID)
		}
		prevID = tr.ID
		seen[tr.ID] = true
		if tr.Links.History != "" {
			t.Errorf("list item links.history = %q, want empty", tr.Links.History)
		}
	}

	res = h.get(t, "/v1/transfers?limit=2&cursor="+first.NextCursor, user)
	if res.status != http.StatusOK {
		t.Fatalf("page 2 status = %d (%s)", res.status, res.body)
	}
	second := decodeList(t, res)
	if len(second.Transfers) != 2 || second.NextCursor == "" {
		t.Fatalf("page 2 = %d rows, cursor %q, want 2 rows and a cursor", len(second.Transfers), second.NextCursor)
	}
	if !(second.Transfers[1].ID < first.Transfers[1].ID) {
		t.Errorf("page 2 id %q is not older than page 1 id %q", second.Transfers[1].ID, first.Transfers[1].ID)
	}

	res = h.get(t, "/v1/transfers?limit=2&cursor="+second.NextCursor, user)
	if res.status != http.StatusOK {
		t.Fatalf("page 3 status = %d (%s)", res.status, res.body)
	}
	third := decodeList(t, res)
	if len(third.Transfers) != 1 {
		t.Fatalf("page 3 = %d rows, want 1", len(third.Transfers))
	}
	if third.NextCursor != "" {
		t.Errorf("page 3 next_cursor = %q, want empty (no more rows)", third.NextCursor)
	}

	for _, tr := range append(second.Transfers, third.Transfers...) {
		seen[tr.ID] = true
	}
	for id := range created {
		if !seen[id] {
			t.Errorf("transfer %s missing from pages", id)
		}
	}

	all := decodeList(t, h.get(t, "/v1/transfers", user))
	if len(all.Transfers) != 5 {
		t.Errorf("default limit list = %d rows, want 5", len(all.Transfers))
	}
	if all.NextCursor != "" {
		t.Errorf("full list next_cursor = %q, want empty", all.NextCursor)
	}

	otherList := decodeList(t, h.get(t, "/v1/transfers", other))
	if len(otherList.Transfers) != 1 {
		t.Errorf("other user list = %d rows, want 1", len(otherList.Transfers))
	}
}

// FR-TRF-07: bad list parameters use the same codes as the ledger service.
func TestListParameterValidation(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	for _, tt := range []struct{ query, code string }{
		{"?limit=0", "INVALID_LIMIT"},
		{"?limit=201", "INVALID_LIMIT"},
		{"?limit=abc", "INVALID_LIMIT"},
		{"?cursor=not-a-uuid", "INVALID_CURSOR"},
	} {
		res := h.get(t, "/v1/transfers"+tt.query, user)
		if res.status != http.StatusBadRequest {
			t.Errorf("%s status = %d, want 400 (%s)", tt.query, res.status, res.body)
			continue
		}
		if code := problemCode(t, res); code != tt.code {
			t.Errorf("%s code = %s, want %s", tt.query, code, tt.code)
		}
	}
}

// FR-TRF-01: note is stored verbatim, so an empty string survives the round trip.
func TestNoteEmptyRoundTrips(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()
	body := `{"sender_account_id":"` + sender.String() + `","receiver_account_id":"` + receiver.String() +
		`","amount":"1200","currency":"IDR","note":""}`

	res := h.post(t, "/v1/transfers", user, body)
	if res.status != http.StatusAccepted {
		t.Fatalf("create status = %d (%s)", res.status, res.body)
	}
	tr := decodeTransfer(t, res)
	if tr.Note == nil || *tr.Note != "" {
		t.Errorf("create note = %v, want empty string", tr.Note)
	}
	if !strings.Contains(string(res.body), `"note":""`) {
		t.Errorf("create body omits the empty note: %s", res.body)
	}

	detail := h.get(t, "/v1/transfers/"+tr.ID, user)
	if got := decodeTransfer(t, detail); got.Note == nil || *got.Note != "" {
		t.Errorf("detail note = %v, want empty string (%s)", got.Note, detail.body)
	}

	page := decodeList(t, h.get(t, "/v1/transfers", user))
	if len(page.Transfers) != 1 || page.Transfers[0].Note == nil || *page.Transfers[0].Note != "" {
		t.Errorf("list note = %s, want one item with an empty note", h.get(t, "/v1/transfers", user).body)
	}
}

// The amount survives the round trip as an integer string, never a JSON number.
func TestAmountStoredAsInteger(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()
	res := h.post(t, "/v1/transfers", user, createPayload(sender, receiver, "9007199254740993"))
	if res.status != http.StatusAccepted {
		t.Fatalf("create status = %d (%s)", res.status, res.body)
	}
	if strings.Contains(string(res.body), `"amount":9`) {
		t.Errorf("amount emitted as a number: %s", res.body)
	}
	var amount int64
	if err := h.pool.QueryRow(t.Context(),
		"SELECT amount FROM transfers WHERE user_id = $1", user).Scan(&amount); err != nil {
		t.Fatalf("amount: %v", err)
	}
	if amount != 9007199254740993 {
		t.Errorf("stored amount = %d, want 9007199254740993", amount)
	}
}

func TestIdempotencyTTLFollowsConfig(t *testing.T) {
	for _, ttl := range []time.Duration{24 * time.Hour, 2 * time.Hour} {
		h := newHarnessWithTTL(t, "dev", time.Minute, ttl)
		user := uuid.Must(uuid.NewV7())
		sender, receiver := newAccounts()
		key := "ttl-key"
		res := h.request(t, http.MethodPost, "/v1/transfers", user,
			createPayload(sender, receiver, "1000"), map[string]string{"Idempotency-Key": key})
		if res.status != http.StatusAccepted {
			t.Fatalf("create status = %d (%s)", res.status, res.body)
		}
		var delta time.Duration
		if err := h.pool.QueryRow(t.Context(),
			`SELECT expires_at - created_at FROM idempotency_keys WHERE user_id = $1 AND idem_key = $2`,
			user, key).Scan(&delta); err != nil {
			t.Fatalf("ttl: %v", err)
		}
		// created_at comes from the database clock, expires_at from the app
		// clock, so allow a small drift.
		if delta > ttl || delta < ttl-5*time.Second {
			t.Errorf("expires_at - created_at = %s, want %s", delta, ttl)
		}
	}
}

// Once the cleanup job removes an expired key, replaying it must open a fresh
// transfer instead of resurrecting the old response.
func TestExpiredKeyReuseCreatesNewTransfer(t *testing.T) {
	h := newHarness(t, "dev", time.Minute)
	user := uuid.Must(uuid.NewV7())
	sender, receiver := newAccounts()
	body := createPayload(sender, receiver, "4200")
	key := "reusable-key"

	first := h.request(t, http.MethodPost, "/v1/transfers", user, body,
		map[string]string{"Idempotency-Key": key})
	if first.status != http.StatusAccepted {
		t.Fatalf("first create status = %d (%s)", first.status, first.body)
	}
	firstID := decodeTransfer(t, first).ID

	if _, err := h.pool.Exec(t.Context(),
		`UPDATE idempotency_keys SET expires_at = now() - interval '1 second'
		 WHERE user_id = $1 AND idem_key = $2`, user, key); err != nil {
		t.Fatalf("expire key: %v", err)
	}
	cleanup := app.NewCleanup(postgres.New(h.pool))
	if deleted, err := cleanup.Drain(t.Context()); err != nil || deleted != 1 {
		t.Fatalf("cleanup deleted = %d, err = %v; want 1", deleted, err)
	}

	second := h.request(t, http.MethodPost, "/v1/transfers", user, body,
		map[string]string{"Idempotency-Key": key})
	if second.status != http.StatusAccepted {
		t.Fatalf("second create status = %d (%s)", second.status, second.body)
	}
	if got := second.header.Get("Idempotent-Replayed"); got != "" {
		t.Errorf("Idempotent-Replayed = %q, want empty for a new transfer", got)
	}
	if secondID := decodeTransfer(t, second).ID; secondID == firstID {
		t.Errorf("reused key returned the old transfer %s, want a new one", firstID)
	}
	if n := countRows(t, h.pool, "SELECT count(*) FROM transfers WHERE user_id = $1", user); n != 2 {
		t.Errorf("transfers = %d, want 2", n)
	}
}

func mustJSON(t *testing.T, s string) string {
	t.Helper()
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}
