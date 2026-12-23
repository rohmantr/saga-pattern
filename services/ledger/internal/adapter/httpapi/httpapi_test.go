package httpapi_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/httpapi"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/app"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
	"github.com/rohmantr/saga-pattern/services/ledger/migrations"
)

type harness struct {
	server *httptest.Server
	svc    *app.Service
	pool   *pgxpool.Pool
}

func newHarness(t *testing.T, appEnv string) harness {
	t.Helper()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)
	server := httptest.NewServer(httpapi.New(svc, appEnv, pool.Ping))
	t.Cleanup(server.Close)
	return harness{server: server, svc: svc, pool: pool}
}

func (h harness) get(t *testing.T, path string, identity uuid.UUID) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, h.server.URL+path, nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if identity != uuid.Nil {
		req.Header.Set(httpapi.DevIdentityHeader, identity.String())
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("get %s: %v", path, err)
	}
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return res.StatusCode, body
}

func TestDevIdentityRequired(t *testing.T) {
	h := newHarness(t, "dev")
	status, body := h.get(t, "/v1/accounts/"+uuid.Nil.String(), uuid.Nil)
	if status != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 (%s)", status, body)
	}
	if code := problemCode(t, body); code != "INVALID_IDENTITY" {
		t.Errorf("code = %s, want INVALID_IDENTITY", code)
	}
}

func TestProductionIgnoresDevHeader(t *testing.T) {
	h := newHarness(t, "production")
	acc := mustAccount(t, h.svc)
	status, body := h.get(t, "/v1/accounts/"+acc.ID.String(), acc.OwnerID)
	if status != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 (%s)", status, body)
	}
	if code := problemCode(t, body); code != "UNAUTHENTICATED" {
		t.Errorf("code = %s, want UNAUTHENTICATED", code)
	}
}

func TestAccountOwnership(t *testing.T) {
	h := newHarness(t, "dev")
	owner := mustAccount(t, h.svc)
	other := mustAccount(t, h.svc)

	status, body := h.get(t, "/v1/accounts/"+owner.ID.String(), owner.OwnerID)
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200 (%s)", status, body)
	}
	var got struct {
		ID         string `json:"id"`
		Status     string `json:"status"`
		Balance    string `json:"balance"`
		HeldAmount string `json:"held_amount"`
		Available  string `json:"available"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.ID != owner.ID.String() || got.Status != "ACTIVE" {
		t.Errorf("account = %s/%s", got.ID, got.Status)
	}
	if got.Balance != "0" || got.HeldAmount != "0" || got.Available != "0" {
		t.Errorf("money = %s/%s/%s, want strings \"0\"", got.Balance, got.HeldAmount, got.Available)
	}

	status, body = h.get(t, "/v1/accounts/"+other.ID.String(), owner.OwnerID)
	if status != http.StatusNotFound {
		t.Fatalf("foreign account status = %d, want 404 (%s)", status, body)
	}
	if code := problemCode(t, body); code != "ACCOUNT_NOT_FOUND" {
		t.Errorf("code = %s, want ACCOUNT_NOT_FOUND", code)
	}
}

func TestEntriesPaginationStable(t *testing.T) {
	h := newHarness(t, "dev")
	acc := mustAccount(t, h.svc)
	for range 4 {
		topUp(t, h.svc, acc.ID, 1_000)
	}
	path := "/v1/accounts/" + acc.ID.String() + "/entries?limit=2"

	status, body := h.get(t, path, acc.OwnerID)
	if status != http.StatusOK {
		t.Fatalf("page 1 status = %d (%s)", status, body)
	}
	page1 := decodeEntries(t, body)
	if len(page1.Entries) != 2 || page1.NextCursor == "" {
		t.Fatalf("page 1 = %d entries, next_cursor %q", len(page1.Entries), page1.NextCursor)
	}
	if page1.Entries[0].Amount != "1000" {
		t.Errorf("amount = %q, want JSON string", page1.Entries[0].Amount)
	}

	// New entries arrive between pages; the cursor must not shift.
	topUp(t, h.svc, acc.ID, 1_000)

	status, body = h.get(t, path+"&cursor="+page1.NextCursor, acc.OwnerID)
	if status != http.StatusOK {
		t.Fatalf("page 2 status = %d (%s)", status, body)
	}
	page2 := decodeEntries(t, body)
	if len(page2.Entries) != 2 {
		t.Fatalf("page 2 = %d entries, want 2 (account has 4 credits)", len(page2.Entries))
	}
	seen := map[int64]bool{}
	for _, e := range append(page1.Entries, page2.Entries...) {
		if seen[e.ID] {
			t.Errorf("entry %d duplicated across pages", e.ID)
		}
		seen[e.ID] = true
	}
	if page2.Entries[0].ID >= page1.Entries[1].ID {
		t.Errorf("page 2 id %d is not older than page 1 id %d", page2.Entries[0].ID, page1.Entries[1].ID)
	}
}

func TestPagingAndFilterValidation(t *testing.T) {
	h := newHarness(t, "dev")
	acc := mustAccount(t, h.svc)
	base := "/v1/accounts/" + acc.ID.String() + "/entries"

	cases := []struct {
		query string
		code  string
	}{
		{"?limit=0", "INVALID_LIMIT"},
		{"?limit=201", "INVALID_LIMIT"},
		{"?cursor=not-base64!", "INVALID_CURSOR"},
		{"?from=yesterday", "INVALID_DATE_RANGE"},
		{"?from=2026-12-16T10:00:00Z&to=2026-12-15T10:00:00Z", "INVALID_DATE_RANGE"},
	}
	for _, tt := range cases {
		status, body := h.get(t, base+tt.query, acc.OwnerID)
		if status != http.StatusBadRequest {
			t.Errorf("%s status = %d, want 400 (%s)", tt.query, status, body)
			continue
		}
		if code := problemCode(t, body); code != tt.code {
			t.Errorf("%s code = %s, want %s", tt.query, code, tt.code)
		}
	}

	topUp(t, h.svc, acc.ID, 500)
	from := time.Now().UTC().Add(-time.Hour).Format(time.RFC3339)
	status, body := h.get(t, base+"?from="+from, acc.OwnerID)
	if status != http.StatusOK {
		t.Fatalf("from filter status = %d (%s)", status, body)
	}
	if got := decodeEntries(t, body); len(got.Entries) == 0 {
		t.Error("entries since last hour = 0, want at least the top-up credit")
	}
}

type entriesPage struct {
	Entries []struct {
		ID     int64  `json:"id"`
		Amount string `json:"amount"`
		Role   string `json:"entry_role"`
	} `json:"entries"`
	NextCursor string `json:"next_cursor"`
}

func decodeEntries(t *testing.T, body []byte) entriesPage {
	t.Helper()
	var page entriesPage
	if err := json.Unmarshal(body, &page); err != nil {
		t.Fatalf("decode entries: %v (%s)", err, body)
	}
	return page
}

func problemCode(t *testing.T, body []byte) string {
	t.Helper()
	var p struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(body, &p); err != nil {
		t.Fatalf("decode problem: %v (%s)", err, body)
	}
	return p.Code
}

func mustAccount(t *testing.T, svc *app.Service) domain.Account {
	t.Helper()
	acc, err := svc.CreateAccount(context.Background(), uuid.Must(uuid.NewV7()))
	if err != nil {
		t.Fatalf("create account: %v", err)
	}
	return acc
}

func topUp(t *testing.T, svc *app.Service, accountID uuid.UUID, amount int64) {
	t.Helper()
	if _, err := svc.TopUp(context.Background(), uuid.Must(uuid.NewV7()), accountID, money.Amount(amount)); err != nil {
		t.Fatalf("top-up: %v", err)
	}
}
