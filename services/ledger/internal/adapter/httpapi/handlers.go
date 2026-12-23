package httpapi

import (
	"errors"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/httpx"
	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/app"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
)

type handlers struct {
	svc *app.Service
}

type accountResponse struct {
	ID          uuid.UUID    `json:"id"`
	Status      string       `json:"status"`
	Currency    string       `json:"currency"`
	Balance     money.Amount `json:"balance"`
	HeldAmount  money.Amount `json:"held_amount"`
	Available   money.Amount `json:"available"`
	BalanceAsOf time.Time    `json:"balance_as_of"`
}

type entryResponse struct {
	ID            int64        `json:"id"`
	TransactionID uuid.UUID    `json:"transaction_id"`
	Direction     string       `json:"direction"`
	Amount        money.Amount `json:"amount"`
	BalanceAfter  money.Amount `json:"balance_after"`
	EntryRole     string       `json:"entry_role"`
	CreatedAt     time.Time    `json:"created_at"`
}

type entriesResponse struct {
	Entries    []entryResponse `json:"entries"`
	NextCursor string          `json:"next_cursor,omitempty"`
}

func (h *handlers) account(w http.ResponseWriter, r *http.Request) {
	acc, ok := h.ownedAccount(w, r)
	if !ok {
		return
	}
	httpx.WriteJSON(w, http.StatusOK, accountResponse{
		ID:          acc.ID,
		Status:      string(acc.Status),
		Currency:    string(acc.Currency),
		Balance:     acc.Balance,
		HeldAmount:  acc.HeldAmount,
		Available:   acc.Available(),
		BalanceAsOf: time.Now().UTC(),
	})
}

func (h *handlers) entries(w http.ResponseWriter, r *http.Request) {
	acc, ok := h.ownedAccount(w, r)
	if !ok {
		return
	}
	query := r.URL.Query()

	limit, err := httpx.Limit(query.Get("limit"))
	if err != nil {
		httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_LIMIT", err.Error())
		return
	}
	before, err := httpx.DecodeCursor(query.Get("cursor"))
	if err != nil {
		httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_CURSOR", err.Error())
		return
	}
	from, ok := parseTimeParam(w, r, query.Get("from"), "from")
	if !ok {
		return
	}
	to, ok := parseTimeParam(w, r, query.Get("to"), "to")
	if !ok {
		return
	}
	if from != nil && to != nil && from.After(*to) {
		httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_DATE_RANGE", "from must not be after to.")
		return
	}

	page, err := h.svc.Entries(r.Context(), acc.ID, app.EntriesQuery{
		BeforeID: before,
		From:     from,
		To:       to,
		Limit:    limit,
	})
	if err != nil {
		httpx.WriteProblem(w, r, http.StatusInternalServerError, "INTERNAL", "Could not read entries.")
		return
	}
	out := entriesResponse{Entries: make([]entryResponse, 0, len(page.Entries))}
	for _, e := range page.Entries {
		out.Entries = append(out.Entries, entryResponse{
			ID:            e.ID,
			TransactionID: e.TransactionID,
			Direction:     string(e.Direction),
			Amount:        e.Amount,
			BalanceAfter:  e.BalanceAfter,
			EntryRole:     string(e.Role),
			CreatedAt:     e.CreatedAt,
		})
	}
	if page.NextID != nil {
		out.NextCursor = httpx.EncodeCursor(*page.NextID)
	}
	httpx.WriteJSON(w, http.StatusOK, out)
}

// ownedAccount returns the account only when it belongs to the caller; another
// owner's account is 404 to avoid leaking existence (T-20/BOLA).
func (h *handlers) ownedAccount(w http.ResponseWriter, r *http.Request) (domain.Account, bool) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httpx.WriteProblem(w, r, http.StatusNotFound, "ACCOUNT_NOT_FOUND", "Account not found.")
		return domain.Account{}, false
	}
	identity, ok := identityFrom(r.Context())
	if !ok {
		httpx.WriteProblem(w, r, http.StatusUnauthorized, "UNAUTHENTICATED", "Missing identity.")
		return domain.Account{}, false
	}
	acc, err := h.svc.Account(r.Context(), id)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			httpx.WriteProblem(w, r, http.StatusNotFound, "ACCOUNT_NOT_FOUND", "Account not found.")
			return domain.Account{}, false
		}
		httpx.WriteProblem(w, r, http.StatusInternalServerError, "INTERNAL", "Could not read account.")
		return domain.Account{}, false
	}
	if acc.OwnerID != identity {
		httpx.WriteProblem(w, r, http.StatusNotFound, "ACCOUNT_NOT_FOUND", "Account not found.")
		return domain.Account{}, false
	}
	return acc, true
}

func parseTimeParam(w http.ResponseWriter, r *http.Request, raw, name string) (*time.Time, bool) {
	if raw == "" {
		return nil, true
	}
	parsed, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_DATE_RANGE", name+" must be RFC3339.")
		return nil, false
	}
	return &parsed, true
}
