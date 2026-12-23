package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/httpx"
	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/app"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/domain"
)

const (
	maxBodyBytes      = 64 << 10
	idempotencyHeader = "Idempotency-Key"
	maxIdempotencyKey = 255
)

type handlers struct {
	svc *app.Service
}

type createRequest struct {
	SenderAccountID   uuid.UUID    `json:"sender_account_id"`
	ReceiverAccountID uuid.UUID    `json:"receiver_account_id"`
	Amount            money.Amount `json:"amount"`
	Currency          string       `json:"currency"`
	Note              *string      `json:"note"`
}

type links struct {
	Self    string `json:"self"`
	History string `json:"history,omitempty"`
}

type transferResponse struct {
	ID            uuid.UUID    `json:"id"`
	Status        string       `json:"status"`
	FailureReason *string      `json:"failure_reason,omitempty"`
	Amount        money.Amount `json:"amount"`
	Currency      string       `json:"currency"`
	Note          *string      `json:"note,omitempty"`
	CreatedAt     time.Time    `json:"created_at"`
	DeadlineAt    time.Time    `json:"deadline_at"`
	Links         links        `json:"links"`
}

type listResponse struct {
	Transfers  []transferResponse `json:"transfers"`
	NextCursor string             `json:"next_cursor,omitempty"`
}

type historyEntry struct {
	ID         int64          `json:"id"`
	FromStatus *domain.Status `json:"from_status"`
	ToStatus   domain.Status  `json:"to_status"`
	Reason     *string        `json:"reason,omitempty"`
	CreatedAt  time.Time      `json:"created_at"`
}

type historyResponse struct {
	History []historyEntry `json:"history"`
}

func (h *handlers) create(w http.ResponseWriter, r *http.Request) {
	identity, ok := identityFrom(r.Context())
	if !ok {
		httpx.WriteProblem(w, r, http.StatusUnauthorized, "UNAUTHENTICATED", "Missing identity.")
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	var req createRequest
	if !decodeCreate(w, r, &req) {
		return
	}
	result, err := h.svc.Create(r.Context(), domain.CreateInput{
		UserID:            identity,
		SenderAccountID:   req.SenderAccountID,
		ReceiverAccountID: req.ReceiverAccountID,
		Amount:            req.Amount,
		Currency:          domain.Currency(req.Currency),
		Note:              req.Note,
		TraceID:           httpx.RequestIDFrom(r.Context()),
		IdempotencyKey:    key,
	}, renderCreate)
	if err != nil {
		writeDomainError(w, r, err)
		return
	}
	if result.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	if result.TransferID != uuid.Nil {
		w.Header().Set("Location", transferPath(result.TransferID))
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(result.Status)
	_, _ = w.Write(result.Body)
}

func (h *handlers) transfer(w http.ResponseWriter, r *http.Request) {
	tr, ok := h.owned(w, r)
	if !ok {
		return
	}
	httpx.WriteJSON(w, http.StatusOK, transferBody(tr, true))
}

func (h *handlers) history(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(w, r)
	if !ok {
		return
	}
	identity, ok := identityFrom(r.Context())
	if !ok {
		httpx.WriteProblem(w, r, http.StatusUnauthorized, "UNAUTHENTICATED", "Missing identity.")
		return
	}
	changes, err := h.svc.History(r.Context(), identity, id)
	if err != nil {
		writeDomainError(w, r, err)
		return
	}
	out := historyResponse{History: make([]historyEntry, 0, len(changes))}
	for _, c := range changes {
		out.History = append(out.History, historyEntry{
			ID:         c.ID,
			FromStatus: c.FromStatus,
			ToStatus:   c.ToStatus,
			Reason:     c.Reason,
			CreatedAt:  c.CreatedAt,
		})
	}
	httpx.WriteJSON(w, http.StatusOK, out)
}

func (h *handlers) list(w http.ResponseWriter, r *http.Request) {
	identity, ok := identityFrom(r.Context())
	if !ok {
		httpx.WriteProblem(w, r, http.StatusUnauthorized, "UNAUTHENTICATED", "Missing identity.")
		return
	}
	limit, err := httpx.Limit(r.URL.Query().Get("limit"))
	if err != nil {
		httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_LIMIT", err.Error())
		return
	}
	var before *uuid.UUID
	if raw := r.URL.Query().Get("cursor"); raw != "" {
		id, err := uuid.Parse(raw)
		if err != nil {
			httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_CURSOR", "cursor must be a transfer id.")
			return
		}
		before = &id
	}
	page, err := h.svc.List(r.Context(), identity, app.ListQuery{BeforeID: before, Limit: limit})
	if err != nil {
		writeDomainError(w, r, err)
		return
	}
	out := listResponse{Transfers: make([]transferResponse, 0, len(page.Transfers))}
	for _, tr := range page.Transfers {
		out.Transfers = append(out.Transfers, transferBody(tr, false))
	}
	if page.NextID != nil {
		out.NextCursor = page.NextID.String()
	}
	httpx.WriteJSON(w, http.StatusOK, out)
}

// owned returns the transfer only when it belongs to the caller; another
// owner's transfer is 404 to avoid leaking existence.
func (h *handlers) owned(w http.ResponseWriter, r *http.Request) (domain.Transfer, bool) {
	id, ok := parseID(w, r)
	if !ok {
		return domain.Transfer{}, false
	}
	identity, ok := identityFrom(r.Context())
	if !ok {
		httpx.WriteProblem(w, r, http.StatusUnauthorized, "UNAUTHENTICATED", "Missing identity.")
		return domain.Transfer{}, false
	}
	tr, err := h.svc.Transfer(r.Context(), identity, id)
	if err != nil {
		writeDomainError(w, r, err)
		return domain.Transfer{}, false
	}
	return tr, true
}

// idempotencyKey enforces the header contract at the trust boundary: no trim,
// case-sensitive, 1..255 printable ASCII bytes.
func idempotencyKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	key := r.Header.Get(idempotencyHeader)
	if key == "" {
		httpx.WriteProblem(w, r, http.StatusBadRequest, "IDEMPOTENCY_KEY_REQUIRED",
			"Idempotency-Key header is required.")
		return "", false
	}
	if len(key) > maxIdempotencyKey || !printableASCII(key) {
		httpx.WriteProblem(w, r, http.StatusBadRequest, "VALIDATION_ERROR",
			"Idempotency-Key must be 1..255 printable ASCII characters.")
		return "", false
	}
	return key, true
}

func printableASCII(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

func renderCreate(tr domain.Transfer) (int, []byte, error) {
	body, err := json.Marshal(transferBody(tr, true))
	if err != nil {
		return 0, nil, err
	}
	return http.StatusAccepted, body, nil
}

func parseID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httpx.WriteProblem(w, r, http.StatusNotFound, "NOT_FOUND", "Transfer not found.")
		return uuid.Nil, false
	}
	return id, true
}

func decodeCreate(w http.ResponseWriter, r *http.Request, dst *createRequest) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		httpx.WriteProblem(w, r, http.StatusBadRequest, "VALIDATION_ERROR",
			"Body must be one JSON object with known fields and an integer amount as a string.")
		return false
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		httpx.WriteProblem(w, r, http.StatusBadRequest, "VALIDATION_ERROR", "Body must contain exactly one JSON object.")
		return false
	}
	return true
}

func writeDomainError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, domain.ErrSameAccount):
		httpx.WriteProblem(w, r, http.StatusUnprocessableEntity, "SAME_ACCOUNT",
			"Sender and receiver accounts must differ.")
	case errors.Is(err, domain.ErrInvalidAmount):
		httpx.WriteProblem(w, r, http.StatusBadRequest, "VALIDATION_ERROR", "amount must be a positive integer.")
	case errors.Is(err, domain.ErrUnsupportedCurrency):
		httpx.WriteProblem(w, r, http.StatusBadRequest, "VALIDATION_ERROR", "currency must be IDR.")
	case errors.Is(err, domain.ErrInvalidAccount), errors.Is(err, domain.ErrInvalidUser):
		httpx.WriteProblem(w, r, http.StatusBadRequest, "VALIDATION_ERROR", "sender and receiver accounts are required and must be valid UUIDs.")
	case errors.Is(err, domain.ErrIdempotencyKeyReused):
		httpx.WriteProblem(w, r, http.StatusUnprocessableEntity, "IDEMPOTENCY_KEY_REUSED",
			"Idempotency-Key was already used with a different payload.")
	case errors.Is(err, domain.ErrRequestInProgress):
		w.Header().Set("Retry-After", "1")
		httpx.WriteProblem(w, r, http.StatusConflict, "REQUEST_IN_PROGRESS",
			"Request with this Idempotency-Key is still in progress.")
	case errors.Is(err, domain.ErrInvalidPage):
		httpx.WriteProblem(w, r, http.StatusBadRequest, "INVALID_LIMIT", err.Error())
	case errors.Is(err, domain.ErrNotFound):
		httpx.WriteProblem(w, r, http.StatusNotFound, "NOT_FOUND", "Transfer not found.")
	default:
		httpx.WriteProblem(w, r, http.StatusInternalServerError, "INTERNAL", "Transfer operation failed.")
	}
}

func transferPath(id uuid.UUID) string { return "/v1/transfers/" + id.String() }

func transferBody(tr domain.Transfer, withHistory bool) transferResponse {
	body := transferResponse{
		ID:            tr.ID,
		Status:        string(tr.Status),
		FailureReason: tr.FailureReason,
		Amount:        tr.Amount,
		Currency:      string(tr.Currency),
		Note:          tr.Note,
		CreatedAt:     tr.CreatedAt,
		DeadlineAt:    tr.DeadlineAt,
		Links:         links{Self: transferPath(tr.ID)},
	}
	if withHistory {
		body.Links.History = transferPath(tr.ID) + "/history"
	}
	return body
}
