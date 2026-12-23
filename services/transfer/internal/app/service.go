package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/audit"
	"github.com/rohmantr/saga-pattern/pkg/otelx"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/domain"
)

// Encode turns a created transfer into the response that is stored for replay.
type Encode func(domain.Transfer) (status int, body []byte, err error)

// CreateResult carries the response to write: freshly created or replayed.
type CreateResult struct {
	TransferID uuid.UUID
	Status     int
	Body       []byte
	Replayed   bool
}

type Service struct {
	store    Store
	deadline time.Duration
	ttl      time.Duration
}

func New(store Store, deadline, ttl time.Duration) *Service {
	return &Service{store: store, deadline: deadline, ttl: ttl}
}

// Create records a transfer in PENDING with one initial history row; no saga
// runs in M2, so the status stays PENDING until M3. The key row, transfer,
// history and stored response commit together (ADR-011).
func (s *Service) Create(ctx context.Context, in domain.CreateInput, encode Encode) (CreateResult, error) {
	if in.UserID == uuid.Nil {
		return CreateResult{}, domain.ErrInvalidUser
	}
	if in.SenderAccountID == uuid.Nil || in.ReceiverAccountID == uuid.Nil {
		return CreateResult{}, domain.ErrInvalidAccount
	}
	id, err := domain.NewID()
	if err != nil {
		return CreateResult{}, err
	}
	// The transfer id is the log correlation id, fixed before the outbox write.
	ctx = otelx.WithTransferID(ctx, id.String())
	hash, err := requestHash(in)
	if err != nil {
		return CreateResult{}, err
	}
	now := time.Now().UTC()

	var result CreateResult
	err = s.store.RunTx(ctx, func(tx Tx) error {
		inserted, err := tx.InsertIdempotencyKey(ctx, domain.IdempotencyRecord{
			UserID:      in.UserID,
			Key:         in.IdempotencyKey,
			RequestHash: hash,
			ExpiresAt:   now.Add(s.ttl),
		})
		if err != nil {
			return err
		}
		if !inserted {
			record, err := tx.IdempotencyRecord(ctx, in.UserID, in.IdempotencyKey)
			if err != nil {
				return err
			}
			return replay(record, hash, &result)
		}
		// A recorded key must be answered before payload validation, so a
		// reused key stays 422 even when the new payload would be invalid.
		if err := validate(in); err != nil {
			return err
		}
		transfer := domain.Transfer{
			ID:                id,
			UserID:            in.UserID,
			SenderAccountID:   in.SenderAccountID,
			ReceiverAccountID: in.ReceiverAccountID,
			Amount:            in.Amount,
			Currency:          in.Currency,
			Status:            domain.StatusPending,
			Note:              in.Note,
			TraceID:           in.TraceID,
			DeadlineAt:        now.Add(s.deadline),
			CreatedAt:         now,
		}
		created, err := tx.InsertTransfer(ctx, transfer)
		if err != nil {
			return err
		}
		if err := tx.InsertStatusChange(ctx, domain.StatusChange{
			TransferID: created.ID,
			ToStatus:   domain.StatusPending,
		}); err != nil {
			return err
		}
		if err := writeTransferInitiated(ctx, tx, created); err != nil {
			return err
		}
		if err := (audit.Emitter{Producer: "transfer-service"}).Emit(ctx, tx, audit.Record{
			ActorType:    audit.ActorUser,
			ActorID:      created.UserID,
			Action:       "transfer.create",
			ResourceType: "transfer",
			ResourceID:   created.ID.String(),
			Outcome:      audit.OutcomeSuccess,
			TraceID:      created.TraceID,
			Metadata:     map[string]string{"currency": string(created.Currency)},
		}); err != nil {
			return err
		}
		status, body, err := encode(created)
		if err != nil {
			return err
		}
		if err := tx.CompleteIdempotencyKey(ctx, domain.IdempotencyRecord{
			UserID:         in.UserID,
			Key:            in.IdempotencyKey,
			ResponseStatus: &status,
			ResponseBody:   body,
			TransferID:     &created.ID,
		}); err != nil {
			return err
		}
		result = CreateResult{TransferID: created.ID, Status: status, Body: body}
		return nil
	})
	if err != nil {
		return CreateResult{}, err
	}
	return result, nil
}

// validate applies the payload rules only after the idempotency key is claimed;
// the returned error rolls the new key back with the rest of the transaction.
func validate(in domain.CreateInput) error {
	if in.SenderAccountID == in.ReceiverAccountID {
		return domain.ErrSameAccount
	}
	if in.Amount <= 0 {
		return domain.ErrInvalidAmount
	}
	if in.Currency != domain.CurrencyIDR {
		return domain.ErrUnsupportedCurrency
	}
	return nil
}

func replay(record domain.IdempotencyRecord, hash []byte, result *CreateResult) error {
	if !bytes.Equal(record.RequestHash, hash) {
		return domain.ErrIdempotencyKeyReused
	}
	if record.ResponseStatus == nil {
		return domain.ErrRequestInProgress
	}
	*result = CreateResult{
		Status:   *record.ResponseStatus,
		Body:     record.ResponseBody,
		Replayed: true,
	}
	if record.TransferID != nil {
		result.TransferID = *record.TransferID
	}
	return nil
}

// requestHash fingerprints the fields that define the request intent. Note
// absent and note empty normalize to the same value; JSON formatting of the
// original body never reaches here.
func requestHash(in domain.CreateInput) ([]byte, error) {
	note := ""
	if in.Note != nil {
		note = *in.Note
	}
	canonical, err := json.Marshal(struct {
		SenderAccountID   string `json:"sender_account_id"`
		ReceiverAccountID string `json:"receiver_account_id"`
		Amount            int64  `json:"amount"`
		Currency          string `json:"currency"`
		Note              string `json:"note"`
	}{
		SenderAccountID:   in.SenderAccountID.String(),
		ReceiverAccountID: in.ReceiverAccountID.String(),
		Amount:            int64(in.Amount),
		Currency:          string(in.Currency),
		Note:              note,
	})
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(canonical)
	return sum[:], nil
}
