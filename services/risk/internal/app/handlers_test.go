package app_test

// Risk handler tests pin FR-RSK-01 (limit per transaksi), FR-RSK-02 (velocity),
// FR-RSK-03 (reason_code) and FR-RSK-04 (ubah aturan tanpa deploy), TRD v1 §4.4.

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/reason"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/risk/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/risk/internal/app"
	"github.com/rohmantr/saga-pattern/services/risk/migrations"
)

type fixture struct {
	pool     *pgxpool.Pool
	store    *postgres.Store
	svc      *app.Service
	transfer uuid.UUID
	sender   uuid.UUID
	payload  []byte
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	return newFixtureAmount(t, 150_000)
}

func newFixtureAmount(t *testing.T, amount int64) fixture {
	t.Helper()
	return newFixtureOn(t, testdb.Pool(t, migrations.Up), uuid.Must(uuid.NewV7()), amount)
}

func newFixtureOn(t *testing.T, pool *pgxpool.Pool, senderID uuid.UUID, amount int64) fixture {
	t.Helper()
	store := postgres.New(pool)
	transferID := uuid.Must(uuid.NewV7())
	payload, err := proto.Marshal(&pb.TransferInitiated{
		TransferId:      transferID.String(),
		SenderAccountId: senderID.String(),
		AmountMinor:     amount,
		Currency:        "IDR",
	})
	if err != nil {
		t.Fatalf("marshal transfer.initiated: %v", err)
	}
	return fixture{
		pool:     pool,
		store:    store,
		svc:      app.New(store),
		transfer: transferID,
		sender:   senderID,
		payload:  payload,
	}
}

func (f fixture) event(id uuid.UUID) idempotency.Event {
	return idempotency.Event{
		ID:            id,
		Type:          "transfer.initiated",
		Producer:      "transfer-service",
		Subject:       eventbus.SubjectTransferInitiated,
		Payload:       f.payload,
		CorrelationID: f.transfer,
		TraceID:       "trace-risk",
		ReceivedAt:    time.Now(),
	}
}

// BND-022: a repeated transfer.initiated leaves exactly one decision, one
// risk.approved and one audit record.
func TestRiskHandlerDuplicateEvent(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	ev := f.event(uuid.Must(uuid.NewV7()))
	handler := f.svc.HandleTransferInitiated()

	for i := range 5 {
		res := idempotency.Run(ctx, f.store, "risk-transfer-initiated", ev, handler)
		if res.Err != nil || res.Poison || res.Skipped != (i > 0) {
			t.Fatalf("delivery %d: %+v", i, res)
		}
	}

	assertDecisionCount(t, ctx, f.pool, f.transfer, 1)
	assertOutboxCount(t, ctx, f.pool, eventbus.SubjectRiskApproved, f.transfer, 1)
	assertOutboxSubjectCount(t, ctx, f.pool, eventbus.SubjectAuditRecord, 1)
}

// BND-022: a second event with a different id for the same transfer is still
// only one decision, because decisions are idempotent per transfer.
func TestRiskHandlerDistinctEventSameTransfer(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	handler := f.svc.HandleTransferInitiated()

	for range 2 {
		res := idempotency.Run(ctx, f.store, "risk-transfer-initiated", f.event(uuid.Must(uuid.NewV7())), handler)
		if res.Err != nil || res.Poison {
			t.Fatalf("run: %+v", res)
		}
	}

	assertDecisionCount(t, ctx, f.pool, f.transfer, 1)
	assertOutboxCount(t, ctx, f.pool, eventbus.SubjectRiskApproved, f.transfer, 1)
}

// BND-022: an approval stores the decision fields and emits risk.approved with
// the decision id, causation and correlation wired to the triggering event.
func TestRiskHandlerApproval(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	ev := f.event(uuid.Must(uuid.NewV7()))
	handler := f.svc.HandleTransferInitiated()

	res := idempotency.Run(ctx, f.store, "risk-transfer-initiated", ev, handler)
	if res.Err != nil || res.Poison {
		t.Fatalf("run: %+v", res)
	}

	var decisionID uuid.UUID
	var decision, reasonCode, currency string
	var amount int64
	var sender uuid.UUID
	var rulesHit []string
	if err := f.pool.QueryRow(ctx, `
		SELECT id, decision, reason_code, rules_hit, sender_account_id, amount_minor, currency
		FROM risk_decisions WHERE transfer_id = $1`, f.transfer).
		Scan(&decisionID, &decision, &reasonCode, &rulesHit, &sender, &amount, &currency); err != nil {
		t.Fatalf("decision row: %v", err)
	}
	if decision != "APPROVED" {
		t.Errorf("decision = %q, want APPROVED", decision)
	}
	if reasonCode != "" {
		t.Errorf("reason_code = %q, want empty for approval", reasonCode)
	}
	if len(rulesHit) != 0 {
		t.Errorf("rules_hit = %v, want empty for approval", rulesHit)
	}
	if sender != f.sender || amount != 150_000 || currency != "IDR" {
		t.Errorf("sender/amount/currency = %s/%d/%s, want %s/150000/IDR", sender, amount, currency, f.sender)
	}

	var env []byte
	if err := f.pool.QueryRow(ctx, `
		SELECT payload FROM outbox WHERE subject = $1 AND aggregate_id = $2`,
		eventbus.SubjectRiskApproved, f.transfer).Scan(&env); err != nil {
		t.Fatalf("risk.approved row: %v", err)
	}
	decoded, err := eventbus.UnmarshalEnvelope(env)
	if err != nil {
		t.Fatalf("envelope: %v", err)
	}
	var approved pb.RiskApproved
	if err := proto.Unmarshal(decoded.GetPayload(), &approved); err != nil {
		t.Fatalf("payload: %v", err)
	}
	if approved.GetDecisionId() != decisionID.String() {
		t.Errorf("risk.approved decision_id = %q, want %s", approved.GetDecisionId(), decisionID)
	}
	if decoded.GetCorrelationId() != f.transfer.String() {
		t.Errorf("correlation_id = %q, want %s", decoded.GetCorrelationId(), f.transfer)
	}
	if decoded.GetCausationId() != ev.ID.String() {
		t.Errorf("causation_id = %q, want %s", decoded.GetCausationId(), ev.ID)
	}

	if got := riskDecisionCount(t, "APPROVED"); got < 1 {
		t.Errorf("payflow_risk_decisions_total{decision=APPROVED} = %v, want >= 1", got)
	}
}

// BND-022: MAX_PER_TX reads its limit from risk_rules; amounts strictly above
// the seeded 10.000.000 are REJECTED with MAX_PER_TX_EXCEEDED, at or below are
// APPROVED.
func TestRiskHandlerMaxPerTxBoundary(t *testing.T) {
	const limit = int64(10_000_000)
	for _, tc := range []struct {
		name   string
		amount int64
		want   string
	}{
		{"below", limit - 1, "APPROVED"},
		{"at", limit, "APPROVED"},
		{"above", limit + 1, "REJECTED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f := newFixtureAmount(t, tc.amount)
			ev := f.event(uuid.Must(uuid.NewV7()))
			res := idempotency.Run(ctx, f.store, "risk-transfer-initiated", ev, f.svc.HandleTransferInitiated())
			if res.Err != nil || res.Poison {
				t.Fatalf("run: %+v", res)
			}

			var decision, reasonCode string
			var rulesHit []string
			if err := f.pool.QueryRow(ctx, `
				SELECT decision, reason_code, rules_hit
				FROM risk_decisions WHERE transfer_id = $1`, f.transfer).
				Scan(&decision, &reasonCode, &rulesHit); err != nil {
				t.Fatalf("decision row: %v", err)
			}
			if decision != tc.want {
				t.Errorf("decision = %q, want %q", decision, tc.want)
			}

			if tc.want == "APPROVED" {
				assertOutboxCount(t, ctx, f.pool, eventbus.SubjectRiskApproved, f.transfer, 1)
				return
			}
			if reasonCode != reason.MaxPerTxExceeded {
				t.Errorf("reason_code = %q, want %q", reasonCode, reason.MaxPerTxExceeded)
			}
			if len(rulesHit) != 1 || rulesHit[0] != "MAX_PER_TX" {
				t.Errorf("rules_hit = %v, want [MAX_PER_TX]", rulesHit)
			}
			assertOutboxCount(t, ctx, f.pool, eventbus.SubjectRiskRejected, f.transfer, 1)
			assertOutboxSubjectCount(t, ctx, f.pool, eventbus.SubjectAuditRecord, 1)

			var env []byte
			if err := f.pool.QueryRow(ctx, `
				SELECT payload FROM outbox WHERE subject = $1 AND aggregate_id = $2`,
				eventbus.SubjectRiskRejected, f.transfer).Scan(&env); err != nil {
				t.Fatalf("risk.rejected row: %v", err)
			}
			decoded, err := eventbus.UnmarshalEnvelope(env)
			if err != nil {
				t.Fatalf("envelope: %v", err)
			}
			var rejected pb.RiskRejected
			if err := proto.Unmarshal(decoded.GetPayload(), &rejected); err != nil {
				t.Fatalf("payload: %v", err)
			}
			if rejected.GetReasonCode() != reason.MaxPerTxExceeded {
				t.Errorf("risk.rejected reason_code = %q, want %q", rejected.GetReasonCode(), reason.MaxPerTxExceeded)
			}
			if rejected.GetTransferId() != f.transfer.String() {
				t.Errorf("risk.rejected transfer_id = %q, want %s", rejected.GetTransferId(), f.transfer)
			}
			if got := riskDecisionCount(t, "REJECTED"); got < 1 {
				t.Errorf("payflow_risk_decisions_total{decision=REJECTED} = %v, want >= 1", got)
			}
		})
	}
}

// BND-022: DAILY_LIMIT sums the APPROVED decisions of one sender in the
// Jakarta calendar day. A rejected attempt does not consume budget, and an
// approval at the exact remaining budget still passes.
func TestRiskHandlerDailyLimit(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	sender := uuid.Must(uuid.NewV7())
	setRuleParams(t, pool, "DAILY_LIMIT", `{"amount_minor": 500000}`)

	first := newFixtureOn(t, pool, sender, 300_000)
	runDecision(t, first)
	assertDecision(t, ctx, pool, first.transfer, "APPROVED", "")

	over := newFixtureOn(t, pool, sender, 300_000)
	runDecision(t, over)
	assertDecision(t, ctx, pool, over.transfer, "REJECTED", reason.DailyLimitExceeded)
	assertRulesHit(t, ctx, pool, over.transfer, "DAILY_LIMIT")
	assertOutboxCount(t, ctx, pool, eventbus.SubjectRiskRejected, over.transfer, 1)

	atBudget := newFixtureOn(t, pool, sender, 200_000)
	runDecision(t, atBudget)
	assertDecision(t, ctx, pool, atBudget.transfer, "APPROVED", "")

	overByOne := newFixtureOn(t, pool, sender, 1)
	runDecision(t, overByOne)
	assertDecision(t, ctx, pool, overByOne.transfer, "REJECTED", reason.DailyLimitExceeded)
	assertRulesHit(t, ctx, pool, overByOne.transfer, "DAILY_LIMIT")
}

// BND-022: a repeated transfer.initiated does not shift the daily aggregate.
func TestRiskHandlerDailyLimitDuplicateEvent(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	sender := uuid.Must(uuid.NewV7())
	setRuleParams(t, pool, "DAILY_LIMIT", `{"amount_minor": 500000}`)

	first := newFixtureOn(t, pool, sender, 300_000)
	for range 4 {
		res := idempotency.Run(ctx, first.store, "risk-transfer-initiated", first.event(uuid.Must(uuid.NewV7())), first.svc.HandleTransferInitiated())
		if res.Err != nil || res.Poison {
			t.Fatalf("run: %+v", res)
		}
	}

	second := newFixtureOn(t, pool, sender, 200_000)
	runDecision(t, second)
	assertDecision(t, ctx, pool, second.transfer, "APPROVED", "")
}

// BND-022: two parallel transfers that each fit under the remaining daily
// budget but not together yield exactly one approval.
func TestRiskHandlerDailyLimitConcurrency(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	sender := uuid.Must(uuid.NewV7())
	setRuleParams(t, pool, "DAILY_LIMIT", `{"amount_minor": 500000}`)

	fixtures := []fixture{
		newFixtureOn(t, pool, sender, 300_000),
		newFixtureOn(t, pool, sender, 300_000),
	}
	var wg sync.WaitGroup
	for _, f := range fixtures {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res := idempotency.Run(ctx, f.store, "risk-transfer-initiated", f.event(uuid.Must(uuid.NewV7())), f.svc.HandleTransferInitiated())
			if res.Err != nil || res.Poison {
				t.Errorf("run: %+v", res)
			}
		}()
	}
	wg.Wait()

	var approved, rejected int
	for _, f := range fixtures {
		var decision, reasonCode string
		if err := pool.QueryRow(ctx, `
			SELECT decision, reason_code FROM risk_decisions WHERE transfer_id = $1`, f.transfer).
			Scan(&decision, &reasonCode); err != nil {
			t.Fatalf("decision row: %v", err)
		}
		switch {
		case decision == "APPROVED" && reasonCode == "":
			approved++
		case decision == "REJECTED" && reasonCode == reason.DailyLimitExceeded:
			rejected++
		default:
			t.Errorf("transfer %s: decision/reason = %q/%q", f.transfer, decision, reasonCode)
		}
	}
	if approved != 1 || rejected != 1 {
		t.Errorf("approved/rejected = %d/%d, want 1/1", approved, rejected)
	}

	var spent int64
	if err := pool.QueryRow(ctx, `
		SELECT COALESCE(sum(amount_minor), 0) FROM risk_decisions
		WHERE sender_account_id = $1 AND decision = 'APPROVED'`, sender).Scan(&spent); err != nil {
		t.Fatalf("sum approved: %v", err)
	}
	if spent != 300_000 {
		t.Errorf("approved sum = %d, want 300000", spent)
	}
}

// BND-022: when MAX_PER_TX and DAILY_LIMIT are both breached, rules_hit keeps
// every code and reason_code follows the fixed priority with MAX_PER_TX first.
func TestRiskHandlerRulesHitPriority(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	setRuleParams(t, pool, "DAILY_LIMIT", `{"amount_minor": 500000}`)

	f := newFixtureOn(t, pool, uuid.Must(uuid.NewV7()), 10_000_001)
	runDecision(t, f)
	assertDecision(t, ctx, pool, f.transfer, "REJECTED", reason.MaxPerTxExceeded)
	assertRulesHit(t, ctx, pool, f.transfer, "MAX_PER_TX", "DAILY_LIMIT")
}

// BND-022: a disabled MAX_PER_TX row is skipped, so an over-limit amount is
// still approved while the row stays in the table.
func TestRiskHandlerDisabledRuleSkipped(t *testing.T) {
	ctx := context.Background()
	f := newFixtureAmount(t, 10_000_001)
	if _, err := f.pool.Exec(ctx, "UPDATE risk_rules SET enabled = false WHERE code = 'MAX_PER_TX'"); err != nil {
		t.Fatalf("disable rule: %v", err)
	}

	res := idempotency.Run(ctx, f.store, "risk-transfer-initiated", f.event(uuid.Must(uuid.NewV7())), f.svc.HandleTransferInitiated())
	if res.Err != nil || res.Poison {
		t.Fatalf("run: %+v", res)
	}

	var decision, reasonCode string
	if err := f.pool.QueryRow(ctx, `
		SELECT decision, reason_code FROM risk_decisions WHERE transfer_id = $1`, f.transfer).
		Scan(&decision, &reasonCode); err != nil {
		t.Fatalf("decision row: %v", err)
	}
	if decision != "APPROVED" || reasonCode != "" {
		t.Errorf("decision/reason = %q/%q, want APPROVED/\"\"", decision, reasonCode)
	}
}

// BND-022: invalid params make the rule unreadable; the row is skipped instead
// of failing the decision. riskd startup catches invalid params separately.
func TestRiskHandlerInvalidParamsSkipped(t *testing.T) {
	ctx := context.Background()
	f := newFixtureAmount(t, 10_000_001)
	if _, err := f.pool.Exec(ctx, `UPDATE risk_rules SET params = '"boom"' WHERE code = 'MAX_PER_TX'`); err != nil {
		t.Fatalf("break params: %v", err)
	}

	res := idempotency.Run(ctx, f.store, "risk-transfer-initiated", f.event(uuid.Must(uuid.NewV7())), f.svc.HandleTransferInitiated())
	if res.Err != nil || res.Poison {
		t.Fatalf("run: %+v", res)
	}

	var decision string
	if err := f.pool.QueryRow(ctx, `
		SELECT decision FROM risk_decisions WHERE transfer_id = $1`, f.transfer).Scan(&decision); err != nil {
		t.Fatalf("decision row: %v", err)
	}
	if decision != "APPROVED" {
		t.Errorf("decision = %q, want APPROVED", decision)
	}
}

// BND-022: startup validation rejects an incomplete seed, invalid params, and
// passes on the migrated seed including disabled rows.
func TestValidateSeed(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		mutate  func(t *testing.T, pool *pgxpool.Pool)
		wantErr bool
	}{
		{name: "seed as migrated", wantErr: false},
		{
			name: "missing rule",
			mutate: func(t *testing.T, pool *pgxpool.Pool) {
				if _, err := pool.Exec(ctx, "DELETE FROM risk_rules WHERE code = 'VELOCITY'"); err != nil {
					t.Fatalf("delete rule: %v", err)
				}
			},
			wantErr: true,
		},
		{
			name: "invalid params",
			mutate: func(t *testing.T, pool *pgxpool.Pool) {
				if _, err := pool.Exec(ctx, "UPDATE risk_rules SET params = '{\"amount_minor\": 0}' WHERE code = 'MAX_PER_TX'"); err != nil {
					t.Fatalf("update params: %v", err)
				}
			},
			wantErr: true,
		},
		{
			name: "malformed params json",
			mutate: func(t *testing.T, pool *pgxpool.Pool) {
				if _, err := pool.Exec(ctx, `UPDATE risk_rules SET params = '"boom"' WHERE code = 'VELOCITY'`); err != nil {
					t.Fatalf("update params: %v", err)
				}
			},
			wantErr: true,
		},
		{
			name: "invalid daily limit params",
			mutate: func(t *testing.T, pool *pgxpool.Pool) {
				if _, err := pool.Exec(ctx, "UPDATE risk_rules SET params = '{\"amount_minor\": 0}' WHERE code = 'DAILY_LIMIT'"); err != nil {
					t.Fatalf("update params: %v", err)
				}
			},
			wantErr: true,
		},
		{
			name: "disabled row still counts as seeded",
			mutate: func(t *testing.T, pool *pgxpool.Pool) {
				if _, err := pool.Exec(ctx, "UPDATE risk_rules SET enabled = false WHERE code = 'DAILY_LIMIT'"); err != nil {
					t.Fatalf("disable rule: %v", err)
				}
			},
			wantErr: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := testdb.Pool(t, migrations.Up)
			if tc.mutate != nil {
				tc.mutate(t, pool)
			}
			err := app.ValidateSeed(ctx, postgres.New(pool))
			if tc.wantErr && err == nil {
				t.Error("ValidateSeed = nil, want error")
			}
			if !tc.wantErr && err != nil {
				t.Errorf("ValidateSeed = %v, want nil", err)
			}
		})
	}
}

func runDecision(t *testing.T, f fixture) {
	t.Helper()
	res := idempotency.Run(context.Background(), f.store, "risk-transfer-initiated", f.event(uuid.Must(uuid.NewV7())), f.svc.HandleTransferInitiated())
	if res.Err != nil || res.Poison {
		t.Fatalf("run: %+v", res)
	}
}

func setRuleParams(t *testing.T, pool *pgxpool.Pool, code, params string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), "UPDATE risk_rules SET params = $2::jsonb WHERE code = $1", code, params); err != nil {
		t.Fatalf("set %s params: %v", code, err)
	}
}

func assertDecision(t *testing.T, ctx context.Context, pool *pgxpool.Pool, transferID uuid.UUID, wantDecision, wantReason string) {
	t.Helper()
	var decision, reasonCode string
	if err := pool.QueryRow(ctx, `
		SELECT decision, reason_code FROM risk_decisions WHERE transfer_id = $1`, transferID).
		Scan(&decision, &reasonCode); err != nil {
		t.Fatalf("decision row: %v", err)
	}
	if decision != wantDecision || reasonCode != wantReason {
		t.Errorf("decision/reason = %q/%q, want %q/%q", decision, reasonCode, wantDecision, wantReason)
	}
}

func assertRulesHit(t *testing.T, ctx context.Context, pool *pgxpool.Pool, transferID uuid.UUID, want ...string) {
	t.Helper()
	var rulesHit []string
	if err := pool.QueryRow(ctx, `
		SELECT rules_hit FROM risk_decisions WHERE transfer_id = $1`, transferID).Scan(&rulesHit); err != nil {
		t.Fatalf("rules_hit: %v", err)
	}
	if len(rulesHit) != len(want) {
		t.Errorf("rules_hit = %v, want %v", rulesHit, want)
		return
	}
	for i := range want {
		if rulesHit[i] != want[i] {
			t.Errorf("rules_hit = %v, want %v", rulesHit, want)
			return
		}
	}
}

func assertDecisionCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, transferID uuid.UUID, want int) {
	t.Helper()
	var got int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM risk_decisions WHERE transfer_id = $1", transferID).Scan(&got); err != nil {
		t.Fatalf("count decisions: %v", err)
	}
	if got != want {
		t.Errorf("risk_decisions = %d, want %d", got, want)
	}
}

func assertOutboxCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, subject string, transferID uuid.UUID, want int) {
	t.Helper()
	var got int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE subject = $1 AND aggregate_id = $2", subject, transferID).Scan(&got); err != nil {
		t.Fatalf("count outbox %s: %v", subject, err)
	}
	if got != want {
		t.Errorf("%s outbox rows = %d, want %d", subject, got, want)
	}
}

func assertOutboxSubjectCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, subject string, want int) {
	t.Helper()
	var got int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE subject = $1", subject).Scan(&got); err != nil {
		t.Fatalf("count outbox %s: %v", subject, err)
	}
	if got != want {
		t.Errorf("%s outbox rows = %d, want %d", subject, got, want)
	}
}

func riskDecisionCount(t *testing.T, decision string) int {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "payflow_risk_decisions_total" {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "decision" && l.GetValue() == decision {
					return int(m.GetCounter().GetValue())
				}
			}
		}
	}
	return 0
}

// BND-022: the velocity rule rejects the decision after max_count decisions in
// the window, counting rejected attempts too.
func TestRiskHandlerVelocity(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	sender := uuid.Must(uuid.NewV7())
	setRuleParams(t, pool, "VELOCITY", `{"window_seconds": 60, "max_count": 3}`)

	for range 3 {
		f := newFixtureOn(t, pool, sender, 1_000)
		runDecision(t, f)
		assertDecision(t, ctx, pool, f.transfer, "APPROVED", "")
	}

	over := newFixtureOn(t, pool, sender, 1_000)
	runDecision(t, over)
	assertDecision(t, ctx, pool, over.transfer, "REJECTED", reason.VelocityExceeded)
	assertRulesHit(t, ctx, pool, over.transfer, "VELOCITY")
	assertOutboxCount(t, ctx, pool, eventbus.SubjectRiskRejected, over.transfer, 1)

	afterReject := newFixtureOn(t, pool, sender, 1_000)
	runDecision(t, afterReject)
	assertDecision(t, ctx, pool, afterReject.transfer, "REJECTED", reason.VelocityExceeded)
}

// BND-022: decisions older than the window no longer count.
func TestRiskHandlerVelocityWindowExpires(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	sender := uuid.Must(uuid.NewV7())
	setRuleParams(t, pool, "VELOCITY", `{"window_seconds": 5, "max_count": 2}`)

	for range 2 {
		f := newFixtureOn(t, pool, sender, 1_000)
		runDecision(t, f)
		assertDecision(t, ctx, pool, f.transfer, "APPROVED", "")
	}
	if _, err := pool.Exec(ctx,
		"UPDATE risk_decisions SET created_at = now() - interval '1 minute' WHERE sender_account_id = $1", sender); err != nil {
		t.Fatalf("backdate decisions: %v", err)
	}

	fresh := newFixtureOn(t, pool, sender, 1_000)
	runDecision(t, fresh)
	assertDecision(t, ctx, pool, fresh.transfer, "APPROVED", "")
}
