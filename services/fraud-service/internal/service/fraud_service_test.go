package service_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	fraudv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/fraud/v1"
	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/entity"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/service"
	"github.com/guttosm/x-wallet/services/fraud-service/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The transfer the fixtures of the saga are about, and the event that requested it.
const (
	fixtureTransferID = "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17"
	fixtureEventID    = "0194f3a2-7c1e-7d4b-9a57-3f2b8c6d1e90"
)

// noon is the moment the transfers of these tests are requested around.
var noon = time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

type fraudEnv struct {
	pool *pgxpool.Pool
	repo *postgres.DecisionRepository
}

// newFraudEnv starts one database for a test. The cases that share it each have accounts of their own.
func newFraudEnv(t *testing.T) *fraudEnv {
	t.Helper()

	return &fraudEnv{
		pool: testutil.NewMigratedPostgresPool(t, migrations.FS),
		repo: postgres.NewDecisionRepository(),
	}
}

// service returns a fraud service with its own limits, over the database of the test.
func (e *fraudEnv) service(t *testing.T, transferAmount, dailyAmount int64, velocityCount int, velocityWindow time.Duration) service.FraudService {
	t.Helper()

	limits, err := entity.NewLimits(transferAmount, dailyAmount, velocityCount, velocityWindow)
	require.NoError(t, err)

	return service.NewFraudService(e.repo, limits)
}

// amounts is a service where only the amount rules can be broken:
// R$ 100,00 a transfer and R$ 250,00 a day.
func (e *fraudEnv) amounts(t *testing.T) service.FraudService {
	t.Helper()

	return e.service(t, 10_000, 25_000, 1_000, time.Minute)
}

// velocity is a service where only the velocity rule can be broken: 3 transfers in 10 minutes.
func (e *fraudEnv) velocity(t *testing.T) service.FraudService {
	t.Helper()

	return e.service(t, 1_000_000, 1_000_000_000, 3, 10*time.Minute)
}

// evaluate handles the event in a transaction of its own, as the inbox does, and commits it unless it fails.
func (e *fraudEnv) evaluate(svc service.FraudService, envelope *events.Envelope) error {
	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := svc.Evaluate(ctx, tx, envelope); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

// evaluateAll has every event checked at once, each in a transaction of its own.
func (e *fraudEnv) evaluateAll(t *testing.T, svc service.FraudService, causes []*events.Envelope) {
	t.Helper()

	var (
		wg     sync.WaitGroup
		start  = make(chan struct{})
		failed = make(chan error, len(causes))
	)

	for _, cause := range causes {
		wg.Add(1)

		go func() {
			defer wg.Done()
			<-start

			if err := e.evaluate(svc, cause); err != nil {
				failed <- err
			}
		}()
	}

	close(start)
	wg.Wait()
	close(failed)

	for err := range failed {
		require.NoError(t, err)
	}
}

func (e *fraudEnv) decision(t *testing.T, transferID string) *entity.Decision {
	t.Helper()

	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	decision, err := e.repo.FindByTransferID(ctx, tx, transferID)
	require.NoError(t, err)

	return decision
}

func (e *fraudEnv) dailyTotal(t *testing.T, accountID, currency string, day time.Time) int64 {
	t.Helper()

	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	total, err := e.repo.DailyTotal(ctx, tx, accountID, currency, day)
	require.NoError(t, err)

	return total
}

// outcome counts the decisions of an account, and adds up what was approved.
func (e *fraudEnv) outcome(t *testing.T, accountID string) (approved, rejected int, approvedAmount int64) {
	t.Helper()

	require.NoError(t, e.pool.QueryRow(context.Background(), `
		SELECT count(*) FILTER (WHERE status = 'APPROVED'),
		       count(*) FILTER (WHERE status = 'REJECTED'),
		       coalesce(sum(amount) FILTER (WHERE status = 'APPROVED'), 0)::bigint
		FROM fraud_decisions WHERE account_id = $1`, accountID).Scan(&approved, &rejected, &approvedAmount))

	return approved, rejected, approvedAmount
}

// announcement is an event waiting in the outbox.
type announcement struct {
	aggregateType string
	eventType     string
	payload       []byte
	publishedAt   *time.Time
}

// announcements returns the events the service stored about a transfer.
func (e *fraudEnv) announcements(t *testing.T, transferID string) []announcement {
	t.Helper()

	rows, err := e.pool.Query(context.Background(),
		"SELECT aggregate_type, event_type, payload, published_at FROM outbox WHERE aggregate_id = $1 ORDER BY created_at, id", transferID)
	require.NoError(t, err)
	defer rows.Close()

	var found []announcement

	for rows.Next() {
		var a announcement
		require.NoError(t, rows.Scan(&a.aggregateType, &a.eventType, &a.payload, &a.publishedAt))
		found = append(found, a)
	}

	require.NoError(t, rows.Err())

	return found
}

// expect checks what was decided about the transfer of an event, and the event that announces it.
// An empty rule means the transfer was approved.
func (e *fraudEnv) expect(t *testing.T, cause *events.Envelope, wantRule entity.Rule) {
	t.Helper()

	wantStatus, wantEvent := entity.DecisionApproved, "FraudApproved"
	if wantRule != "" {
		wantStatus, wantEvent = entity.DecisionRejected, "FraudRejected"
	}

	decision := e.decision(t, cause.AggregateID)
	require.NotNil(t, decision, "The transfer was not decided")
	assert.Equal(t, wantStatus, decision.Status)
	assert.Equal(t, wantRule, decision.Rule)
	assert.Equal(t, wantRule.Reason(), decision.Reason)

	sent := e.announcements(t, cause.AggregateID)
	require.Len(t, sent, 1, "One decision, one event")
	assert.Equal(t, "fraud", sent[0].aggregateType)
	assert.Equal(t, wantEvent, sent[0].eventType)
	assert.Nil(t, sent[0].publishedAt, "The relay publishes it, the service does not")

	// The event respects its schema, and is placed in the flow of the one that caused it
	envelope := contracttest.Conforms(t, sent[0].payload)
	assert.Equal(t, wantEvent, envelope.Type)
	assert.Equal(t, 1, envelope.Version)
	assert.Equal(t, cause.AggregateID, envelope.AggregateID)
	assert.Equal(t, cause.EventID, envelope.CausationID)
	assert.Equal(t, cause.CorrelationID, envelope.CorrelationID)
	assert.Equal(t, cause.SagaID, envelope.SagaID)

	if wantRule == "" {
		var approved fraudv1.FraudApproved
		require.NoError(t, envelope.DecodePayload(&approved))
		assert.Equal(t, cause.AggregateID, approved.GetTransferId())

		return
	}

	var rejected fraudv1.FraudRejected
	require.NoError(t, envelope.DecodePayload(&rejected))
	assert.Equal(t, cause.AggregateID, rejected.GetTransferId())
	assert.Equal(t, wantRule.Reason(), rejected.GetReason())
}

// step is a transfer the service is asked to decide, and the rule that is expected to refuse it.
// An empty rule means the transfer is approved.
type step struct {
	accountID string
	amount    int64
	currency  string
	at        time.Time
	wantRule  entity.Rule
}

// total is what an account is expected to have sent on a day, in one currency.
type total struct {
	accountID string
	currency  string
	day       time.Time
	amount    int64
}

// decide has the service decide the transfers of a case in the order they are listed, and expects
// the decision of each. It stops at the first one that went wrong, since the ones after it build on it.
func (e *fraudEnv) decide(t *testing.T, svc service.FraudService, steps []step) {
	t.Helper()

	for i, transfer := range steps {
		envelope := requested(t, transfer.accountID, transfer.amount, transfer.currency, transfer.at)

		require.NoError(t, e.evaluate(svc, envelope))
		e.expect(t, envelope, transfer.wantRule)

		if t.Failed() {
			t.Fatalf("Transfer %d of the case was not decided as expected: %+v", i+1, transfer)
		}
	}
}

// sent checks what the accounts of a case were allowed to send.
func (e *fraudEnv) sent(t *testing.T, totals []total) {
	t.Helper()

	for _, want := range totals {
		assert.Equal(t, want.amount, e.dailyTotal(t, want.accountID, want.currency, want.day),
			"%s sent in %s on %s", want.accountID, want.currency, want.day.Format(time.DateOnly))
	}
}

// requested builds the TransferRequested event of a new transfer, as the transfer-service publishes it.
func requested(t *testing.T, accountID string, amount int64, currency string, at time.Time) *events.Envelope {
	t.Helper()

	id := uuid.NewString()

	envelope, err := events.New(
		events.Metadata{AggregateID: id, CorrelationID: "req-" + id, SagaID: id},
		&transferv1.TransferRequested{
			TransferId:           id,
			SourceAccountId:      accountID,
			DestinationAccountId: "acc-destination",
			Amount:               amount,
			Currency:             currency,
		})
	require.NoError(t, err)

	envelope.OccurredAt = at

	return envelope
}

// again is the same fact delivered as another event, as a producer that published twice would send it.
func again(cause *events.Envelope) *events.Envelope {
	duplicate := *cause
	duplicate.EventID = uuid.NewString()

	return &duplicate
}

func fixture(t *testing.T, name string) *events.Envelope {
	t.Helper()

	envelope, err := events.Parse(contracttest.Fixture(t, name, 1))
	require.NoError(t, err)

	return envelope
}

// The consumer is tested against the fixture every producer of TransferRequested is held to, and
// what it publishes against the fixtures the consumers of its own events are tested with.
func TestEvaluate_ApprovedTransferIsAnnounced(t *testing.T) {
	t.Parallel()

	env := newFraudEnv(t)
	svc := env.amounts(t)
	cause := fixture(t, "TransferRequested")

	require.NoError(t, env.evaluate(svc, cause))

	env.expect(t, cause, "")

	decision := env.decision(t, fixtureTransferID)
	assert.Equal(t, "acc-001", decision.AccountID, "The rules are applied to the account the money leaves")
	assert.EqualValues(t, 1500, decision.Amount)
	assert.Equal(t, "BRL", decision.Currency)
	assert.Equal(t, time.Date(2026, 12, 3, 14, 7, 31, 482913000, time.UTC), decision.RequestedAt,
		"The transfer is judged at the moment it was requested")
	assert.WithinDuration(t, time.Now(), decision.DecidedAt, time.Minute)

	// The approved amount is added to the day of the account
	assert.EqualValues(t, 1500, env.dailyTotal(t, "acc-001", "BRL", time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)))

	// The event goes to the topic the transfer-service and the ledger read, keyed by the transfer
	sent := env.announcements(t, fixtureTransferID)
	assert.Equal(t, "wallet.fraud.events", events.Topic(sent[0].aggregateType))

	published := contracttest.Conforms(t, sent[0].payload)
	expected := fixture(t, "FraudApproved")
	assert.Equal(t, fixtureEventID, published.CausationID)
	assert.Equal(t, "req-123", published.CorrelationID)
	assert.JSONEq(t, string(expected.Payload), string(published.Payload), "The payload is the one consumers are tested with")
	assert.Equal(t, expected.CausationID, published.CausationID)
	assert.Equal(t, expected.SagaID, published.SagaID)
}

func TestEvaluate_RejectedTransferIsAnnouncedWithTheReason(t *testing.T) {
	t.Parallel()

	env := newFraudEnv(t)

	// The fixture moves R$ 15,00: a limit of R$ 10,00 a transfer refuses it
	svc := env.service(t, 1_000, 25_000, 3, 10*time.Minute)
	cause := fixture(t, "TransferRequested")

	require.NoError(t, env.evaluate(svc, cause))

	env.expect(t, cause, entity.RuleTransferLimit)

	sent := env.announcements(t, fixtureTransferID)
	published := contracttest.Conforms(t, sent[0].payload)

	var payload map[string]string
	require.NoError(t, json.Unmarshal(published.Payload, &payload))
	assert.Equal(t, map[string]string{"transfer_id": fixtureTransferID, "reason": "transfer limit exceeded"}, payload,
		"The reason names the rule, not the limit")

	// A transfer that was refused moves no money, so it is not part of the day
	assert.Zero(t, env.dailyTotal(t, "acc-001", "BRL", time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)))
}

func TestEvaluate_AmountRules(t *testing.T) {
	t.Parallel()

	env := newFraudEnv(t)
	svc := env.amounts(t)

	today := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	tomorrow := today.AddDate(0, 0, 1)

	tests := []struct {
		name   string
		steps  []step
		totals []total
	}{
		{
			name: "a transfer may reach the limit of a transfer, not pass it",
			steps: []step{
				{"acc-transfer-limit", 10_000, "BRL", noon, ""},
				{"acc-transfer-limit", 10_001, "BRL", noon.Add(time.Minute), entity.RuleTransferLimit},
			},
			totals: []total{{"acc-transfer-limit", "BRL", today, 10_000}},
		},
		{
			name: "the transfers of a day may reach the daily limit, not pass it",
			steps: []step{
				{"acc-daily", 10_000, "BRL", noon, ""},
				{"acc-daily", 10_000, "BRL", noon.Add(time.Hour), ""},
				{"acc-daily", 5_001, "BRL", noon.Add(2 * time.Hour), entity.RuleDailyLimit},

				// What was refused used up nothing: the R$ 50,00 that are left can still be sent
				{"acc-daily", 5_000, "BRL", noon.Add(3 * time.Hour), ""},
				{"acc-daily", 1, "BRL", noon.Add(4 * time.Hour), entity.RuleDailyLimit},
			},
			totals: []total{{"acc-daily", "BRL", today, 25_000}},
		},
		{
			name: "a new day starts from zero, at midnight UTC",
			steps: []step{
				{"acc-midnight", 10_000, "BRL", today.Add(20 * time.Hour), ""},
				{"acc-midnight", 10_000, "BRL", today.Add(21 * time.Hour), ""},
				{"acc-midnight", 5_000, "BRL", today.Add(22 * time.Hour), ""},
				{"acc-midnight", 1, "BRL", tomorrow.Add(-time.Microsecond), entity.RuleDailyLimit},

				{"acc-midnight", 10_000, "BRL", tomorrow, ""},
			},
			totals: []total{
				{"acc-midnight", "BRL", today, 25_000},
				{"acc-midnight", "BRL", tomorrow, 10_000},
			},
		},
		{
			name: "a transfer counts on the day it was requested, whenever it is checked",
			steps: []step{
				// The transfers of tomorrow are checked first, and fill their day
				{"acc-late", 10_000, "BRL", tomorrow.Add(time.Hour), ""},
				{"acc-late", 10_000, "BRL", tomorrow.Add(2 * time.Hour), ""},
				{"acc-late", 5_000, "BRL", tomorrow.Add(3 * time.Hour), ""},

				// One that was requested today, and only now arrives, belongs to today
				{"acc-late", 10_000, "BRL", noon, ""},
			},
			totals: []total{
				{"acc-late", "BRL", today, 10_000},
				{"acc-late", "BRL", tomorrow, 25_000},
			},
		},
		{
			name: "each currency has a day of its own",
			steps: []step{
				{"acc-currencies", 10_000, "BRL", noon, ""},
				{"acc-currencies", 10_000, "BRL", noon.Add(time.Hour), ""},
				{"acc-currencies", 5_000, "BRL", noon.Add(2 * time.Hour), ""},

				{"acc-currencies", 10_000, "USD", noon.Add(3 * time.Hour), ""},
				{"acc-currencies", 1, "BRL", noon.Add(4 * time.Hour), entity.RuleDailyLimit},
			},
			totals: []total{
				{"acc-currencies", "BRL", today, 25_000},
				{"acc-currencies", "USD", today, 10_000},
			},
		},
		{
			name: "each account has a day of its own",
			steps: []step{
				{"acc-full", 10_000, "BRL", noon, ""},
				{"acc-full", 10_000, "BRL", noon.Add(time.Hour), ""},
				{"acc-full", 5_000, "BRL", noon.Add(2 * time.Hour), ""},
				{"acc-full", 1, "BRL", noon.Add(3 * time.Hour), entity.RuleDailyLimit},

				{"acc-other", 10_000, "BRL", noon.Add(3 * time.Hour), ""},
			},
			totals: []total{
				{"acc-full", "BRL", today, 25_000},
				{"acc-other", "BRL", today, 10_000},
			},
		},
		{
			name: "the destination account is not the one that is checked",
			steps: []step{
				// Every transfer of these tests goes to acc-destination: it receives all that a day allows
				{"acc-sender", 10_000, "BRL", noon, ""},
				{"acc-sender", 10_000, "BRL", noon.Add(time.Hour), ""},
				{"acc-sender", 5_000, "BRL", noon.Add(2 * time.Hour), ""},

				// And is not held back by it when it sends
				{"acc-destination", 10_000, "BRL", noon.Add(3 * time.Hour), ""},
			},
			totals: []total{
				{"acc-sender", "BRL", today, 25_000},
				{"acc-destination", "BRL", today, 10_000},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env.decide(t, svc, tt.steps)
			env.sent(t, tt.totals)
		})
	}
}

func TestEvaluate_VelocityRule(t *testing.T) {
	t.Parallel()

	env := newFraudEnv(t)

	midnight := time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		name string
		// transferLimit is set by a case that needs transfers refused for their amount.
		// Without it, only the velocity rule can be broken.
		transferLimit int64
		steps         []step
	}{
		{
			name: "at most three transfers in ten minutes, and the window slides",
			steps: []step{
				{"acc-fast", 100, "BRL", noon, ""},
				{"acc-fast", 100, "BRL", noon.Add(1 * time.Minute), ""},
				{"acc-fast", 100, "BRL", noon.Add(2 * time.Minute), ""},

				{"acc-fast", 100, "BRL", noon.Add(3 * time.Minute), entity.RuleVelocity},
				{"acc-fast", 100, "BRL", noon.Add(10*time.Minute - time.Microsecond), entity.RuleVelocity},

				// Ten minutes after the first one, it has left the window. The ones that were refused never entered it
				{"acc-fast", 100, "BRL", noon.Add(10 * time.Minute), ""},

				// The window now holds the transfers of 12:01, 12:02 and 12:10
				{"acc-fast", 100, "BRL", noon.Add(10*time.Minute + 30*time.Second), entity.RuleVelocity},

				// And at 12:11 the one of 12:01 has left it
				{"acc-fast", 100, "BRL", noon.Add(11 * time.Minute), ""},
			},
		},
		{
			name: "a transfer that arrives late is counted with the ones requested after it",
			steps: []step{
				{"acc-disorder", 100, "BRL", noon.Add(1 * time.Minute), ""},
				{"acc-disorder", 100, "BRL", noon.Add(2 * time.Minute), ""},
				{"acc-disorder", 100, "BRL", noon.Add(3 * time.Minute), ""},

				// Requested before the other three, checked after them: it would be the fourth in ten minutes
				{"acc-disorder", 100, "BRL", noon, entity.RuleVelocity},

				// Requested long enough before them to share ten minutes with only one
				{"acc-disorder", 100, "BRL", noon.Add(-8 * time.Minute), ""},
			},
		},
		{
			// Six transfers, a quarter of an hour apart, checked in the same instant after an outage
			name: "transfers that waited are judged by when they were requested",
			steps: []step{
				{"acc-backlog", 100, "BRL", noon, ""},
				{"acc-backlog", 100, "BRL", noon.Add(15 * time.Minute), ""},
				{"acc-backlog", 100, "BRL", noon.Add(30 * time.Minute), ""},
				{"acc-backlog", 100, "BRL", noon.Add(45 * time.Minute), ""},
				{"acc-backlog", 100, "BRL", noon.Add(60 * time.Minute), ""},
				{"acc-backlog", 100, "BRL", noon.Add(75 * time.Minute), ""},
			},
		},
		{
			name: "transfers of every currency count",
			steps: []step{
				{"acc-currencies", 100, "BRL", noon, ""},
				{"acc-currencies", 100, "USD", noon.Add(time.Minute), ""},
				{"acc-currencies", 100, "EUR", noon.Add(2 * time.Minute), ""},

				{"acc-currencies", 100, "BRL", noon.Add(3 * time.Minute), entity.RuleVelocity},
			},
		},
		{
			name: "the window does not stop at midnight",
			steps: []step{
				{"acc-midnight", 100, "BRL", midnight.Add(-2 * time.Minute), ""},
				{"acc-midnight", 100, "BRL", midnight.Add(-1 * time.Minute), ""},
				{"acc-midnight", 100, "BRL", midnight, ""},

				{"acc-midnight", 100, "BRL", midnight.Add(time.Minute), entity.RuleVelocity},
			},
		},
		{
			name: "each account has a window of its own",
			steps: []step{
				{"acc-busy", 100, "BRL", noon, ""},
				{"acc-busy", 100, "BRL", noon.Add(1 * time.Minute), ""},
				{"acc-busy", 100, "BRL", noon.Add(2 * time.Minute), ""},

				{"acc-busy", 100, "BRL", noon.Add(3 * time.Minute), entity.RuleVelocity},
				{"acc-calm", 100, "BRL", noon.Add(3 * time.Minute), ""},
			},
		},
		{
			name:          "transfers refused for their amount do not fill the window",
			transferLimit: 10_000,
			steps: []step{
				{"acc-refused", 10_001, "BRL", noon, entity.RuleTransferLimit},
				{"acc-refused", 10_001, "BRL", noon.Add(1 * time.Minute), entity.RuleTransferLimit},
				{"acc-refused", 10_001, "BRL", noon.Add(2 * time.Minute), entity.RuleTransferLimit},
				{"acc-refused", 10_001, "BRL", noon.Add(3 * time.Minute), entity.RuleTransferLimit},
				{"acc-refused", 10_001, "BRL", noon.Add(4 * time.Minute), entity.RuleTransferLimit},

				{"acc-refused", 100, "BRL", noon.Add(5 * time.Minute), ""},
				{"acc-refused", 100, "BRL", noon.Add(6 * time.Minute), ""},
				{"acc-refused", 100, "BRL", noon.Add(7 * time.Minute), ""},

				{"acc-refused", 100, "BRL", noon.Add(8 * time.Minute), entity.RuleVelocity},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := env.velocity(t)
			if tt.transferLimit != 0 {
				svc = env.service(t, tt.transferLimit, 1_000_000_000, 3, 10*time.Minute)
			}

			env.decide(t, svc, tt.steps)
		})
	}
}

// A transfer is decided once: when it comes again, in an event the inbox has never seen, even a
// service that would now decide otherwise leaves it as it was.
func TestEvaluate_DecidedTransferKeepsItsDecision(t *testing.T) {
	t.Parallel()

	env := newFraudEnv(t)
	svc := env.amounts(t)

	tests := []struct {
		name      string
		accountID string
		amount    int64
		// laterLimit is the limit of a transfer of the service that sees the transfer again
		laterLimit int64
		wantRule   entity.Rule
		wantTotal  int64
	}{
		{
			name:       "a transfer that was already decided keeps its decision",
			accountID:  "acc-twice",
			amount:     1_500,
			laterLimit: 1_000,
			wantRule:   "",
			wantTotal:  1_500,
		},
		{
			name:       "a refused transfer is not judged again either",
			accountID:  "acc-refused-twice",
			amount:     10_001,
			laterLimit: 1_000_000,
			wantRule:   entity.RuleTransferLimit,
			wantTotal:  0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cause := requested(t, tt.accountID, tt.amount, "BRL", noon)
			require.NoError(t, env.evaluate(svc, cause))

			// The same transfer comes again, to the service that decided it and to one with another limit
			require.NoError(t, env.evaluate(svc, again(cause)))

			later := env.service(t, tt.laterLimit, 1_000_000, 3, time.Minute)
			require.NoError(t, env.evaluate(later, again(cause)))

			env.expect(t, cause, tt.wantRule)
			assert.Equal(t, tt.wantTotal, env.dailyTotal(t, tt.accountID, "BRL", noon.Truncate(24*time.Hour)), "It is counted once")
		})
	}
}

func TestEvaluate_EventsOfOtherTypesAreIgnored(t *testing.T) {
	t.Parallel()

	others := []string{
		"FraudApproved", "FraudRejected", "AccountDebited", "AccountCredited",
		"InsufficientFunds", "CreditFailed", "DebitReversed",
	}

	for _, name := range others {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			// The fixtures are all about the same transfer, so each is given a database of its own
			env := newFraudEnv(t)

			require.NoError(t, env.evaluate(env.amounts(t), fixture(t, name)))

			assert.Nil(t, env.decision(t, fixtureTransferID))
			assert.Empty(t, env.announcements(t, fixtureTransferID))
		})
	}
}

func TestEvaluate_EventThatCanNeverBeHandledIsPermanent(t *testing.T) {
	t.Parallel()

	const id = "0194f3a2-9d00-7c11-a3b4-5c6d7e8f9a0b"

	payload := func(fields string) json.RawMessage { return json.RawMessage("{" + fields + "}") }
	valid := `"transfer_id": "` + id + `", "source_account_id": "acc-invalid", "destination_account_id": "acc-002", "amount": "1500", "currency": "BRL"`

	tests := []struct {
		name    string
		change  func(envelope *events.Envelope)
		wantErr error
	}{
		{
			name:    "a version this service does not read",
			change:  func(envelope *events.Envelope) { envelope.Version = 2 },
			wantErr: service.ErrUnsupportedEventVersion,
		},
		{
			name: "a payload about another transfer",
			change: func(envelope *events.Envelope) {
				envelope.Payload = payload(`"transfer_id": "` + uuid.NewString() + `", "source_account_id": "acc-invalid", "amount": "1500", "currency": "BRL"`)
			},
			wantErr: service.ErrEventMismatch,
		},
		{
			name: "a payload about no transfer",
			change: func(envelope *events.Envelope) {
				envelope.Payload = payload(`"source_account_id": "acc-invalid", "amount": "1500", "currency": "BRL"`)
			},
			wantErr: service.ErrEventMismatch,
		},
		{
			name: "a transfer whose id is not a UUID",
			change: func(envelope *events.Envelope) {
				envelope.AggregateID = "transfer-1"
				envelope.Payload = payload(`"transfer_id": "transfer-1", "source_account_id": "acc-invalid", "amount": "1500", "currency": "BRL"`)
			},
			wantErr: entity.ErrInvalidTransfer,
		},
		{
			name: "no source account",
			change: func(envelope *events.Envelope) {
				envelope.Payload = payload(`"transfer_id": "` + id + `", "amount": "1500", "currency": "BRL"`)
			},
			wantErr: entity.ErrInvalidTransfer,
		},
		{
			name: "no amount",
			change: func(envelope *events.Envelope) {
				envelope.Payload = payload(`"transfer_id": "` + id + `", "source_account_id": "acc-invalid", "currency": "BRL"`)
			},
			wantErr: entity.ErrInvalidTransfer,
		},
		{
			name: "a negative amount",
			change: func(envelope *events.Envelope) {
				envelope.Payload = payload(`"transfer_id": "` + id + `", "source_account_id": "acc-invalid", "amount": "-1500", "currency": "BRL"`)
			},
			wantErr: entity.ErrInvalidTransfer,
		},
		{
			name: "a currency that is not a code",
			change: func(envelope *events.Envelope) {
				envelope.Payload = payload(`"transfer_id": "` + id + `", "source_account_id": "acc-invalid", "amount": "1500", "currency": "reais"`)
			},
			wantErr: entity.ErrInvalidTransfer,
		},
		{
			name: "an amount that is not a number",
			change: func(envelope *events.Envelope) {
				envelope.Payload = payload(`"transfer_id": "` + id + `", "source_account_id": "acc-invalid", "amount": "a lot", "currency": "BRL"`)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// The events are all about the same transfer and account, so each is given a database of
			// its own: what is found in it can only have been left by this one
			env := newFraudEnv(t)

			envelope := &events.Envelope{
				EventID:       uuid.NewString(),
				Type:          "TransferRequested",
				Version:       1,
				AggregateID:   id,
				CorrelationID: "req-invalid",
				SagaID:        id,
				OccurredAt:    noon,
				Payload:       payload(valid),
			}
			tt.change(envelope)

			err := env.evaluate(env.amounts(t), envelope)

			require.Error(t, err)
			assert.True(t, retry.IsPermanent(err), "Trying again cannot fix it: %v", err)

			if tt.wantErr != nil {
				assert.ErrorIs(t, err, tt.wantErr)
			}

			assert.Contains(t, err.Error(), envelope.EventID, "The error says which event it was")

			assert.Nil(t, env.decision(t, id))
			assert.Empty(t, env.announcements(t, id))
			assert.Empty(t, env.announcements(t, "transfer-1"))
			assert.Zero(t, env.dailyTotal(t, "acc-invalid", "BRL", noon.Truncate(24*time.Hour)))
		})
	}
}

func TestEvaluate_DatabaseFailureIsNotPermanent(t *testing.T) {
	t.Parallel()

	env := newFraudEnv(t)
	svc := env.amounts(t)

	cause := requested(t, "acc-outage", 1_500, "BRL", noon)
	ctx := context.Background()

	tx, err := env.pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, tx.Rollback(ctx))

	// The transaction is gone, as it would be if the connection had dropped
	err = svc.Evaluate(ctx, tx, cause)

	require.Error(t, err)
	assert.False(t, retry.IsPermanent(err), "It is worth trying again")

	// And when it is tried again, it works
	require.NoError(t, env.evaluate(svc, cause))
	env.expect(t, cause, "")
}

func TestEvaluate_DecisionTotalAndEventStayOrGoTogether(t *testing.T) {
	t.Parallel()

	env := newFraudEnv(t)
	svc := env.amounts(t)

	cause := requested(t, "acc-undone", 1_500, "BRL", noon)
	ctx := context.Background()

	tx, err := env.pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, svc.Evaluate(ctx, tx, cause))

	// The inbox could not commit: nothing of the check may remain
	require.NoError(t, tx.Rollback(ctx))

	assert.Nil(t, env.decision(t, cause.AggregateID))
	assert.Empty(t, env.announcements(t, cause.AggregateID))
	assert.Zero(t, env.dailyTotal(t, "acc-undone", "BRL", noon.Truncate(24*time.Hour)))
}

// Transfers are keyed by transfer and not by account, so the transfers of one account can be
// checked at the same time, by more than one replica. The limits must hold all the same.
func TestEvaluate_ConcurrentTransfersOfOneAccount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		accountID      string
		transfers      int
		amount         int64
		transferLimit  int64
		dailyLimit     int64
		velocityCount  int
		velocityWindow time.Duration
		wantApproved   int
		wantRejected   int
		wantAmount     int64
	}{
		{
			// R$ 100,00 a day, in transfers of R$ 10,00: ten of the thirty fit
			name:           "the daily limit is never passed",
			accountID:      "acc-rush",
			transfers:      30,
			amount:         1_000,
			transferLimit:  1_000,
			dailyLimit:     10_000,
			velocityCount:  1_000,
			velocityWindow: time.Minute,
			wantApproved:   10,
			wantRejected:   20,
			wantAmount:     10_000,
		},
		{
			// Three transfers in ten minutes: three of the twenty fit
			name:           "the velocity limit is never passed",
			accountID:      "acc-burst",
			transfers:      20,
			amount:         100,
			transferLimit:  1_000_000,
			dailyLimit:     1_000_000_000,
			velocityCount:  3,
			velocityWindow: 10 * time.Minute,
			wantApproved:   3,
			wantRejected:   17,
			wantAmount:     300,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newFraudEnv(t)
			svc := env.service(t, tt.transferLimit, tt.dailyLimit, tt.velocityCount, tt.velocityWindow)

			causes := make([]*events.Envelope, tt.transfers)
			for i := range causes {
				causes[i] = requested(t, tt.accountID, tt.amount, "BRL", noon.Add(time.Duration(i)*time.Second))
			}

			env.evaluateAll(t, svc, causes)

			approved, rejected, approvedAmount := env.outcome(t, tt.accountID)
			assert.Equal(t, tt.wantApproved, approved)
			assert.Equal(t, tt.wantRejected, rejected)
			assert.Equal(t, tt.wantAmount, approvedAmount)

			// The total of the day agrees with the decisions
			var (
				total int64
				count int
			)
			require.NoError(t, env.pool.QueryRow(context.Background(),
				"SELECT total_amount, transfer_count FROM daily_totals WHERE account_id = $1", tt.accountID).Scan(&total, &count))
			assert.Equal(t, tt.wantAmount, total)
			assert.Equal(t, tt.wantApproved, count)

			// And every transfer got its answer
			for _, cause := range causes {
				require.Len(t, env.announcements(t, cause.AggregateID), 1)
			}
		})
	}
}

func TestEvaluate_SameTransferDeliveredToTwoReplicasAtOnceIsDecidedOnce(t *testing.T) {
	t.Parallel()

	env := newFraudEnv(t)
	svc := env.amounts(t)
	cause := requested(t, "acc-replicas", 1_500, "BRL", noon)

	causes := make([]*events.Envelope, 8)
	for i := range causes {
		causes[i] = again(cause)
	}

	env.evaluateAll(t, svc, causes)

	approved, rejected, approvedAmount := env.outcome(t, "acc-replicas")
	assert.Equal(t, 1, approved)
	assert.Zero(t, rejected)
	assert.EqualValues(t, 1_500, approvedAmount)
	assert.Len(t, env.announcements(t, cause.AggregateID), 1)
	assert.EqualValues(t, 1_500, env.dailyTotal(t, "acc-replicas", "BRL", noon.Truncate(24*time.Hour)))
}
