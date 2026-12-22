package app_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/app"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/config"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/entity"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/service"
	"github.com/guttosm/x-wallet/services/fraud-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	fixtureTransferID = "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17"
	transferTopic     = "wallet.transfer.events"
)

// deadLetters stands in for Kafka, to see what is sent to the dead-letter topics.
type deadLetters struct {
	mu       sync.Mutex
	messages []messaging.Message
}

func (d *deadLetters) Publish(_ context.Context, messages ...messaging.Message) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.messages = append(d.messages, messages...)

	return nil
}

func (d *deadLetters) sent() []messaging.Message {
	d.mu.Lock()
	defer d.mu.Unlock()

	return append([]messaging.Message(nil), d.messages...)
}

// flakyService fails Evaluate a number of times, like a database that is briefly unavailable.
// With afterDeciding it lets Evaluate do its work and then fails, like a commit that does not go through.
type flakyService struct {
	service.FraudService

	failures      int
	afterDeciding bool
	calls         int
}

func (f *flakyService) Evaluate(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	f.calls++
	fails := f.calls <= f.failures

	if fails && !f.afterDeciding {
		return errors.New("connection reset by peer")
	}

	if err := f.FraudService.Evaluate(ctx, tx, envelope); err != nil {
		return err
	}

	if fails {
		return errors.New("connection reset by peer")
	}

	return nil
}

type sagaEnv struct {
	pool    *pgxpool.Pool
	repo    *postgres.DecisionRepository
	service service.FraudService
	policy  retry.Policy
}

// newSagaEnv starts one database for a test, and wires the fraud check as the service does:
// R$ 100,00 a transfer, R$ 250,00 a day, 3 transfers in 10 minutes.
func newSagaEnv(t *testing.T) *sagaEnv {
	t.Helper()

	limits, err := entity.NewLimits(10_000, 25_000, 3, 10*time.Minute)
	require.NoError(t, err)

	repo := postgres.NewDecisionRepository()

	return &sagaEnv{
		pool:    testutil.NewMigratedPostgresPool(t, migrations.FS),
		repo:    repo,
		service: service.NewFraudService(repo, limits),
		policy:  retry.Policy{MaxAttempts: 4, InitialBackoff: time.Millisecond, MaxBackoff: 5 * time.Millisecond, Multiplier: 2},
	}
}

func (e *sagaEnv) handler(t *testing.T, fraud service.FraudService, dlq *deadLetters) messaging.Handler {
	t.Helper()

	handler, err := app.NewSagaHandler(e.pool, fraud, dlq, e.policy)
	require.NoError(t, err)

	return handler
}

func (e *sagaEnv) decision(t *testing.T, transferID string) *entity.Decision {
	t.Helper()

	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	decision, err := e.repo.FindByTransferID(ctx, tx, transferID)
	require.NoError(t, err)

	return decision
}

// announced returns the types of the events stored about a transfer.
func (e *sagaEnv) announced(t *testing.T, transferID string) []string {
	t.Helper()

	rows, err := e.pool.Query(context.Background(),
		"SELECT event_type FROM outbox WHERE aggregate_id = $1 ORDER BY created_at, id", transferID)
	require.NoError(t, err)

	types, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)

	return types
}

// processed reports whether the inbox remembers an event.
func (e *sagaEnv) processed(t *testing.T, eventID string) bool {
	t.Helper()

	var n int
	require.NoError(t, e.pool.QueryRow(context.Background(),
		"SELECT count(*) FROM processed_messages WHERE consumer = $1 AND event_id = $2", service.ConsumerName, eventID).Scan(&n))

	return n == 1
}

// counted returns what an account was allowed to send, and in how many transfers.
func (e *sagaEnv) counted(t *testing.T, accountID string) (total int64, count int) {
	t.Helper()

	require.NoError(t, e.pool.QueryRow(context.Background(),
		"SELECT total_amount, transfer_count FROM daily_totals WHERE account_id = $1", accountID).Scan(&total, &count))

	return total, count
}

// requested is a TransferRequested event as it comes off the topic. It returns the ids of the
// transfer and of the event along with the message.
func requested(accountID, amount string) (transferID, eventID string, message messaging.Message) {
	transferID, eventID = uuid.NewString(), uuid.NewString()

	document := []byte(`{
		"event_id": "` + eventID + `", "type": "TransferRequested", "version": 1,
		"aggregate_id": "` + transferID + `", "correlation_id": "req-1", "saga_id": "` + transferID + `",
		"occurred_at": "2026-12-03T14:07:31Z",
		"payload": {
			"transfer_id": "` + transferID + `", "source_account_id": "` + accountID + `",
			"destination_account_id": "acc-002", "amount": "` + amount + `", "currency": "BRL"
		}
	}`)

	return transferID, eventID, messaging.Message{Topic: transferTopic, Key: transferID, Value: document}
}

func TestConsumedTopics(t *testing.T) {
	t.Parallel()

	assert.Equal(t, []string{"wallet.transfer.events"}, app.ConsumedTopics())
}

func TestConsumerName(t *testing.T) {
	t.Parallel()

	// It is the consumer group and the name in the inbox: changing it makes the service read the topic from the start
	assert.Equal(t, "fraud-service.transfer-events", service.ConsumerName)
}

func TestLimitsFromConfig(t *testing.T) {
	t.Parallel()

	limits, err := app.LimitsFromConfig(&config.Config{
		MaxTransferAmount:    1_000_000,
		DailyLimit:           3_000_000,
		VelocityMaxTransfers: 5,
		VelocityWindow:       10 * time.Minute,
	})

	require.NoError(t, err)
	assert.Equal(t, entity.Limits{
		TransferAmount: 1_000_000,
		DailyAmount:    3_000_000,
		VelocityCount:  5,
		VelocityWindow: 10 * time.Minute,
	}, limits)
}

// The service does not start with a limit it cannot use, and the error says where to look.
func TestLimitsFromConfig_InvalidLimit(t *testing.T) {
	t.Parallel()

	valid := config.Config{MaxTransferAmount: 1_000_000, DailyLimit: 3_000_000, VelocityMaxTransfers: 5, VelocityWindow: 10 * time.Minute}

	tests := []struct {
		name   string
		change func(cfg *config.Config)
	}{
		{"no limit of a transfer", func(cfg *config.Config) { cfg.MaxTransferAmount = 0 }},
		{"negative daily limit", func(cfg *config.Config) { cfg.DailyLimit = -1 }},
		{"no velocity count", func(cfg *config.Config) { cfg.VelocityMaxTransfers = 0 }},
		{"no velocity window", func(cfg *config.Config) { cfg.VelocityWindow = 0 }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := valid
			tt.change(&cfg)

			_, err := app.LimitsFromConfig(&cfg)

			require.ErrorIs(t, err, entity.ErrInvalidLimits)

			for _, name := range []string{"FRAUD_MAX_TRANSFER_AMOUNT", "FRAUD_DAILY_LIMIT", "FRAUD_VELOCITY_MAX_TRANSFERS", "FRAUD_VELOCITY_WINDOW"} {
				assert.Contains(t, err.Error(), name)
			}
		})
	}
}

// The handler is given the fixture of TransferRequested as it comes off the topic.
func TestSagaHandler_DecidesTheTransferOnce(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)
	dlq := &deadLetters{}
	handle := env.handler(t, env.service, dlq)

	delivery := messaging.Message{Topic: transferTopic, Key: fixtureTransferID, Value: contracttest.Fixture(t, "TransferRequested", 1)}

	// At-least-once delivery: the same event arrives three times
	for range 3 {
		require.NoError(t, handle(context.Background(), delivery))
	}

	decision := env.decision(t, fixtureTransferID)
	require.NotNil(t, decision)
	assert.Equal(t, entity.DecisionApproved, decision.Status)
	assert.Equal(t, "acc-001", decision.AccountID)

	assert.Equal(t, []string{"FraudApproved"}, env.announced(t, fixtureTransferID), "It is announced once")
	assert.True(t, env.processed(t, "0194f3a2-7c1e-7d4b-9a57-3f2b8c6d1e90"))

	total, count := env.counted(t, "acc-001")
	assert.EqualValues(t, 1500, total, "And counted once")
	assert.Equal(t, 1, count)

	assert.Empty(t, dlq.sent())
}

func TestSagaHandler_RejectsATransferThatBreaksARule(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)
	dlq := &deadLetters{}
	handle := env.handler(t, env.service, dlq)

	transferID, eventID, delivery := requested("acc-greedy", "10001")

	require.NoError(t, handle(context.Background(), delivery))

	decision := env.decision(t, transferID)
	require.NotNil(t, decision)
	assert.Equal(t, entity.DecisionRejected, decision.Status)
	assert.Equal(t, entity.RuleTransferLimit, decision.Rule)

	assert.Equal(t, []string{"FraudRejected"}, env.announced(t, transferID))
	assert.True(t, env.processed(t, eventID))
	assert.Empty(t, dlq.sent(), "A rejection is an answer, not a failure")
}

func TestSagaHandler_EventsThatCannotBeHandledAreDeadLettered(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)

	invalidTransfer, invalidEvent, invalid := requested("acc-invalid", "0")

	unreadTransfer, unreadEvent := uuid.NewString(), uuid.NewString()
	unread := messaging.Message{Topic: transferTopic, Key: unreadTransfer, Value: []byte(`{
		"event_id": "` + unreadEvent + `", "type": "TransferRequested", "version": 2,
		"aggregate_id": "` + unreadTransfer + `", "correlation_id": "req-1", "saga_id": "` + unreadTransfer + `",
		"occurred_at": "2026-12-03T14:07:31Z", "payload": {"transfer": {"id": "` + unreadTransfer + `"}}
	}`)}

	tests := []struct {
		name       string
		delivery   messaging.Message
		transferID string // empty when the message is about no transfer
		eventID    string
		wantError  string
	}{
		{
			name:     "a message that is not an event",
			delivery: messaging.Message{Topic: transferTopic, Key: "k", Value: []byte("not json")},
		},
		{
			name:       "a transfer whose data is not valid",
			delivery:   invalid,
			transferID: invalidTransfer,
			eventID:    invalidEvent,
			wantError:  "amount must be greater than zero",
		},
		{
			name:       "a version of the event this service does not read",
			delivery:   unread,
			transferID: unreadTransfer,
			eventID:    unreadEvent,
			wantError:  "unsupported event version",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dlq := &deadLetters{}
			handle := env.handler(t, env.service, dlq)

			require.NoError(t, handle(context.Background(), tt.delivery),
				"The handler succeeds: the message is set aside, not left blocking the partition")

			sent := dlq.sent()
			require.Len(t, sent, 1)
			assert.Equal(t, "wallet.transfer.events.dlq", sent[0].Topic)
			assert.Equal(t, tt.delivery.Key, sent[0].Key)
			assert.Equal(t, tt.delivery.Value, sent[0].Value)
			assert.Equal(t, transferTopic, sent[0].Headers[messaging.HeaderDeadLetterTopic])
			assert.Equal(t, messaging.DeadLetterReasonPermanent, sent[0].Headers[messaging.HeaderDeadLetterReason])
			assert.Equal(t, "1", sent[0].Headers[messaging.HeaderDeadLetterAttempts], "It is not retried")
			assert.Contains(t, sent[0].Headers[messaging.HeaderDeadLetterError], tt.wantError)

			if tt.transferID == "" {
				return
			}

			assert.Nil(t, env.decision(t, tt.transferID))
			assert.Empty(t, env.announced(t, tt.transferID))
			assert.False(t, env.processed(t, tt.eventID), "A dead-lettered event is not recorded, so it can be replayed")
		})
	}
}

func TestSagaHandler_EventOfAnotherTypeIsHandledAndDecidesNothing(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)
	dlq := &deadLetters{}
	handle := env.handler(t, env.service, dlq)

	transferID, eventID := uuid.NewString(), uuid.NewString()
	document := []byte(`{
		"event_id": "` + eventID + `", "type": "TransferCompleted", "version": 1,
		"aggregate_id": "` + transferID + `", "correlation_id": "req-1", "saga_id": "` + transferID + `",
		"occurred_at": "2026-12-03T14:07:31Z", "payload": {"transfer_id": "` + transferID + `"}
	}`)

	require.NoError(t, handle(context.Background(), messaging.Message{Topic: transferTopic, Key: transferID, Value: document}))

	assert.Empty(t, dlq.sent())
	assert.Nil(t, env.decision(t, transferID))
	assert.Empty(t, env.announced(t, transferID))
	assert.True(t, env.processed(t, eventID))
}

// A failure that passes is tried again, and what the failed attempts did is rolled back.
func TestSagaHandler_FailureThatPassesIsRetried(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)

	tests := []struct {
		name          string
		accountID     string
		failures      int
		afterDeciding bool
		wantCalls     int
	}{
		{
			// Two failures, then it worked
			name:      "a brief failure is retried",
			accountID: "acc-brief",
			failures:  2,
			wantCalls: 3,
		},
		{
			// The first attempt decided and then failed: it was rolled back, and the second one decided again
			name:          "a failure after the decision was written leaves nothing behind",
			accountID:     "acc-half",
			failures:      1,
			afterDeciding: true,
			wantCalls:     2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dlq := &deadLetters{}
			flaky := &flakyService{FraudService: env.service, failures: tt.failures, afterDeciding: tt.afterDeciding}
			handle := env.handler(t, flaky, dlq)

			transferID, eventID, delivery := requested(tt.accountID, "1500")

			require.NoError(t, handle(context.Background(), delivery))

			assert.Equal(t, tt.wantCalls, flaky.calls)
			require.NotNil(t, env.decision(t, transferID))
			assert.Equal(t, []string{"FraudApproved"}, env.announced(t, transferID), "One event, not two")
			assert.True(t, env.processed(t, eventID))

			total, count := env.counted(t, tt.accountID)
			assert.EqualValues(t, 1500, total, "Counted once")
			assert.Equal(t, 1, count)

			assert.Empty(t, dlq.sent())
		})
	}
}

func TestSagaHandler_FailureThatLastsIsDeadLettered(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)
	dlq := &deadLetters{}
	flaky := &flakyService{FraudService: env.service, failures: 1000}
	handle := env.handler(t, flaky, dlq)

	transferID, eventID, delivery := requested("acc-lasting", "1500")

	require.NoError(t, handle(context.Background(), delivery))

	assert.Equal(t, 4, flaky.calls, "The policy allows four attempts")
	assert.Nil(t, env.decision(t, transferID), "Each failed attempt was rolled back")
	assert.Empty(t, env.announced(t, transferID))
	assert.False(t, env.processed(t, eventID))

	sent := dlq.sent()
	require.Len(t, sent, 1)
	assert.Equal(t, "wallet.transfer.events.dlq", sent[0].Topic)
	assert.Equal(t, messaging.DeadLetterReasonRetriesExhausted, sent[0].Headers[messaging.HeaderDeadLetterReason])
	assert.Equal(t, "4", sent[0].Headers[messaging.HeaderDeadLetterAttempts])
}
