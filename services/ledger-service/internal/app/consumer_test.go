package app_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/app"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/service"
	"github.com/guttosm/x-wallet/services/ledger-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The transfer the fixtures of the saga are about, and the events that move it.
const (
	fixtureTransferID  = "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17"
	fixtureRequestedID = "0194f3a2-7c1e-7d4b-9a57-3f2b8c6d1e90"
	fixtureApprovedID  = "0194f3a2-7c3a-7a10-9c4e-1b2d3f4a5b01"
	transferTopic      = "wallet.transfer.events"
	fraudTopic         = "wallet.fraud.events"
	ledgerTopic        = "wallet.ledger.events"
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

type sagaEnv struct {
	pool    *pgxpool.Pool
	repo    *postgres.LedgerRepository
	service service.LedgerService
	policy  retry.Policy
}

// newSagaEnv starts one database for a test and wires the repository and the ledger service as the app does.
func newSagaEnv(t *testing.T) *sagaEnv {
	t.Helper()

	repo := postgres.NewLedgerRepository()

	return &sagaEnv{
		pool:    testutil.NewMigratedPostgresPool(t, migrations.FS),
		repo:    repo,
		service: service.NewLedgerService(repo),
		policy:  retry.Policy{MaxAttempts: 4, InitialBackoff: time.Millisecond, MaxBackoff: 5 * time.Millisecond, Multiplier: 2},
	}
}

// handlers builds the two consumers of the service: the one recording transfers and the one
// carrying out the steps.
func (e *sagaEnv) handlers(t *testing.T, dlq *deadLetters) (recordTransfers, applySteps messaging.Handler) {
	t.Helper()

	recordTransfers, err := app.NewTransferHandler(e.pool, e.service, dlq, e.policy)
	require.NoError(t, err)

	applySteps, err = app.NewSagaHandler(e.pool, e.service, dlq, e.policy)
	require.NoError(t, err)

	return recordTransfers, applySteps
}

// inTx runs fn in a transaction and commits it.
func (e *sagaEnv) inTx(t *testing.T, fn func(ctx context.Context, tx pgx.Tx)) {
	t.Helper()

	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	fn(ctx, tx)

	require.NoError(t, tx.Commit(ctx))
}

// seed opens an account and, when amount is not zero, deposits into it from a cash account.
func (e *sagaEnv) seed(t *testing.T, id string, status entity.AccountStatus, amount int64) {
	t.Helper()

	account, err := entity.NewAccount(id, entity.AccountCustomer, "BRL", noon)
	require.NoError(t, err)
	account.Status = status

	cash, err := entity.NewAccount("cash:BRL", entity.AccountSystem, "BRL", noon)
	require.NoError(t, err)

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		_, err = e.repo.EnsureAccount(ctx, tx, account)
		require.NoError(t, err)
		_, err = e.repo.EnsureAccount(ctx, tx, cash)
		require.NoError(t, err)

		if amount == 0 {
			return
		}

		entry, err := entity.NewJournalEntry("", "", "a deposit for the test", []entity.Posting{
			entity.DebitOf(cash.ID, "BRL", amount),
			entity.CreditOf(id, "BRL", amount),
		}, noon)
		require.NoError(t, err)

		require.NoError(t, e.repo.SaveEntry(ctx, tx, entry))
	})
}

func (e *sagaEnv) balance(t *testing.T, accountID string) int64 {
	t.Helper()

	var balance int64

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		var err error
		balance, err = e.repo.Balance(ctx, tx, accountID)
		require.NoError(t, err)
	})

	return balance
}

// entryCount counts the journal entries of a saga, whatever their step.
func (e *sagaEnv) entryCount(t *testing.T, sagaID string) int {
	t.Helper()

	var n int
	require.NoError(t, e.pool.QueryRow(context.Background(),
		"SELECT count(*) FROM journal_entries WHERE saga_id = $1", sagaID).Scan(&n))

	return n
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

// published returns the newest event of a type waiting in the outbox about a transfer, as the
// message the relay would publish to wallet.ledger.events.
func (e *sagaEnv) published(t *testing.T, transferID, eventType string) messaging.Message {
	t.Helper()

	var payload []byte
	require.NoError(t, e.pool.QueryRow(context.Background(), `
		SELECT payload FROM outbox
		WHERE aggregate_id = $1 AND event_type = $2
		ORDER BY created_at DESC, id DESC LIMIT 1`, transferID, eventType).Scan(&payload))

	return messaging.Message{Topic: ledgerTopic, Key: transferID, Value: payload}
}

// processed reports whether the inbox of a consumer remembers an event.
func (e *sagaEnv) processed(t *testing.T, consumer, eventID string) bool {
	t.Helper()

	var n int
	require.NoError(t, e.pool.QueryRow(context.Background(),
		"SELECT count(*) FROM processed_messages WHERE consumer = $1 AND event_id = $2", consumer, eventID).Scan(&n))

	return n == 1
}

// noon is the moment the accounts of these tests are opened.
var noon = time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

// requested is a TransferRequested event as it comes off the topic. It returns the ids of the
// transfer and of the event along with the message.
func requested(source, amount string) (transferID, eventID string, message messaging.Message) {
	transferID, eventID = uuid.NewString(), uuid.NewString()

	document := []byte(`{
		"event_id": "` + eventID + `", "type": "TransferRequested", "version": 1,
		"aggregate_id": "` + transferID + `", "correlation_id": "req-1", "saga_id": "` + transferID + `",
		"occurred_at": "2026-12-04T12:00:00Z",
		"payload": {
			"transfer_id": "` + transferID + `", "source_account_id": "` + source + `",
			"destination_account_id": "acc-002", "amount": "` + amount + `", "currency": "BRL"
		}
	}`)

	return transferID, eventID, messaging.Message{Topic: transferTopic, Key: transferID, Value: document}
}

// approved is a FraudApproved event for a transfer, as it comes off the topic.
func approved(transferID string) (eventID string, message messaging.Message) {
	eventID = uuid.NewString()

	document := []byte(`{
		"event_id": "` + eventID + `", "type": "FraudApproved", "version": 1,
		"aggregate_id": "` + transferID + `", "correlation_id": "req-1", "saga_id": "` + transferID + `",
		"occurred_at": "2026-12-04T12:00:01Z",
		"payload": {"transfer_id": "` + transferID + `"}
	}`)

	return eventID, messaging.Message{Topic: fraudTopic, Key: transferID, Value: document}
}

func TestConsumedTopics(t *testing.T) {
	t.Parallel()

	assert.Equal(t, []string{"wallet.transfer.events"}, app.TransferTopics(),
		"The transfers to move come from the transfer-service")
	assert.Equal(t, []string{"wallet.fraud.events", "wallet.ledger.events"}, app.SagaTopics(),
		"The steps are asked for by the fraud-service and by this service itself")
}

func TestConsumerNames(t *testing.T) {
	t.Parallel()

	// Each is a consumer group and a name in the inbox: changing one makes the service read its topics from the start
	assert.Equal(t, "ledger-service.transfer-events", service.TransferConsumerName)
	assert.Equal(t, "ledger-service.saga-events", service.SagaConsumerName)
}

// The whole saga walked through the two handlers with the fixtures, each event delivered three
// times: at-least-once delivery must leave one entry per step and one event per answer.
func TestHandlers_HappyPathHandledOnce(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)
	dlq := &deadLetters{}
	recordTransfers, applySteps := env.handlers(t, dlq)

	env.seed(t, "acc-001", entity.AccountActive, 10_000)
	env.seed(t, "acc-002", entity.AccountActive, 0)

	ctx := context.Background()

	requestedDelivery := messaging.Message{Topic: transferTopic, Key: fixtureTransferID, Value: contracttest.Fixture(t, "TransferRequested", 1)}
	approvedDelivery := messaging.Message{Topic: fraudTopic, Key: fixtureTransferID, Value: contracttest.Fixture(t, "FraudApproved", 1)}

	for range 3 {
		require.NoError(t, recordTransfers(ctx, requestedDelivery))
	}

	for range 3 {
		require.NoError(t, applySteps(ctx, approvedDelivery))
	}

	assert.Equal(t, 1, env.entryCount(t, fixtureTransferID), "One debit entry")
	assert.Equal(t, []string{"AccountDebited"}, env.announced(t, fixtureTransferID), "Announced once")
	assert.True(t, env.processed(t, service.TransferConsumerName, fixtureRequestedID))
	assert.True(t, env.processed(t, service.SagaConsumerName, fixtureApprovedID))

	// The relay would now publish AccountDebited, and this same consumer reads it back
	debitedDelivery := env.published(t, fixtureTransferID, "AccountDebited")

	for range 3 {
		require.NoError(t, applySteps(ctx, debitedDelivery))
	}

	assert.Equal(t, 2, env.entryCount(t, fixtureTransferID), "The debit and one credit")
	assert.Equal(t, []string{"AccountDebited", "AccountCredited"}, env.announced(t, fixtureTransferID))

	assert.EqualValues(t, 8500, env.balance(t, "acc-001"))
	assert.EqualValues(t, 1500, env.balance(t, "acc-002"))
	assert.EqualValues(t, 0, env.balance(t, "transit:BRL"), "The transit account is zero at rest")

	assert.Empty(t, dlq.sent())
}

// A FraudApproved can be fetched before the TransferRequested of its transfer was handled: the
// topics are independent. The attempts run out, the event is set aside, and a later delivery,
// after the transfer consumer caught up, carries the debit out.
func TestSagaHandler_FraudApprovedBeforeTheTransferIsDeadLetteredAndReplayable(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)
	dlq := &deadLetters{}
	recordTransfers, applySteps := env.handlers(t, dlq)

	env.seed(t, "acc-eager", entity.AccountActive, 1500)
	transferID, _, requestedDelivery := requested("acc-eager", "1500")
	approvedID, approvedDelivery := approved(transferID)

	ctx := context.Background()

	require.NoError(t, applySteps(ctx, approvedDelivery), "The message is set aside, not left blocking the partition")

	sent := dlq.sent()
	require.Len(t, sent, 1)
	assert.Equal(t, fraudTopic+".dlq", sent[0].Topic)
	assert.Equal(t, messaging.DeadLetterReasonRetriesExhausted, sent[0].Headers[messaging.HeaderDeadLetterReason])
	assert.Equal(t, "4", sent[0].Headers[messaging.HeaderDeadLetterAttempts], "Waiting for the transfer is worth retrying")
	assert.Contains(t, sent[0].Headers[messaging.HeaderDeadLetterError], "not known to the ledger yet")
	assert.False(t, env.processed(t, service.SagaConsumerName, approvedID), "Nothing was recorded, so it can be replayed")
	assert.Empty(t, env.announced(t, transferID))

	// The transfer consumer catches up, and the same message is delivered again
	require.NoError(t, recordTransfers(ctx, requestedDelivery))
	require.NoError(t, applySteps(ctx, approvedDelivery))

	assert.Equal(t, []string{"AccountDebited"}, env.announced(t, transferID))
	assert.True(t, env.processed(t, service.SagaConsumerName, approvedID))
}

func TestHandlers_EventsThatCanNeverBeHandledAreDeadLettered(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)

	// A transfer that is recorded but never debited, for the CreditFailed contradiction
	pendingID, pendingEventID, pendingDelivery := requested("acc-pending", "1500")

	{
		dlq := &deadLetters{}
		recordTransfers, _ := env.handlers(t, dlq)
		require.NoError(t, recordTransfers(context.Background(), pendingDelivery))
		require.Empty(t, dlq.sent())
		require.True(t, env.processed(t, service.TransferConsumerName, pendingEventID))
	}

	invalidID, invalidEventID, invalidDelivery := requested("acc-invalid", "0")

	unknownID := uuid.NewString()
	contradictionID := uuid.NewString()

	contradiction := messaging.Message{Topic: ledgerTopic, Key: unknownID, Value: []byte(`{
		"event_id": "` + contradictionID + `", "type": "AccountDebited", "version": 1,
		"aggregate_id": "` + unknownID + `", "correlation_id": "req-1", "saga_id": "` + unknownID + `",
		"occurred_at": "2026-12-04T12:00:02Z",
		"payload": {"transfer_id": "` + unknownID + `", "account_id": "acc-001", "amount": "1500", "currency": "BRL"}
	}`)}

	noDebitID := uuid.NewString()
	noDebit := messaging.Message{Topic: ledgerTopic, Key: pendingID, Value: []byte(`{
		"event_id": "` + noDebitID + `", "type": "CreditFailed", "version": 1,
		"aggregate_id": "` + pendingID + `", "correlation_id": "req-1", "saga_id": "` + pendingID + `",
		"occurred_at": "2026-12-04T12:00:02Z",
		"payload": {"transfer_id": "` + pendingID + `", "account_id": "acc-002", "reason": "destination account is blocked"}
	}`)}

	unreadID := uuid.NewString()
	unreadTransferID := uuid.NewString()
	unread := messaging.Message{Topic: fraudTopic, Key: unreadTransferID, Value: []byte(`{
		"event_id": "` + unreadID + `", "type": "FraudApproved", "version": 2,
		"aggregate_id": "` + unreadTransferID + `", "correlation_id": "req-1", "saga_id": "` + unreadTransferID + `",
		"occurred_at": "2026-12-04T12:00:02Z",
		"payload": {"transfer": {"id": "` + unreadTransferID + `"}}
	}`)}

	tests := []struct {
		name       string
		handler    string // "transfer" or "saga"
		delivery   messaging.Message
		eventID    string
		transferID string // empty when the message is about no transfer
		wantTopic  string
		wantError  string
	}{
		{
			name:      "a message that is not an event",
			handler:   "saga",
			delivery:  messaging.Message{Topic: fraudTopic, Key: "k", Value: []byte("not json")},
			wantTopic: fraudTopic + ".dlq",
		},
		{
			name:       "a transfer whose data is not valid",
			handler:    "transfer",
			delivery:   invalidDelivery,
			eventID:    invalidEventID,
			transferID: invalidID,
			wantTopic:  transferTopic + ".dlq",
			wantError:  "amount must be greater than zero",
		},
		{
			name:       "a version of the event this service does not read",
			handler:    "saga",
			delivery:   unread,
			eventID:    unreadID,
			transferID: unreadTransferID,
			wantTopic:  fraudTopic + ".dlq",
			wantError:  "unsupported event version",
		},
		{
			name:       "an AccountDebited for a transfer this ledger never recorded",
			handler:    "saga",
			delivery:   contradiction,
			eventID:    contradictionID,
			transferID: unknownID,
			wantTopic:  ledgerTopic + ".dlq",
			wantError:  "contradicts the books",
		},
		{
			name:       "a CreditFailed for a saga that has no debit entry",
			handler:    "saga",
			delivery:   noDebit,
			eventID:    noDebitID,
			transferID: pendingID,
			wantTopic:  ledgerTopic + ".dlq",
			wantError:  "has no debit to reverse",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dlq := &deadLetters{}
			recordTransfers, applySteps := env.handlers(t, dlq)

			handle := applySteps
			consumer := service.SagaConsumerName

			if tt.handler == "transfer" {
				handle = recordTransfers
				consumer = service.TransferConsumerName
			}

			require.NoError(t, handle(context.Background(), tt.delivery),
				"The handler succeeds: the message is set aside, not left blocking the partition")

			sent := dlq.sent()
			require.Len(t, sent, 1)
			assert.Equal(t, tt.wantTopic, sent[0].Topic)
			assert.Equal(t, tt.delivery.Key, sent[0].Key)
			assert.Equal(t, tt.delivery.Value, sent[0].Value)
			assert.Equal(t, tt.delivery.Topic, sent[0].Headers[messaging.HeaderDeadLetterTopic])
			assert.Equal(t, messaging.DeadLetterReasonPermanent, sent[0].Headers[messaging.HeaderDeadLetterReason])
			assert.Equal(t, "1", sent[0].Headers[messaging.HeaderDeadLetterAttempts], "It is not retried")

			if tt.wantError != "" {
				assert.Contains(t, sent[0].Headers[messaging.HeaderDeadLetterError], tt.wantError)
			}

			if tt.transferID == "" {
				return
			}

			assert.Zero(t, env.entryCount(t, tt.transferID), "The books did not move")
			assert.Empty(t, env.announced(t, tt.transferID))

			if tt.eventID != "" {
				assert.False(t, env.processed(t, consumer, tt.eventID), "A dead-lettered event is not recorded, so it can be replayed")
			}
		})
	}
}

// Events of types a consumer does not react to are recorded as handled and change nothing: a
// topic carries more than the events of one consumer.
func TestSagaHandler_EventOfAnotherTypeIsHandledAndMovesNothing(t *testing.T) {
	t.Parallel()

	env := newSagaEnv(t)
	dlq := &deadLetters{}
	_, applySteps := env.handlers(t, dlq)

	delivery := messaging.Message{Topic: fraudTopic, Key: fixtureTransferID, Value: contracttest.Fixture(t, "FraudRejected", 1)}

	require.NoError(t, applySteps(context.Background(), delivery))

	assert.Empty(t, dlq.sent())
	assert.Zero(t, env.entryCount(t, fixtureTransferID))
	assert.Empty(t, env.announced(t, fixtureTransferID))
	assert.True(t, env.processed(t, service.SagaConsumerName, "0194f3a2-7c3b-7b21-8d5f-2c3e4a5b6c02"))
}
