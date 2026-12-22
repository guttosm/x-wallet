package service_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	fraudv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/fraud/v1"
	ledgerv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/ledger/v1"
	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/service"
	"github.com/guttosm/x-wallet/services/ledger-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The transfer the fixtures of the saga are about: 1500 BRL from acc-001 to acc-002.
const fixtureTransferID = "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17"

// noon is the moment the transfers of these tests are requested around.
var noon = time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

type ledgerEnv struct {
	pool *pgxpool.Pool
	repo *postgres.LedgerRepository
	svc  service.LedgerService

	// ended counts the transactions the jobs of a stampede ended (see within)
	ended atomic.Int64
}

// newLedgerEnv starts one database for a test and wires the service as the application does.
func newLedgerEnv(t *testing.T) *ledgerEnv {
	t.Helper()

	repo := postgres.NewLedgerRepository()

	return &ledgerEnv{
		pool: testutil.NewMigratedPostgresPool(t, migrations.FS),
		repo: repo,
		svc:  service.NewLedgerService(repo),
	}
}

// inTx runs fn in a transaction and commits it.
func (e *ledgerEnv) inTx(t *testing.T, fn func(ctx context.Context, tx pgx.Tx)) {
	t.Helper()

	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	fn(ctx, tx)

	require.NoError(t, tx.Commit(ctx))
}

// apply handles an event of the saga in a transaction of its own, as the inbox does, and
// commits it unless it fails.
func (e *ledgerEnv) apply(envelope *events.Envelope) error {
	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := e.svc.ApplyEvent(ctx, tx, envelope); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

// record handles a TransferRequested event in a transaction of its own.
func (e *ledgerEnv) record(envelope *events.Envelope) error {
	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := e.svc.RecordTransfer(ctx, tx, envelope); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

// createAccount opens an account, in the given status.
func (e *ledgerEnv) createAccount(t *testing.T, id string, accountType entity.AccountType, currency string, status entity.AccountStatus) {
	t.Helper()

	account, err := entity.NewAccount(id, accountType, currency, noon)
	require.NoError(t, err)
	account.Status = status

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		require.NoError(t, e.repo.CreateAccount(ctx, tx, account))
	})
}

// deposit puts money into an account with an entry outside the saga, from a cash account.
// An account that does not exist yet is opened as a customer account of the currency.
func (e *ledgerEnv) deposit(t *testing.T, accountID string, amount int64, currency string) {
	t.Helper()

	cash, err := entity.NewAccount("cash:"+currency, entity.AccountSystem, currency, noon)
	require.NoError(t, err)

	paid, err := entity.NewAccount(accountID, entity.AccountCustomer, currency, noon)
	require.NoError(t, err)

	entry, err := entity.NewJournalEntry("", "", "a deposit for the test", []entity.Posting{
		entity.DebitOf(cash.ID, currency, amount),
		entity.CreditOf(accountID, currency, amount),
	}, noon)
	require.NoError(t, err)

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		_, err = e.repo.EnsureAccount(ctx, tx, cash)
		require.NoError(t, err)
		_, err = e.repo.EnsureAccount(ctx, tx, paid)
		require.NoError(t, err)
		require.NoError(t, e.repo.SaveEntry(ctx, tx, entry))
	})
}

func (e *ledgerEnv) balance(t *testing.T, accountID string) int64 {
	t.Helper()

	var balance int64

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		var err error
		balance, err = e.repo.Balance(ctx, tx, accountID)
		require.NoError(t, err)
	})

	return balance
}

// entryOf reads the entry a saga step wrote, or nil.
func (e *ledgerEnv) entryOf(t *testing.T, sagaID, step string) *entity.JournalEntry {
	t.Helper()

	var entry *entity.JournalEntry

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		var err error
		entry, err = e.repo.FindEntryBySagaStep(ctx, tx, sagaID, step)
		require.NoError(t, err)
	})

	return entry
}

// entryCount counts the journal entries of a saga, whatever their step.
func (e *ledgerEnv) entryCount(t *testing.T, sagaID string) int {
	t.Helper()

	var n int
	require.NoError(t, e.pool.QueryRow(context.Background(),
		"SELECT count(*) FROM journal_entries WHERE saga_id = $1", sagaID).Scan(&n))

	return n
}

// announcement is an event waiting in the outbox.
type announcement struct {
	aggregateType string
	eventType     string
	payload       []byte
	publishedAt   *time.Time
}

// announcements returns the events the service stored about a transfer, oldest first.
func (e *ledgerEnv) announcements(t *testing.T, transferID string) []announcement {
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

// announcedTypes returns the types of the events stored about a transfer, oldest first.
func (e *ledgerEnv) announcedTypes(t *testing.T, transferID string) []string {
	t.Helper()

	var types []string
	for _, a := range e.announcements(t, transferID) {
		types = append(types, a.eventType)
	}

	return types
}

// published returns the newest event of a type the service stored about a transfer, checked
// against its schema and its flow, as the relay would publish it. Feeding it back to apply is
// the choreography: the ledger reads its own topic.
func (e *ledgerEnv) published(t *testing.T, cause *events.Envelope, transferID, eventType string) *events.Envelope {
	t.Helper()

	var found *announcement

	for _, a := range e.announcements(t, transferID) {
		if a.eventType == eventType {
			latest := a
			found = &latest
		}
	}

	require.NotNil(t, found, "No %s was announced about transfer %s", eventType, transferID)
	assert.Equal(t, "ledger", found.aggregateType, "Ledger events go out under the ledger aggregate")
	assert.Nil(t, found.publishedAt, "The relay publishes it, the service does not")

	// The event respects its schema, and is placed in the flow of the one that caused it
	envelope := contracttest.Conforms(t, found.payload)
	assert.Equal(t, eventType, envelope.Type)
	assert.Equal(t, 1, envelope.Version)
	assert.Equal(t, transferID, envelope.AggregateID, "Keyed by the transfer")
	assert.Equal(t, transferID, envelope.SagaID)
	assert.Equal(t, cause.EventID, envelope.CausationID, "The step names the event that asked for it")
	assert.Equal(t, cause.CorrelationID, envelope.CorrelationID)

	return envelope
}

// requested builds the TransferRequested event of a new transfer, as the transfer-service
// publishes it.
func requested(t *testing.T, source, destination string, amount int64, currency string) *events.Envelope {
	t.Helper()

	id := uuid.NewString()

	envelope, err := events.New(
		events.Metadata{AggregateID: id, CorrelationID: "req-" + id, SagaID: id},
		&transferv1.TransferRequested{
			TransferId:           id,
			SourceAccountId:      source,
			DestinationAccountId: destination,
			Amount:               amount,
			Currency:             currency,
		})
	require.NoError(t, err)

	envelope.OccurredAt = noon

	return envelope
}

// approved builds the FraudApproved event of a transfer, as the fraud-service publishes it.
func approved(t *testing.T, cause *events.Envelope) *events.Envelope {
	t.Helper()

	transferID := cause.AggregateID

	envelope, err := events.New(cause.Next(transferID), &fraudv1.FraudApproved{TransferId: transferID})
	require.NoError(t, err)

	return envelope
}

// again is the same fact delivered as another event, as a replay by hand would deliver it.
// The inbox never lets the same event id in twice, so this is the case it cannot catch.
func again(cause *events.Envelope) *events.Envelope {
	duplicate := *cause
	duplicate.EventID = uuid.NewString()

	return &duplicate
}

// fixture parses the example document of an event, the one every consumer must handle.
func fixture(t *testing.T, name string) *events.Envelope {
	t.Helper()

	envelope, err := events.Parse(contracttest.Fixture(t, name, 1))
	require.NoError(t, err)

	return envelope
}

// debited walks a transfer to the end of the DEBIT step: accounts seeded, intent recorded and
// the debit applied. It returns the request and the published AccountDebited.
func (e *ledgerEnv) debited(t *testing.T, source, destination string, amount int64) (request, accountDebited *events.Envelope) {
	t.Helper()

	e.createAccount(t, source, entity.AccountCustomer, "BRL", entity.AccountActive)
	e.deposit(t, source, amount, "BRL")

	request = requested(t, source, destination, amount, "BRL")
	require.NoError(t, e.record(request))

	cause := approved(t, request)
	require.NoError(t, e.apply(cause))

	return request, e.published(t, cause, request.AggregateID, "AccountDebited")
}

// The consumer is tested against the fixtures every producer is held to, and what it publishes
// against the schema the consumers of its own events are tested with.
func TestApplyEvent_HappyPathMovesTheMoney(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	env.createAccount(t, "acc-001", entity.AccountCustomer, "BRL", entity.AccountActive)
	env.createAccount(t, "acc-002", entity.AccountCustomer, "BRL", entity.AccountActive)
	env.deposit(t, "acc-001", 10_000, "BRL")

	require.NoError(t, env.record(fixture(t, "TransferRequested")))

	// FraudApproved carries only the transfer id: the debit uses what was recorded
	cause := fixture(t, "FraudApproved")
	require.NoError(t, env.apply(cause))

	debitEntry := env.entryOf(t, fixtureTransferID, entity.StepDebit)
	require.NotNil(t, debitEntry, "The DEBIT step wrote its entry")
	assert.EqualValues(t, 8500, env.balance(t, "acc-001"))
	assert.EqualValues(t, 1500, env.balance(t, "transit:BRL"), "The amount waits in transit between the steps")

	debitedEnvelope := env.published(t, cause, fixtureTransferID, "AccountDebited")

	var debitedPayload ledgerv1.AccountDebited
	require.NoError(t, debitedEnvelope.DecodePayload(&debitedPayload))
	assert.Equal(t, "acc-001", debitedPayload.GetAccountId())
	assert.EqualValues(t, 1500, debitedPayload.GetAmount())
	assert.Equal(t, "BRL", debitedPayload.GetCurrency())

	// The credit is asked for by the fixture of AccountDebited, the event this service publishes
	creditCause := fixture(t, "AccountDebited")
	require.NoError(t, env.apply(creditCause))

	require.NotNil(t, env.entryOf(t, fixtureTransferID, entity.StepCredit))
	assert.EqualValues(t, 8500, env.balance(t, "acc-001"), "The source paid once")
	assert.EqualValues(t, 1500, env.balance(t, "acc-002"), "The destination received the amount")
	assert.EqualValues(t, 0, env.balance(t, "transit:BRL"), "The transit account is zero at rest")

	creditedEnvelope := env.published(t, creditCause, fixtureTransferID, "AccountCredited")

	var creditedPayload ledgerv1.AccountCredited
	require.NoError(t, creditedEnvelope.DecodePayload(&creditedPayload))
	assert.Equal(t, "acc-002", creditedPayload.GetAccountId())
	assert.EqualValues(t, 1500, creditedPayload.GetAmount())

	assert.Equal(t, []string{"AccountDebited", "AccountCredited"}, env.announcedTypes(t, fixtureTransferID))
}

// The transit account of a currency is opened by the first debit in it, idempotently, in the
// transaction of the entry that posts to it.
func TestApplyEvent_FirstDebitOpensTheTransitAccount(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		account, err := env.repo.FindAccountForUpdate(ctx, tx, "transit:BRL")
		require.NoError(t, err)
		assert.Nil(t, account, "No transit account before the first debit")
	})

	env.debited(t, "acc-first", "acc-destination", 1500)

	env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		account, err := env.repo.FindAccountForUpdate(ctx, tx, "transit:BRL")
		require.NoError(t, err)
		require.NotNil(t, account)

		assert.Equal(t, entity.AccountSystem, account.Type)
		assert.Equal(t, entity.AccountActive, account.Status)
		assert.Equal(t, "BRL", account.Currency)
	})
}

func TestApplyEvent_DebitRefused(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	// The accounts the cases share. Each case uses a source of its own.
	env.createAccount(t, "acc-short", entity.AccountCustomer, "BRL", entity.AccountActive)
	env.deposit(t, "acc-short", 1400, "BRL")
	env.createAccount(t, "acc-penniless", entity.AccountCustomer, "BRL", entity.AccountActive)
	env.createAccount(t, "acc-blocked", entity.AccountCustomer, "BRL", entity.AccountBlocked)
	env.deposit(t, "acc-usd", 10_000, "USD")

	tests := []struct {
		name   string
		source string
	}{
		{"a balance that does not cover the amount", "acc-short"},
		{"an account with no postings at all", "acc-penniless"},
		{"an account that does not exist", "acc-ghost"},
		{"a blocked account", "acc-blocked"},
		{"an account in another currency", "acc-usd"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			request := requested(t, tt.source, "acc-002", 1500, "BRL")
			require.NoError(t, env.record(request))

			cause := approved(t, request)
			require.NoError(t, env.apply(cause), "A refusal is an answer, not a failure")

			assert.Zero(t, env.entryCount(t, request.AggregateID), "Nothing was debited")
			assert.Equal(t, []string{"InsufficientFunds"}, env.announcedTypes(t, request.AggregateID))

			envelope := env.published(t, cause, request.AggregateID, "InsufficientFunds")

			var payload ledgerv1.InsufficientFunds
			require.NoError(t, envelope.DecodePayload(&payload))
			assert.Equal(t, tt.source, payload.GetAccountId())
			assert.EqualValues(t, 1500, payload.GetAmount())
			assert.Equal(t, "BRL", payload.GetCurrency())
		})
	}
}

func TestApplyEvent_DebitRefused_ReachingTheLimitIsAllowed(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	_, accountDebited := env.debited(t, "acc-exact", "acc-002", 1500)

	var payload ledgerv1.AccountDebited
	require.NoError(t, accountDebited.DecodePayload(&payload))
	assert.EqualValues(t, 1500, payload.GetAmount(), "A balance that covers the amount exactly is debited")
	assert.Zero(t, env.balance(t, "acc-exact"))
}

// A system account is the other side of money entering or leaving the ledger and may go
// negative, so it is debited without a balance check (ADR-0012).
func TestApplyEvent_SystemSourceIsNotBalanceChecked(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)
	env.createAccount(t, "treasury", entity.AccountSystem, "BRL", entity.AccountActive)

	request := requested(t, "treasury", "acc-002", 1500, "BRL")
	require.NoError(t, env.record(request))
	require.NoError(t, env.apply(approved(t, request)))

	assert.Equal(t, []string{"AccountDebited"}, env.announcedTypes(t, request.AggregateID))
	assert.EqualValues(t, -1500, env.balance(t, "treasury"))
}

func TestApplyEvent_CreditRefusedThenReversalRestoresTheSource(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	env.createAccount(t, "acc-walled", entity.AccountCustomer, "BRL", entity.AccountBlocked)
	env.createAccount(t, "acc-cents", entity.AccountCustomer, "USD", entity.AccountActive)

	tests := []struct {
		name        string
		destination string
		wantReason  string
	}{
		{"a blocked destination", "acc-walled", "destination account is blocked"},
		{"a destination that does not exist", "acc-nobody", "destination account not found"},
		{"a destination in another currency", "acc-cents", "destination account does not hold BRL"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := "acc-src-" + uuid.NewString()[:8]
			_, accountDebited := env.debited(t, source, tt.destination, 1500)
			transferID := accountDebited.AggregateID

			// The credit fails: no entry is written, and the reason says why
			require.NoError(t, env.apply(accountDebited))

			assert.Nil(t, env.entryOf(t, transferID, entity.StepCredit))
			creditFailed := env.published(t, accountDebited, transferID, "CreditFailed")

			var failedPayload ledgerv1.CreditFailed
			require.NoError(t, creditFailed.DecodePayload(&failedPayload))
			assert.Equal(t, tt.destination, failedPayload.GetAccountId())
			assert.Equal(t, tt.wantReason, failedPayload.GetReason())

			// The ledger reads its own CreditFailed and reverses the debit
			require.NoError(t, env.apply(creditFailed))

			debitEntry := env.entryOf(t, transferID, entity.StepDebit)
			reversalEntry := env.entryOf(t, transferID, entity.StepReversal)
			require.NotNil(t, reversalEntry)
			assert.Equal(t, debitEntry.ID, reversalEntry.ReversesEntryID, "The reversal names the debit it undoes")

			// The transit account is shared by the parallel cases, so its zero at rest is
			// asserted by the tests that own their environment alone.
			assert.EqualValues(t, 1500, env.balance(t, source), "The source has its money back")

			reversed := env.published(t, creditFailed, transferID, "DebitReversed")

			var reversedPayload ledgerv1.DebitReversed
			require.NoError(t, reversed.DecodePayload(&reversedPayload))
			assert.Equal(t, source, reversedPayload.GetAccountId())
			assert.EqualValues(t, 1500, reversedPayload.GetAmount())
			assert.Equal(t, "BRL", reversedPayload.GetCurrency())

			assert.Equal(t, []string{"AccountDebited", "CreditFailed", "DebitReversed"},
				env.announcedTypes(t, transferID))
		})
	}
}

// The compensation path handled from the fixtures, the documents every producer is held to.
func TestApplyEvent_CompensationHandlesTheFixtures(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	env.createAccount(t, "acc-001", entity.AccountCustomer, "BRL", entity.AccountActive)
	env.createAccount(t, "acc-002", entity.AccountCustomer, "BRL", entity.AccountBlocked)
	env.deposit(t, "acc-001", 1500, "BRL")

	require.NoError(t, env.record(fixture(t, "TransferRequested")))
	require.NoError(t, env.apply(fixture(t, "FraudApproved")))
	require.NoError(t, env.apply(fixture(t, "AccountDebited")), "The credit is refused: acc-002 is blocked")
	require.NoError(t, env.apply(fixture(t, "CreditFailed")))

	assert.NotNil(t, env.entryOf(t, fixtureTransferID, entity.StepReversal))
	assert.EqualValues(t, 1500, env.balance(t, "acc-001"))
	assert.EqualValues(t, 0, env.balance(t, "transit:BRL"))
	assert.EqualValues(t, 0, env.balance(t, "acc-002"))

	assert.Equal(t, []string{"AccountDebited", "CreditFailed", "DebitReversed"},
		env.announcedTypes(t, fixtureTransferID))
}

// A step replayed under another event id, which the inbox cannot catch, finds its entry
// already written and does nothing: UNIQUE (saga_id, step) is the backstop it leans on.
// The phases build on each other, so this test walks them in order.
func TestApplyEvent_ReplayedStepWritesNothingTwice(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)
	env.createAccount(t, "acc-rich", entity.AccountCustomer, "BRL", entity.AccountActive)

	request, accountDebited := env.debited(t, "acc-replay", "acc-rich", 1500)
	transferID := request.AggregateID

	// A replayed debit changes nothing
	require.NoError(t, env.apply(again(approved(t, request))))

	assert.Equal(t, 1, env.entryCount(t, transferID), "One entry")
	assert.Equal(t, []string{"AccountDebited"}, env.announcedTypes(t, transferID), "One event")

	// A replayed credit changes nothing either
	require.NoError(t, env.apply(accountDebited))
	require.NoError(t, env.apply(again(accountDebited)))

	assert.Equal(t, 2, env.entryCount(t, transferID))
	assert.Equal(t, []string{"AccountDebited", "AccountCredited"}, env.announcedTypes(t, transferID))
	assert.EqualValues(t, 1500, env.balance(t, "acc-rich"), "The destination was paid once")
}

func TestApplyEvent_ReplayedReversalWritesNothingTwice(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	_, accountDebited := env.debited(t, "acc-undone", "acc-nowhere", 1500)
	transferID := accountDebited.AggregateID

	require.NoError(t, env.apply(accountDebited))
	creditFailed := env.published(t, accountDebited, transferID, "CreditFailed")

	require.NoError(t, env.apply(creditFailed))
	require.NoError(t, env.apply(again(creditFailed)))

	assert.Equal(t, 2, env.entryCount(t, transferID), "The debit and one reversal")
	assert.EqualValues(t, 1500, env.balance(t, "acc-undone"), "The money came back once")
	assert.Equal(t, []string{"AccountDebited", "CreditFailed", "DebitReversed"}, env.announcedTypes(t, transferID))
}

// A credit replayed after the saga compensated must not move the money again: the reversal
// already gave it back to the source.
func TestApplyEvent_CreditAfterReversalIsIgnored(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	_, accountDebited := env.debited(t, "acc-settled", "acc-late", 1500)
	transferID := accountDebited.AggregateID

	require.NoError(t, env.apply(accountDebited))
	creditFailed := env.published(t, accountDebited, transferID, "CreditFailed")
	require.NoError(t, env.apply(creditFailed))

	// The destination now exists: a replayed credit would find it creditable
	env.createAccount(t, "acc-late", entity.AccountCustomer, "BRL", entity.AccountActive)

	require.NoError(t, env.apply(again(accountDebited)))

	assert.Nil(t, env.entryOf(t, transferID, entity.StepCredit), "No credit after the compensation")
	assert.EqualValues(t, 0, env.balance(t, "acc-late"))
	assert.EqualValues(t, 1500, env.balance(t, "acc-settled"))
	assert.EqualValues(t, 0, env.balance(t, "transit:BRL"))
	assert.Equal(t, []string{"AccountDebited", "CreditFailed", "DebitReversed"}, env.announcedTypes(t, transferID))
}

// A refusal leaves no entry, so a replay under another event id is answered again. The books
// do not move either time; the transfer-service drops the repeated answer as old news.
func TestApplyEvent_ReplayedRefusalIsAnsweredAgain(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)
	env.createAccount(t, "acc-empty", entity.AccountCustomer, "BRL", entity.AccountActive)

	request := requested(t, "acc-empty", "acc-002", 1500, "BRL")
	require.NoError(t, env.record(request))

	cause := approved(t, request)
	require.NoError(t, env.apply(cause))
	require.NoError(t, env.apply(again(cause)))

	assert.Zero(t, env.entryCount(t, request.AggregateID))
	assert.Equal(t, []string{"InsufficientFunds", "InsufficientFunds"}, env.announcedTypes(t, request.AggregateID))
}

// A FraudApproved can reach this consumer before the TransferRequested reaches the other one.
// The error is temporary: the next delivery finds the transfer recorded.
func TestApplyEvent_FraudApprovedBeforeTheTransferIsKnownIsRetried(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)
	env.createAccount(t, "acc-early", entity.AccountCustomer, "BRL", entity.AccountActive)
	env.deposit(t, "acc-early", 1500, "BRL")

	request := requested(t, "acc-early", "acc-002", 1500, "BRL")
	cause := approved(t, request)

	err := env.apply(cause)
	require.ErrorIs(t, err, service.ErrTransferUnknown)
	assert.False(t, retry.IsPermanent(err), "Waiting for TransferRequested is not permanent")

	require.NoError(t, env.record(request))
	require.NoError(t, env.apply(cause), "The same event passes once the transfer is known")

	assert.Equal(t, []string{"AccountDebited"}, env.announcedTypes(t, request.AggregateID))
}

// The events the ledger itself published are proof of entries in these books. One that reports
// an entry the books do not have contradicts them, and no retry can fix that.
func TestApplyEvent_ContradictionsArePermanent(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	// A transfer recorded but never debited, and one whose credit went through
	pending := requested(t, "acc-pending", "acc-002", 1500, "BRL")
	require.NoError(t, env.record(pending))

	_, completedDebited := env.debited(t, "acc-done", "acc-paid", 1500)
	env.createAccount(t, "acc-paid", entity.AccountCustomer, "BRL", entity.AccountActive)
	require.NoError(t, env.apply(completedDebited))

	completedFailed, err := events.New(completedDebited.Next(completedDebited.AggregateID),
		&ledgerv1.CreditFailed{TransferId: completedDebited.AggregateID, Reason: "a lie"})
	require.NoError(t, err)

	unknown := uuid.NewString()

	debitedOfUnknown, err := events.New(
		events.Metadata{AggregateID: unknown, CorrelationID: "req-x", SagaID: unknown},
		&ledgerv1.AccountDebited{TransferId: unknown, AccountId: "acc-001", Amount: 1500, Currency: "BRL"})
	require.NoError(t, err)

	failedOfUnknown, err := events.New(
		events.Metadata{AggregateID: unknown, CorrelationID: "req-x", SagaID: unknown},
		&ledgerv1.CreditFailed{TransferId: unknown, Reason: "destination account is blocked"})
	require.NoError(t, err)

	failedOfPending, err := events.New(
		events.Metadata{AggregateID: pending.AggregateID, CorrelationID: "req-x", SagaID: pending.AggregateID},
		&ledgerv1.CreditFailed{TransferId: pending.AggregateID, Reason: "destination account is blocked"})
	require.NoError(t, err)

	debitedOfPending, err := events.New(
		events.Metadata{AggregateID: pending.AggregateID, CorrelationID: "req-x", SagaID: pending.AggregateID},
		&ledgerv1.AccountDebited{TransferId: pending.AggregateID, AccountId: "acc-pending", Amount: 1500, Currency: "BRL"})
	require.NoError(t, err)

	tests := []struct {
		name     string
		envelope *events.Envelope
	}{
		{"an AccountDebited for a transfer this ledger never recorded", debitedOfUnknown},
		{"a CreditFailed for a transfer this ledger never recorded", failedOfUnknown},
		{"a CreditFailed for a saga that has no debit entry", failedOfPending},
		{"an AccountDebited for a saga that has no debit entry", debitedOfPending},
		{"a CreditFailed for a saga whose credit went through", completedFailed},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			before := env.entryCount(t, tt.envelope.AggregateID)

			err := env.apply(tt.envelope)

			require.ErrorIs(t, err, service.ErrContradiction)
			assert.True(t, retry.IsPermanent(err), "A contradiction is dead-lettered, not retried")
			assert.Equal(t, before, env.entryCount(t, tt.envelope.AggregateID), "The books did not move")
		})
	}
}

// An AccountDebited that does not say what the recorded transfer asked cannot be applied: the
// books and the event disagree about the money itself.
func TestApplyEvent_TamperedAccountDebitedIsPermanent(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	_, accountDebited := env.debited(t, "acc-honest", "acc-002", 1500)

	var payload ledgerv1.AccountDebited
	require.NoError(t, accountDebited.DecodePayload(&payload))

	tampered, err := events.New(events.Metadata{
		AggregateID:   accountDebited.AggregateID,
		CorrelationID: accountDebited.CorrelationID,
		SagaID:        accountDebited.SagaID,
	}, &ledgerv1.AccountDebited{
		TransferId: payload.GetTransferId(),
		AccountId:  payload.GetAccountId(),
		Amount:     9999, // not what the transfer asked
		Currency:   payload.GetCurrency(),
	})
	require.NoError(t, err)

	applyErr := env.apply(tampered)

	require.ErrorIs(t, applyErr, service.ErrEventMismatch)
	assert.True(t, retry.IsPermanent(applyErr))
	assert.Nil(t, env.entryOf(t, accountDebited.AggregateID, entity.StepCredit))
}

func TestApplyEvent_EventsThatAskForNoStepAreIgnored(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	tests := []struct {
		name string
	}{
		{"FraudRejected"},
		{"InsufficientFunds"},
		{"AccountCredited"},
		{"DebitReversed"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.NoError(t, env.apply(fixture(t, tt.name)))

			assert.Zero(t, env.entryCount(t, fixtureTransferID), "No step was carried out")
			assert.Empty(t, env.announcements(t, fixtureTransferID), "And nothing was announced")
		})
	}
}

func TestApplyEvent_EventThatCanNeverBeHandledIsPermanent(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	mismatched := fixture(t, "FraudApproved")
	mismatched.AggregateID = uuid.NewString()

	unreadVersion := fixture(t, "FraudApproved")
	unreadVersion.Version = 2

	wrongPayload := fixture(t, "FraudApproved")
	wrongPayload.Payload = []byte(`{"transfer_id": 12345}`)

	tests := []struct {
		name     string
		envelope *events.Envelope
		wantErr  error
	}{
		{"a version this service does not read", unreadVersion, service.ErrUnsupportedEventVersion},
		{"a payload about another transfer than its key", mismatched, service.ErrEventMismatch},
		{"a payload that does not match the schema", wrongPayload, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := env.apply(tt.envelope)

			require.Error(t, err)
			assert.True(t, retry.IsPermanent(err))

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}
		})
	}
}

func TestRecordTransfer_RecordsWhatTheSagaWillNeed(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	require.NoError(t, env.record(fixture(t, "TransferRequested")))

	env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		transfer, err := env.repo.FindTransferForUpdate(ctx, tx, fixtureTransferID)
		require.NoError(t, err)
		require.NotNil(t, transfer)

		assert.Equal(t, "acc-001", transfer.SourceAccountID)
		assert.Equal(t, "acc-002", transfer.DestinationAccountID)
		assert.EqualValues(t, 1500, transfer.Amount)
		assert.Equal(t, "BRL", transfer.Currency)
	})

	assert.Empty(t, env.announcements(t, fixtureTransferID), "Recording a transfer announces nothing")
}

func TestRecordTransfer_FirstRecordWins(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	request := requested(t, "acc-001", "acc-002", 1500, "BRL")
	require.NoError(t, env.record(request))

	// The same transfer replayed under another event id, now telling another story
	tampered, err := events.New(events.Metadata{
		AggregateID:   request.AggregateID,
		CorrelationID: request.CorrelationID,
		SagaID:        request.SagaID,
	}, &transferv1.TransferRequested{
		TransferId:           request.AggregateID,
		SourceAccountId:      "acc-thief",
		DestinationAccountId: "acc-002",
		Amount:               9999,
		Currency:             "BRL",
	})
	require.NoError(t, err)

	require.NoError(t, env.record(tampered))

	env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		transfer, err := env.repo.FindTransferForUpdate(ctx, tx, request.AggregateID)
		require.NoError(t, err)
		require.NotNil(t, transfer)

		assert.Equal(t, "acc-001", transfer.SourceAccountID, "The first record stands")
		assert.EqualValues(t, 1500, transfer.Amount)
	})
}

func TestRecordTransfer_EventThatCanNeverBeHandledIsPermanent(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	invalid := func(change func(m *transferv1.TransferRequested)) *events.Envelope {
		id := uuid.NewString()
		message := &transferv1.TransferRequested{
			TransferId:           id,
			SourceAccountId:      "acc-001",
			DestinationAccountId: "acc-002",
			Amount:               1500,
			Currency:             "BRL",
		}
		change(message)

		// The aggregate keeps the original id, so changing the payload id makes a mismatch
		envelope, err := events.New(events.Metadata{AggregateID: id, CorrelationID: "req-1", SagaID: id}, message)
		require.NoError(t, err)

		return envelope
	}

	unreadVersion := fixture(t, "TransferRequested")
	unreadVersion.Version = 2

	tests := []struct {
		name     string
		envelope *events.Envelope
		wantErr  error
	}{
		{"a version this service does not read", unreadVersion, service.ErrUnsupportedEventVersion},
		{"an amount that is not positive", invalid(func(m *transferv1.TransferRequested) { m.Amount = -1 }), entity.ErrInvalidTransfer},
		{"the same account on both sides", invalid(func(m *transferv1.TransferRequested) { m.DestinationAccountId = "acc-001" }), entity.ErrInvalidTransfer},
		{"a currency that is not a code", invalid(func(m *transferv1.TransferRequested) { m.Currency = "real" }), entity.ErrInvalidTransfer},
		{"a payload about another transfer than its key", invalid(func(m *transferv1.TransferRequested) { m.TransferId = uuid.NewString() }), service.ErrEventMismatch},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := env.record(tt.envelope)

			require.Error(t, err)
			assert.True(t, retry.IsPermanent(err))

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}
		})
	}
}

func TestRecordTransfer_EventsOfOtherTypesAreIgnored(t *testing.T) {
	t.Parallel()

	env := newLedgerEnv(t)

	require.NoError(t, env.record(fixture(t, "FraudApproved")))

	env.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		transfer, err := env.repo.FindTransferForUpdate(ctx, tx, fixtureTransferID)
		require.NoError(t, err)
		assert.Nil(t, transfer)
	})
}
