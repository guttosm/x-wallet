package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/app"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/service"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// captureLogs replaces the default logger by one that writes to a buffer for the duration of the test.
// The default logger belongs to the process, so a test that captures it cannot run in parallel.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()

	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	var buffer bytes.Buffer
	slog.SetDefault(logger.New(&buffer, "test-service", logger.WithLevel(slog.LevelDebug)))

	return &buffer
}

// decisionsIn returns the fields of each decision line, without the ones every line has.
func decisionsIn(t *testing.T, logs string) []map[string]any {
	t.Helper()

	var found []map[string]any

	for line := range strings.Lines(logs) {
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record))

		if _, decision := record[logger.EventNameKey]; !decision {
			continue
		}

		for _, field := range []string{"time", "level", "service", "env", "version", "correlation_id"} {
			delete(record, field)
		}

		found = append(found, record)
	}

	return found
}

// consume handles a message as the subscriber does, with the line it writes when the message ends.
func consume(t *testing.T, handle messaging.Handler, message messaging.Message) {
	t.Helper()

	delivery := messaging.NewDelivery(message.Topic, 0, 1, "test-group", "", "")
	ctx := messaging.WithDelivery(context.Background(), delivery)

	err := handle(ctx, message)
	delivery.Log(ctx, time.Millisecond, err)
	require.NoError(t, err)
}

// What must never be in a log. The amount is long enough not to be found by chance in an id or a time.
const (
	markerSource      = "acc-marker-source"
	markerDestination = "acc-marker-destination"
	markerAmount      = "918273645546"
)

// assertNoMarkers checks that the logs of a full handling carry no account id and no amount.
func assertNoMarkers(t *testing.T, logs string) {
	t.Helper()

	require.NotEmpty(t, logs)

	// Not "acc-" alone: a group of a UUID can end with it
	for _, marker := range []string{"marker", markerAmount, markerAmount[:len(markerAmount)-2]} {
		assert.NotContains(t, logs, marker)
	}
}

// sagaMessage is an event of another service about a transfer, with the payload given.
func sagaMessage(topic, transferID, eventType, payload string) messaging.Message {
	value := `{"event_id":"` + uuid.NewString() + `","type":"` + eventType + `","version":1,"aggregate_id":"` + transferID +
		`","correlation_id":"req-1","saga_id":"` + transferID + `","occurred_at":"2026-12-03T14:07:31Z","payload":` + payload + `}`

	return messaging.Message{Topic: topic, Key: transferID, Value: []byte(value)}
}

// requestedByMarker is the TransferRequested of a transfer between the marker accounts.
func requestedByMarker(transferID, amount string) messaging.Message {
	return sagaMessage(transferTopic, transferID, "TransferRequested", `{"transfer_id":"`+transferID+
		`","source_account_id":"`+markerSource+`","destination_account_id":"`+markerDestination+
		`","amount":"`+amount+`","currency":"BRL"}`)
}

func approvedByFraud(transferID string) messaging.Message {
	return sagaMessage(fraudTopic, transferID, "FraudApproved", `{"transfer_id":"`+transferID+`"}`)
}

// open opens an account in a status and a currency, with no money.
func (e *sagaEnv) open(t *testing.T, id, currency string, status entity.AccountStatus) {
	t.Helper()

	account, err := entity.NewAccount(id, entity.AccountCustomer, currency, noon)
	require.NoError(t, err)
	account.Status = status

	e.inTx(t, func(ctx context.Context, tx pgx.Tx) {
		require.NoError(t, e.repo.CreateAccount(ctx, tx, account))
	})
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestSagaHandler_LogsEachDecisionOnce(t *testing.T) {
	type line struct{ name, outcome, reason, step string }

	const funds = 150_000

	debited := line{"ledger.posted", "success", "", "debit"}
	reversed := line{"ledger.posted", "success", "", "reversal"}
	active := func(id string) func(*testing.T, *sagaEnv) {
		return func(t *testing.T, e *sagaEnv) { t.Helper(); e.seed(t, id, entity.AccountActive, funds) }
	}
	opened := func(id, currency string, status entity.AccountStatus) func(*testing.T, *sagaEnv) {
		return func(t *testing.T, e *sagaEnv) { t.Helper(); e.open(t, id, currency, status) }
	}

	tests := []struct {
		name     string
		accounts []func(*testing.T, *sagaEnv)
		// The events of this service that come back to it, in order
		own  []string
		want []line
	}{
		{
			name:     "posted",
			accounts: []func(*testing.T, *sagaEnv){active(markerSource), opened(markerDestination, "BRL", entity.AccountActive)},
			own:      []string{"AccountDebited"},
			want:     []line{debited, {"ledger.posted", "success", "", "credit"}},
		},
		{
			name:     "a source without the money",
			accounts: []func(*testing.T, *sagaEnv){opened(markerSource, "BRL", entity.AccountActive)},
			want:     []line{{"ledger.refused", "failure", "insufficient_funds", "debit"}},
		},
		{
			name:     "a blocked source",
			accounts: []func(*testing.T, *sagaEnv){opened(markerSource, "BRL", entity.AccountBlocked)},
			want:     []line{{"ledger.refused", "failure", "account_blocked", "debit"}},
		},
		{
			name:     "a source in another currency",
			accounts: []func(*testing.T, *sagaEnv){opened(markerSource, "USD", entity.AccountActive)},
			want:     []line{{"ledger.refused", "failure", "currency_mismatch", "debit"}},
		},
		{
			name: "a source that does not exist",
			want: []line{{"ledger.refused", "failure", "account_not_found", "debit"}},
		},
		{
			name:     "a blocked destination",
			accounts: []func(*testing.T, *sagaEnv){active(markerSource), opened(markerDestination, "BRL", entity.AccountBlocked)},
			own:      []string{"AccountDebited", "CreditFailed"},
			want:     []line{debited, {"ledger.refused", "failure", "account_blocked", "credit"}, reversed},
		},
		{
			name:     "a destination in another currency",
			accounts: []func(*testing.T, *sagaEnv){active(markerSource), opened(markerDestination, "USD", entity.AccountActive)},
			own:      []string{"AccountDebited", "CreditFailed"},
			want:     []line{debited, {"ledger.refused", "failure", "currency_mismatch", "credit"}, reversed},
		},
		{
			name:     "a destination that does not exist",
			accounts: []func(*testing.T, *sagaEnv){active(markerSource)},
			own:      []string{"AccountDebited", "CreditFailed"},
			want:     []line{debited, {"ledger.refused", "failure", "account_not_found", "credit"}, reversed},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newSagaEnv(t)
			for _, open := range tt.accounts {
				open(t, env)
			}

			record, apply := env.handlers(t, &deadLetters{})
			transferID := uuid.NewString()
			logs := captureLogs(t)

			consume(t, record, requestedByMarker(transferID, "150000"))
			assert.Empty(t, decisionsIn(t, logs.String()), "A transfer that is only recorded decides nothing")

			delivered := []messaging.Message{approvedByFraud(transferID)}
			consume(t, apply, delivered[0])

			for _, event := range tt.own {
				message := env.published(t, transferID, event)
				consume(t, apply, message)
				delivered = append(delivered, message)
			}

			want := make([]map[string]any, 0, len(tt.want))
			for _, w := range tt.want {
				fields := map[string]any{
					"msg": w.name + " " + w.outcome, "evt.name": w.name, "evt.outcome": w.outcome, "step": w.step,
					"transfer_id": transferID, "saga_id": transferID, "currency": "BRL", "amount_band": "1k_to_10k",
				}

				if w.reason != "" {
					fields["evt.reason"] = w.reason
					fields["msg"] = w.name + " " + w.outcome + " (" + w.reason + ")"
				}

				want = append(want, fields)
			}

			assert.Equal(t, want, decisionsIn(t, logs.String()))

			logs.Reset()
			for _, message := range delivered {
				consume(t, apply, message)
			}
			assert.Empty(t, decisionsIn(t, logs.String()), "A duplicate decides nothing")
		})
	}
}

// rollingBack does the work of ApplyEvent and then fails, a number of times, like a commit that does
// not go through.
type rollingBack struct {
	service.LedgerService

	failures int
}

func (r *rollingBack) ApplyEvent(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	if err := r.LedgerService.ApplyEvent(ctx, tx, envelope); err != nil {
		return err
	}

	if r.failures > 0 {
		r.failures--
		return errors.New("connection reset by peer")
	}

	return nil
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestSagaHandler_LogsNoDecisionThatWasRolledBack(t *testing.T) {
	tests := []struct {
		name     string
		funds    int64
		failures int
		want     int
	}{
		{name: "a posting whose first attempts are rolled back is logged once", funds: 1500, failures: 2, want: 1},
		{name: "a posting that never commits is not logged", funds: 1500, failures: 100, want: 0},
		{name: "a refusal that never commits is not logged", funds: 0, failures: 100, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newSagaEnv(t)
			env.seed(t, markerSource, entity.AccountActive, tt.funds)

			record, _ := env.handlers(t, &deadLetters{})
			env.service = &rollingBack{LedgerService: env.service, failures: tt.failures}
			_, apply := env.handlers(t, &deadLetters{})

			transferID := uuid.NewString()
			logs := captureLogs(t)

			consume(t, record, requestedByMarker(transferID, "1500"))
			consume(t, apply, approvedByFraud(transferID))

			assert.Len(t, decisionsIn(t, logs.String()), tt.want)
		})
	}
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestHandlers_LogNoAccountAndNoAmount(t *testing.T) {
	env := newSagaEnv(t)
	env.seed(t, markerSource, entity.AccountActive, 918273645546)
	env.open(t, markerDestination, "BRL", entity.AccountBlocked)

	dlq := &deadLetters{}
	record, apply := env.handlers(t, dlq)
	reversed, refused, unknown := uuid.NewString(), uuid.NewString(), uuid.NewString()
	logs := captureLogs(t)

	// Posted, refused at the credit and reversed
	consume(t, record, requestedByMarker(reversed, markerAmount))
	consume(t, apply, approvedByFraud(reversed))
	consume(t, apply, env.published(t, reversed, "AccountDebited"))
	consume(t, apply, env.published(t, reversed, "CreditFailed"))

	// Refused at the debit
	consume(t, record, requestedByMarker(refused, markerAmount+"0"))
	consume(t, apply, approvedByFraud(refused))

	// Dead-lettered: not valid, not readable, not what the transfer asked, and not known
	consume(t, record, requestedByMarker(uuid.NewString(), "-"+markerAmount))
	consume(t, record, requestedByMarker(uuid.NewString(), markerSource))
	consume(t, apply, sagaMessage(ledgerTopic, reversed, "AccountDebited",
		`{"transfer_id":"`+reversed+`","account_id":"`+markerDestination+`","amount":"`+markerAmount+`","currency":"BRL"}`))
	consume(t, apply, approvedByFraud(unknown))

	assert.Len(t, dlq.sent(), 4)
	assert.Len(t, decisionsIn(t, logs.String()), 4)
	assertNoMarkers(t, logs.String())
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestWalletHandler_LogsTheWalletAndNotItsAccount(t *testing.T) {
	const walletID = "0194f3b0-2b3c-7d4e-9f50-6b7c8d9e0f12"

	env := newSagaEnv(t)
	dlq := &deadLetters{}
	accounts := service.NewWalletAccounts(env.repo)

	handle, err := app.NewWalletHandler(env.pool, accounts, dlq, env.policy)
	require.NoError(t, err)

	logs := captureLogs(t)
	event := func(name string) messaging.Message {
		return messaging.Message{Topic: "wallet.wallet.events", Key: walletID, Value: contracttest.Fixture(t, name, 1)}
	}

	// Blocked before it is open: tried again, and given up on
	consume(t, handle, event("WalletBlocked"))
	require.Len(t, dlq.sent(), 1)
	assert.NotContains(t, logs.String(), "Account of a wallet changed")

	// Another event that says the same, such as the answer to a command sent again, changes nothing
	again := func(name string) messaging.Message {
		var document map[string]any
		require.NoError(t, json.Unmarshal(contracttest.Fixture(t, name, 1), &document))
		document["event_id"] = uuid.NewString()

		value, err := json.Marshal(document)
		require.NoError(t, err)

		return messaging.Message{Topic: "wallet.wallet.events", Key: walletID, Value: value}
	}

	consume(t, handle, event("WalletCreated"))
	consume(t, handle, event("WalletCreated"))
	consume(t, handle, again("WalletCreated"))
	consume(t, handle, again("WalletUnblocked"))
	assert.NotContains(t, logs.String(), "Account of a wallet changed", "It was active already")

	consume(t, handle, again("WalletBlocked"))
	consume(t, handle, again("WalletBlocked"))
	require.Len(t, dlq.sent(), 1, "All of them were handled")

	assert.Equal(t, 1, strings.Count(logs.String(), "Account of a wallet opened"))
	assert.Equal(t, 1, strings.Count(logs.String(), "Account of a wallet changed"))
	assert.Contains(t, logs.String(), `"wallet_id":"`+walletID+`"`)
	assert.NotContains(t, logs.String(), "wal-"+walletID)
}
