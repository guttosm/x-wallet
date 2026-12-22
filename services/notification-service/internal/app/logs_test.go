package app_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	onboardingv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/notification-service/internal/app"
	"github.com/guttosm/x-wallet/services/notification-service/internal/logtest"
	"github.com/guttosm/x-wallet/services/notification-service/internal/mail"
	"github.com/guttosm/x-wallet/services/notification-service/internal/service"
	"github.com/guttosm/x-wallet/services/notification-service/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

var logs *logtest.Recorder

func TestMain(m *testing.M) {
	logs = logtest.Install()

	m.Run()
}

// noDeadLetters takes the dead letters and forgets them.
type noDeadLetters struct{}

func (noDeadLetters) Publish(context.Context, ...messaging.Message) error { return nil }

// mailer takes every message, or answers each with err.
type mailer struct{ err error }

func (m *mailer) Send(context.Context, mail.Message) error { return m.err }

func newHandler(t *testing.T, mailer service.Mailer) (messaging.Handler, *service.Notifier, *pgxpool.Pool) {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
	notifier := service.NewNotifier(pool, mailer)

	handler, err := app.NewEventHandler(pool, notifier, noDeadLetters{},
		retry.Policy{MaxAttempts: 2, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond, Multiplier: 2})
	require.NoError(t, err)

	return handler, notifier, pool
}

func messageOf(t *testing.T, aggregate, id string, payload proto.Message) messaging.Message {
	t.Helper()

	envelope, err := events.New(events.Metadata{AggregateID: id, CorrelationID: "req-1", SagaID: id}, payload)
	require.NoError(t, err)

	value, err := json.Marshal(envelope)
	require.NoError(t, err)

	return messaging.Message{Topic: events.Topic(aggregate), Key: id, Value: value}
}

// deliver hands a message to the handler as the subscriber does, with the line that ends it.
func deliver(t *testing.T, handler messaging.Handler, message messaging.Message) {
	t.Helper()

	delivery := messaging.NewDelivery(message.Topic, 0, 0, service.ConsumerName, "", "")
	err := handler(messaging.WithDelivery(context.Background(), delivery), message)
	delivery.Log(context.Background(), time.Millisecond, err)

	require.NoError(t, err)
}

func onboarded(t *testing.T, id string) messaging.Message {
	t.Helper()

	return messageOf(t, events.AggregateOnboarding, id, &onboardingv1.OnboardingCompleted{
		OnboardingId: id, Name: "Zulmira Marker", Email: "zulmira@marker.example", UserId: "u-1", WalletId: "w-1", AccountId: "wal-marker",
	})
}

func TestLogs_TheEndOfAnEmail(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		err        error
		passes     int
		want       []string
		wantReason any
	}{
		{name: "sent, once", passes: 3, want: []string{"notification.sent success"}},
		{name: "refused, and tried again later", err: errors.New("550 zulmira.marker"), passes: 1},
		{
			name: "given up on", err: errors.New("550 zulmira.marker"), passes: 6,
			want: []string{"notification.sent failure (attempts_exhausted)"}, wantReason: "attempts_exhausted",
		},
		{
			name: "to nobody", err: mail.ErrInvalidRecipient, passes: 6,
			want: []string{"notification.sent failure (invalid_recipient)"}, wantReason: "invalid_recipient",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler, notifier, _ := newHandler(t, &mailer{err: tt.err})
			id := uuid.NewString()
			message := onboarded(t, id)

			deliver(t, handler, message)
			deliver(t, handler, message)

			var queued []map[string]any

			for _, line := range logs.With("saga_id", id) {
				if line["msg"] == "E-mail queued" {
					queued = append(queued, line)
				}
			}

			require.Len(t, queued, 1, "A duplicate queues, and logs, nothing")
			assert.Equal(t, "welcome", queued[0]["template"])

			for range tt.passes {
				_, err := notifier.SendPending(context.Background())
				require.NoError(t, err)
			}

			notificationID := queued[0]["notification_id"].(string)
			require.Equal(t, tt.want, logs.Decisions("notification_id", notificationID))

			if len(tt.want) > 0 {
				lines := logs.With("notification_id", notificationID)
				assert.Equal(t, "notification.sent", lines[len(lines)-1]["evt.name"])
				assert.Equal(t, "welcome", lines[len(lines)-1]["template"])
				assert.Equal(t, tt.wantReason, lines[len(lines)-1]["evt.reason"])
			}

			assertClean(t)
		})
	}
}

// The transfers of a customer, and of an account that is nobody's.
func TestLogs_ATransferNamesNoAccountAndNoAmount(t *testing.T) {
	t.Parallel()

	handler, notifier, _ := newHandler(t, &mailer{})
	id := uuid.NewString()

	deliver(t, handler, onboarded(t, uuid.NewString()))
	deliver(t, handler, messageOf(t, events.AggregateTransfer, id, &transferv1.TransferCompleted{
		TransferId: id, SourceAccountId: "wal-marker", DestinationAccountId: "acc-marker", Amount: 987654321, Currency: "BRL",
	}))

	_, err := notifier.SendPending(context.Background())
	require.NoError(t, err)

	messages := map[any]any{}
	for _, line := range logs.With("saga_id", id) {
		messages[line["msg"]] = line["template"]
	}

	assert.Equal(t, "transfer_sent", messages["E-mail queued"])
	assert.Equal(t, "transfer_received", messages["No recipient for the account: no e-mail"])

	assertClean(t)
}

func TestLogs_NothingForAnEventRolledBack(t *testing.T) {
	t.Parallel()

	handler, _, pool := newHandler(t, &mailer{})
	id := uuid.NewString()

	// The second e-mail of the event cannot be queued, after the first one was
	_, err := pool.Exec(context.Background(), "ALTER TABLE emails ADD CHECK (kind <> 'transfer_received')")
	require.NoError(t, err)

	deliver(t, handler, messageOf(t, events.AggregateTransfer, id, &transferv1.TransferCompleted{
		TransferId: id, SourceAccountId: "acc-001", DestinationAccountId: "acc-002", Amount: 987654321, Currency: "BRL",
	}))

	for _, line := range logs.With("saga_id", id) {
		assert.NotEqual(t, "E-mail queued", line["msg"])
	}

	// The recipient of an account cannot be recorded: the error does not name the account
	_, err = pool.Exec(context.Background(), "ALTER TABLE recipients RENAME TO recipients_away")
	require.NoError(t, err)

	deliver(t, handler, onboarded(t, uuid.NewString()))

	assertClean(t)
}

// assertClean fails if anything the tests of the package sent about the customers was logged.
func assertClean(t *testing.T) {
	t.Helper()

	text := logs.Text()
	for _, marker := range []string{"Zulmira", "Marker", "zulmira", "marker.example", "wal-", "acc-", "987654321", "9.876.543"} {
		assert.NotContains(t, text, marker)
	}
}
