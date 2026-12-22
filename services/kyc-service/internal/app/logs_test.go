package app_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	onboardingv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/kyc-service/internal/app"
	"github.com/guttosm/x-wallet/services/kyc-service/internal/logtest"
	"github.com/guttosm/x-wallet/services/kyc-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/kyc-service/internal/service"
	"github.com/guttosm/x-wallet/services/kyc-service/migrations"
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

func newHandler(t *testing.T) (messaging.Handler, *pgxpool.Pool) {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)

	handler, err := app.NewCommandHandler(pool, service.NewKYCService(postgres.NewCheckRepository(), service.Settings{}), noDeadLetters{},
		retry.Policy{MaxAttempts: 2, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond, Multiplier: 2})
	require.NoError(t, err)

	return handler, pool
}

func messageOf(t *testing.T, onboardingID string, payload proto.Message) messaging.Message {
	t.Helper()

	envelope, err := events.New(events.Metadata{AggregateID: onboardingID, CorrelationID: "req-1", SagaID: onboardingID}, payload)
	require.NoError(t, err)

	value, err := json.Marshal(envelope)
	require.NoError(t, err)

	return messaging.Message{Topic: events.Topic(events.AggregateOnboarding), Key: onboardingID, Value: value}
}

// deliver hands a message to the handler as the subscriber does, with the line that ends it.
func deliver(t *testing.T, handler messaging.Handler, message messaging.Message) {
	t.Helper()

	delivery := messaging.NewDelivery(message.Topic, 0, 0, service.ConsumerName, "", "")
	err := handler(messaging.WithDelivery(context.Background(), delivery), message)
	delivery.Log(context.Background(), time.Millisecond, err)

	require.NoError(t, err)
}

func TestLogs_TheDecisionOfACheck(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		cpf         string
		wantMessage string
		wantOutcome string
		wantReason  any
	}{
		{name: "verified", cpf: "52998224725", wantMessage: "kyc.decision success", wantOutcome: "success"},
		{name: "invalid", cpf: "52998224726", wantMessage: "kyc.decision failure (invalid_cpf)", wantOutcome: "failure", wantReason: "invalid_cpf"},
		{name: "on the deny list", cpf: "98765432100", wantMessage: "kyc.decision failure (deny_list)", wantOutcome: "failure", wantReason: "deny_list"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler, _ := newHandler(t)
			id := uuid.NewString()
			command := &onboardingv1.VerifyCustomer{OnboardingId: id, Name: "Zulmira Marker", Cpf: tt.cpf}
			message := messageOf(t, id, command)

			deliver(t, handler, message)
			deliver(t, handler, message)
			// The saga sent the command again: another event, the same decision
			deliver(t, handler, messageOf(t, id, command))

			require.Equal(t, []string{tt.wantMessage}, logs.Decisions("saga_id", id), "Decided once, logged once")

			line := logs.With("onboarding_id", id)[0]
			assert.Equal(t, "kyc.decision", line["evt.name"])
			assert.Equal(t, tt.wantOutcome, line["evt.outcome"])
			assert.Equal(t, tt.wantReason, line["evt.reason"])
			assert.Equal(t, "req-1", line["correlation_id"])

			assert.NotContains(t, logs.Text(), tt.cpf)
			assert.NotContains(t, logs.Text(), "Marker")
		})
	}
}

func TestLogs_NothingForACheckRolledBack(t *testing.T) {
	t.Parallel()

	handler, pool := newHandler(t)
	id := uuid.NewString()
	message := messageOf(t, id, &onboardingv1.VerifyCustomer{OnboardingId: id, Name: "Zulmira Marker", Cpf: "52998224725"})

	// The answer cannot be written, after the check was decided
	_, err := pool.Exec(context.Background(), "ALTER TABLE outbox RENAME TO outbox_away")
	require.NoError(t, err)

	deliver(t, handler, message)
	assert.Empty(t, logs.Decisions("saga_id", id))

	_, err = pool.Exec(context.Background(), "ALTER TABLE outbox_away RENAME TO outbox")
	require.NoError(t, err)

	deliver(t, handler, message)
	assert.Equal(t, []string{"kyc.decision success"}, logs.Decisions("saga_id", id))
}

// A command nothing can handle is told without what it carried.
func TestLogs_ACommandThatCannotBeHandled(t *testing.T) {
	t.Parallel()

	handler, _ := newHandler(t)
	saga := uuid.NewString()

	deliver(t, handler, messageOf(t, saga, &onboardingv1.VerifyCustomer{OnboardingId: "zulmira-marker-id", Name: "Zulmira Marker", Cpf: "11144477735"}))

	lines := logs.With("saga_id", saga)
	require.NotEmpty(t, lines)
	assert.Contains(t, lines[len(lines)-1]["error.cause"], "onboarding_id is not a UUID")

	assert.NotContains(t, logs.Text(), "zulmira-marker-id")
	assert.NotContains(t, logs.Text(), "11144477735")
}
