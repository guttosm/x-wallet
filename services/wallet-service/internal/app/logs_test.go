package app_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	onboardingv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/app"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/logtest"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/service"
	"github.com/guttosm/x-wallet/services/wallet-service/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

var logs *logtest.Recorder

func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)
	logs = logtest.Install()

	m.Run()
}

// noDeadLetters takes the dead letters and forgets them.
type noDeadLetters struct{}

func (noDeadLetters) Publish(context.Context, ...messaging.Message) error { return nil }

func newHandler(t *testing.T, failure service.Failure) (messaging.Handler, *gin.Engine, *pgxpool.Pool) {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
	wallets := service.NewWalletService(postgres.NewWalletRepository(), failure)

	handler, err := app.NewCommandHandler(pool, wallets, noDeadLetters{},
		retry.Policy{MaxAttempts: 2, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond, Multiplier: 2})
	require.NoError(t, err)

	admin := func(c *gin.Context) { c.Next() }

	return handler, httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(pool, wallets), admin), pool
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

func createWallet(t *testing.T, onboardingID string) messaging.Message {
	t.Helper()

	return messageOf(t, onboardingID, &onboardingv1.CreateWallet{OnboardingId: onboardingID, UserId: "user-1", Name: "Zulmira Marker", Currency: "BRL"})
}

func TestLogs_TheOpeningOfAWallet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		failure     service.Failure
		wantMessage string
		wantOutcome string
		wantReason  any
	}{
		{name: "opened", wantMessage: "wallet.opened success", wantOutcome: "success"},
		{
			name: "refused", failure: service.Failure{Marker: "marker"},
			wantMessage: "wallet.opened failure (forced_failure)", wantOutcome: "failure", wantReason: "forced_failure",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler, _, _ := newHandler(t, tt.failure)
			id := uuid.NewString()
			message := createWallet(t, id)

			deliver(t, handler, message)
			deliver(t, handler, message)

			require.Equal(t, []string{tt.wantMessage}, logs.Decisions("saga_id", id), "A duplicate logs nothing")

			line := logs.With("onboarding_id", id)[0]
			assert.Equal(t, "wallet.opened", line["evt.name"])
			assert.Equal(t, tt.wantOutcome, line["evt.outcome"])
			assert.Equal(t, tt.wantReason, line["evt.reason"])

			if tt.wantOutcome == "success" {
				assert.NoError(t, uuid.Validate(line["wallet_id"].(string)))
				assert.Equal(t, "BRL", line["currency"])

				// The saga sent the command again: another event, the wallet already open
				deliver(t, handler, createWallet(t, id))
				assert.Len(t, logs.Decisions("saga_id", id), 1)
			}

			assertClean(t)
		})
	}
}

func TestLogs_NothingForAWalletRolledBack(t *testing.T) {
	t.Parallel()

	handler, _, pool := newHandler(t, service.Failure{})
	id := uuid.NewString()

	// The answer cannot be written, after the wallet was
	_, err := pool.Exec(context.Background(), "ALTER TABLE outbox RENAME TO outbox_away")
	require.NoError(t, err)

	deliver(t, handler, createWallet(t, id))
	assert.Empty(t, logs.Decisions("saga_id", id))
}

// An operator blocks and unblocks a wallet. What they type is never logged.
func TestLogs_ABlockAndAnUnblock(t *testing.T) {
	t.Parallel()

	handler, router, pool := newHandler(t, service.Failure{})
	id := uuid.NewString()
	deliver(t, handler, createWallet(t, id))

	walletID := logs.With("onboarding_id", id)[0]["wallet_id"].(string)

	post := func(action, body string) int {
		request := httptest.NewRequest(http.MethodPost, "/admin/wallets/"+walletID+"/"+action, strings.NewReader(body))
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)

		return response.Code
	}

	block := `{"reason":"Zulmira Marker zulmira@marker.example 11144477735"}`

	// A change that is rolled back
	_, err := pool.Exec(context.Background(), "ALTER TABLE outbox RENAME TO outbox_away")
	require.NoError(t, err)
	require.Equal(t, http.StatusInternalServerError, post("block", block))
	_, err = pool.Exec(context.Background(), "ALTER TABLE outbox_away RENAME TO outbox")
	require.NoError(t, err)

	require.Equal(t, http.StatusOK, post("block", block))
	require.Equal(t, http.StatusOK, post("block", block), "Blocking twice changes nothing")
	require.Equal(t, http.StatusOK, post("unblock", ""))

	require.Equal(t, []string{"wallet.opened success", "wallet.blocked success", "wallet.unblocked success"},
		logs.Decisions("wallet_id", walletID))

	for _, line := range logs.With("wallet_id", walletID) {
		assert.Equal(t, id, line["onboarding_id"])
		assert.NotContains(t, line, "evt.reason")
	}

	assertClean(t)
}

// assertClean fails if anything the tests of the package sent about the customer was logged.
func assertClean(t *testing.T) {
	t.Helper()

	text := logs.Text()
	for _, marker := range []string{"Marker", "marker.example", "11144477735", "wal-"} {
		assert.NotContains(t, text, marker)
	}
}
