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
	identityv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/identity/v1"
	kycv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/kyc/v1"
	walletv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/wallet/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/idempotency"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/saga"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/app"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/logtest"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/service"
	"github.com/guttosm/x-wallet/services/onboarding-service/migrations"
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

// customer is an onboarding of a customer whose data must never be logged.
type customer struct {
	t       *testing.T
	pool    *pgxpool.Pool
	service service.OnboardingService
	router  *gin.Engine
	handle  messaging.Handler
	id      string
}

// signUp starts an onboarding through the API, on the saga engine.
func signUp(t *testing.T, timeout time.Duration, maxAttempts int) *customer {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
	engine, err := saga.NewEngine(service.Definition(timeout, maxAttempts))
	require.NoError(t, err)

	onboardings := service.NewOnboardingService(pool, engine)
	handle, err := app.NewStepHandler(pool, onboardings, &deadLetters{},
		retry.Policy{MaxAttempts: 2, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond, Multiplier: 2})
	require.NoError(t, err)

	c := &customer{t: t, pool: pool, service: onboardings, handle: handle}
	c.router = httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(onboardings),
		httpapi.Idempotent(pool), func(c *gin.Context) { c.Next() })

	response := c.post("/onboardings", "start", `{"name":"Zulmira Marker","email":"zulmira@marker.example","cpf":"111.444.777-35"}`)
	require.Equal(t, http.StatusAccepted, response.Code, response.Body.String())

	var body struct {
		ID string `json:"onboarding_id"`
	}
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
	c.id = body.ID

	return c
}

func (c *customer) post(path, key, body string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(idempotency.KeyHeader, key)

	response := httptest.NewRecorder()
	c.router.ServeHTTP(response, request)

	return response
}

// answer delivers the answer of a step twice, as the subscriber does, with the lines that end it.
func (c *customer) answer(aggregate string, payload proto.Message) {
	c.t.Helper()

	envelope, err := events.New(events.Metadata{AggregateID: c.id, CorrelationID: "req-1", SagaID: c.id}, payload)
	require.NoError(c.t, err)

	value, err := json.Marshal(envelope)
	require.NoError(c.t, err)

	message := messaging.Message{Topic: events.Topic(aggregate), Key: c.id, Value: value}

	for range 2 {
		delivery := messaging.NewDelivery(message.Topic, 0, 0, service.ConsumerName, "", "")
		err := c.handle(messaging.WithDelivery(context.Background(), delivery), message)
		delivery.Log(context.Background(), time.Millisecond, err)
		require.NoError(c.t, err)
	}
}

func (c *customer) verified() {
	c.answer(events.AggregateKYC, &kycv1.CustomerVerified{OnboardingId: c.id})
}

func (c *customer) provisioned() {
	c.answer(events.AggregateIdentity, &identityv1.IdentityProvisioned{OnboardingId: c.id, UserId: "u-1"})
}

func (c *customer) deprovisioned() {
	c.answer(events.AggregateIdentity, &identityv1.IdentityDeprovisioned{OnboardingId: c.id, UserId: "u-1"})
}

// The line that ends an onboarding explains it alone, under the same saga_id as the ones of the
// services that decided.
func TestLogs_TheEndOfAnOnboarding(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		steps func(c *customer)
		want  string
		// The saga.step lines, in order: step, action and reason
		wantSteps []string
		// The fields besides the ids of the onboarding
		wantStep, wantReason, wantUser, wantWallet any
	}{
		{
			name: "completed",
			steps: func(c *customer) {
				c.verified()
				c.provisioned()
				c.answer(events.AggregateWallet, &walletv1.WalletCreated{OnboardingId: c.id, WalletId: "w-1", AccountId: "wal-marker", UserId: "u-1", Currency: "BRL"})
			},
			wantSteps: []string{"kyc succeeded", "identity succeeded", "wallet succeeded", "notify succeeded"},
			want:      "onboarding.completed success", wantUser: "u-1", wantWallet: "w-1",
		},
		{
			name: "rejected by KYC",
			steps: func(c *customer) {
				c.answer(events.AggregateKYC, &kycv1.CustomerRejected{OnboardingId: c.id, Reason: "CPF on the deny list"})
			},
			wantSteps: []string{"kyc failed deny_list"},
			want:      "onboarding.rejected failure (deny_list)", wantStep: "kyc", wantReason: "deny_list",
		},
		{
			name: "refused by the identity provider",
			steps: func(c *customer) {
				c.verified()
				c.answer(events.AggregateIdentity, &identityv1.IdentityProvisionFailed{OnboardingId: c.id, Reason: "e-mail already registered"})
			},
			wantSteps: []string{"kyc succeeded", "identity failed email_taken"},
			want:      "onboarding.failed failure (email_taken)", wantStep: "identity", wantReason: "email_taken",
		},
		{
			name: "undone because the wallet failed",
			steps: func(c *customer) {
				c.verified()
				c.provisioned()
				c.answer(events.AggregateWallet, &walletv1.WalletCreationFailed{OnboardingId: c.id, Reason: "wallet creation failed on purpose"})
				c.deprovisioned()
			},
			wantSteps: []string{"kyc succeeded", "identity succeeded", "wallet failed forced_failure", "identity compensated"},
			want:      "onboarding.failed failure (forced_failure)", wantStep: "wallet", wantReason: "forced_failure", wantUser: "u-1",
		},
		{
			name: "cancelled by an operator",
			steps: func(c *customer) {
				response := c.post("/admin/onboardings/"+c.id+"/cancel", "cancel", `{"reason":"Zulmira Marker asked, zulmira@marker.example"}`)
				require.Equal(c.t, http.StatusOK, response.Code, response.Body.String())
			},
			wantSteps: []string{"kyc cancelled cancelled"},
			want:      "onboarding.failed failure (cancelled)", wantStep: "kyc", wantReason: "cancelled",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := signUp(t, time.Minute, 3)
			tt.steps(c)

			var (
				ends  []map[string]any
				steps []string
			)

			for _, line := range logs.With("saga_id", c.id) {
				if name, _ := line["evt.name"].(string); strings.HasPrefix(name, "onboarding.") {
					ends = append(ends, line)
				} else if name == "saga.step" {
					step := []string{line["step"].(string), line["action"].(string)}
					if reason, ok := line["evt.reason"].(string); ok {
						step = append(step, reason)
					}

					steps = append(steps, strings.Join(step, " "))
				}
			}

			assert.Equal(t, tt.wantSteps, steps, "Each step has one line, however many times its answer is delivered")
			require.Len(t, ends, 1, "An onboarding ends once, however many times an answer is delivered")
			assert.Equal(t, tt.want, ends[0]["msg"])
			assert.Equal(t, c.id, ends[0]["onboarding_id"])
			assert.Equal(t, tt.wantStep, ends[0]["step"])
			assert.Equal(t, tt.wantReason, ends[0]["evt.reason"])
			assert.Equal(t, tt.wantUser, ends[0]["usr.id"])
			assert.Equal(t, tt.wantWallet, ends[0]["wallet_id"])

			assertClean(t)
		})
	}
}

func TestLogs_AnOnboardingThatNobodyAnswers(t *testing.T) {
	t.Parallel()

	c := signUp(t, time.Millisecond, 1)

	require.Eventually(t, func() bool {
		expired, err := c.service.Expire(context.Background())
		return err == nil && expired == 1
	}, 10*time.Second, 5*time.Millisecond)

	assert.Contains(t, logs.Decisions("saga_id", c.id), "onboarding.failed failure (step_timeout)")

	assertClean(t)
}

func TestLogs_NothingForAnEndRolledBack(t *testing.T) {
	t.Parallel()

	c := signUp(t, time.Minute, 3)

	// The final event cannot be written, after the saga ended
	_, err := c.pool.Exec(context.Background(), "ALTER TABLE outbox RENAME TO outbox_away")
	require.NoError(t, err)

	c.answer(events.AggregateKYC, &kycv1.CustomerRejected{OnboardingId: c.id, Reason: "invalid CPF"})
	assert.Empty(t, logs.Decisions("saga_id", c.id))
}

// assertClean fails if anything the tests of the package sent about the customer was logged.
func assertClean(t *testing.T) {
	t.Helper()

	text := logs.Text()
	for _, marker := range []string{"Zulmira", "Marker", "marker.example", "111.444.777-35", "11144477735", "wal-"} {
		assert.NotContains(t, text, marker)
	}
}
