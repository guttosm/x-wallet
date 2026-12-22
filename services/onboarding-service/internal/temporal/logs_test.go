package temporal_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/logtest"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/temporal"
	"github.com/guttosm/x-wallet/services/onboarding-service/migrations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/mocks"
	"go.temporal.io/sdk/testsuite"
)

var logs *logtest.Recorder

func TestMain(m *testing.M) {
	logs = logtest.Install()

	m.Run()
}

// answerWith answers a command with a failure and its reason, and the others with their success.
func answerWith(command, failure, reason string) reply {
	return func(c temporal.Command, attempt int) []temporal.Answer {
		if c.Type != command {
			return happy(c, attempt)
		}

		if failure == "" {
			return nil
		}

		refused := answer(failure)
		refused.Reason = reason

		return []temporal.Answer{refused}
	}
}

// runOnDatabase executes the workflow with its real activities, each one run twice, as Temporal does
// when the end of an activity did not reach it.
func runOnDatabase(t *testing.T, script reply) (onboardingID string) {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
	id := uuid.NewString()

	_, err := pool.Exec(context.Background(), "INSERT INTO temporal_onboardings (onboarding_id, created_at) VALUES ($1, now())", id)
	require.NoError(t, err)

	var suite testsuite.WorkflowTestSuite

	env := suite.NewTestWorkflowEnvironment()
	env.SetTestTimeout(time.Minute)
	env.RegisterWorkflow(temporal.Onboarding)

	acts := &temporal.Activities{Pool: pool}
	env.RegisterActivity(acts)

	attempts := map[string]int{}

	env.OnActivity(acts.Send, mock.Anything, mock.Anything).Return(func(ctx context.Context, command temporal.Command) error {
		if err := errors.Join(acts.Send(ctx, command), acts.Send(ctx, command)); err != nil {
			return err
		}

		attempts[command.Type]++

		for i, a := range script(command, attempts[command.Type]) {
			env.RegisterDelayedCallback(func() { env.SignalWorkflow(temporal.SignalAnswer, a) }, time.Duration(i+1)*time.Second)
		}

		return nil
	})
	env.OnActivity(acts.Finish, mock.Anything, mock.Anything).Return(func(ctx context.Context, ending temporal.Ending) error {
		return errors.Join(acts.Finish(ctx, ending), acts.Finish(ctx, ending))
	})

	env.ExecuteWorkflow(temporal.Onboarding, temporal.Input{
		OnboardingID: id, Name: "Zulmira Marker", Email: "zulmira@marker.example", CPF: "11144477735", Currency: "BRL",
		CorrelationID: "req-" + id, StepTimeout: stepTimeout, MaxAttempts: 2, StartedAt: time.Now(),
	})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	return id
}

func TestLogs_TheStepsAndTheEnd(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		script reply
		want   []string
	}{
		{
			name: "completed", script: happy,
			want: []string{
				"kyc succeeded: saga.step success", "identity succeeded: saga.step success", "wallet succeeded: saga.step success",
				"notify succeeded: saga.step success", "onboarding.completed success",
			},
		},
		{
			name: "rejected by KYC", script: answerWith(temporal.VerifyCustomer, temporal.CustomerRejected, "invalid CPF"),
			want: []string{"kyc failed: saga.step failure (invalid_cpf)", "kyc: onboarding.rejected failure (invalid_cpf)"},
		},
		{
			name: "undone because the wallet failed", script: answerWith(temporal.CreateWallet, temporal.WalletCreationFailed, "wallet creation failed on purpose"),
			want: []string{
				"kyc succeeded: saga.step success", "identity succeeded: saga.step success", "wallet failed: saga.step failure (forced_failure)",
				"identity compensated: saga.step success", "wallet: onboarding.failed failure (forced_failure)",
			},
		},
		{
			name: "a step that never answers", script: answerWith(temporal.ProvisionIdentity, "", ""),
			want: []string{
				"kyc succeeded: saga.step success", "identity timed_out: saga.step failure (step_timeout)",
				"identity compensated: saga.step success", "identity: onboarding.failed failure (step_timeout)",
			},
		},
		{
			name: "a reason that is not a code", script: answerWith(temporal.CreateWallet, temporal.WalletCreationFailed, "Zulmira Marker is not welcome"),
			want: []string{
				"kyc succeeded: saga.step success", "identity succeeded: saga.step success", "wallet failed: saga.step failure (unlisted)",
				"identity compensated: saga.step success", "wallet: onboarding.failed failure (unlisted)",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			id := runOnDatabase(t, tt.script)

			var got []string

			for _, line := range logs.With("saga_id", id) {
				if line["evt.name"] == nil {
					continue
				}

				assert.Equal(t, id, line["onboarding_id"])
				assert.Equal(t, "req-"+id, line["correlation_id"])

				prefix := ""
				if step, ok := line["step"].(string); ok {
					prefix = step
				}

				if action, ok := line["action"].(string); ok {
					prefix += " " + action
				}

				if prefix != "" {
					prefix += ": "
				}

				got = append(got, prefix+line["msg"].(string))
			}

			assert.Equal(t, tt.want, got, "Every activity ran twice, and each line was written once")

			for _, marker := range []string{"Zulmira", "Marker", "marker.example", "11144477735", "wal-"} {
				assert.NotContains(t, logs.Text(), marker)
			}
		})
	}
}

// The workflow runs again on every replay, so its code writes no decision: with activities that do
// nothing, there is no line at all.
func TestLogs_TheWorkflowItselfDecidesInSilence(t *testing.T) {
	t.Parallel()

	state, _ := run(t, happy)

	assert.Equal(t, temporal.StatusCompleted, state.Status)
	assert.Empty(t, logs.Decisions("onboarding_id", "onb-1"), "run uses the onboarding onb-1, in every test of the package")
}

func TestEngine_LogsTheCallsThatFail(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		err      error
		wantKind string
	}{
		{name: "unavailable", err: serviceerror.NewUnavailable("connection refused"), wantKind: "unavailable"},
		{name: "timeout", err: serviceerror.NewDeadlineExceeded("too slow"), wantKind: "timeout"},
		{name: "timeout of the context", err: context.DeadlineExceeded, wantKind: "timeout"},
		{name: "refused", err: serviceerror.NewInvalidArgument("bad input"), wantKind: "refused"},
		{name: "internal", err: serviceerror.NewInternal("broken"), wantKind: "internal"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := mocks.NewClient(t)
			client.On("ExecuteWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, tt.err).Once()
			client.On("SignalWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(tt.err).Once()
			client.On("QueryWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, tt.err).Once()

			engine := temporal.NewEngine(client, time.Second, 1)
			id := uuid.NewString()
			ctx := logger.WithSagaID(context.Background(), id)

			require.ErrorIs(t, engine.Start(ctx, temporal.Input{OnboardingID: id, Name: "Zulmira Marker"}), tt.err)
			require.ErrorIs(t, engine.Signal(ctx, id, temporal.Answer{}), tt.err)
			_, err := engine.State(ctx, id)
			require.ErrorIs(t, err, tt.err)

			var got []any

			for _, line := range logs.With("onboarding_id", id) {
				assert.Equal(t, "temporal", line["dependency.name"])
				assert.Equal(t, tt.wantKind, line["error.kind"])

				got = append(got, line["dependency.operation"])
			}

			assert.Equal(t, []any{"start_workflow", "signal_workflow", "query_workflow"}, got)
			assert.NotContains(t, logs.Text(), "Zulmira")
		})
	}
}

// A workflow that started already, or one that ended, is an answer and not a failure.
func TestEngine_ExpectedAnswersAreNotLogged(t *testing.T) {
	t.Parallel()

	client := mocks.NewClient(t)
	client.On("ExecuteWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(nil, serviceerror.NewWorkflowExecutionAlreadyStarted("started", "", "")).Once()
	client.On("SignalWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(serviceerror.NewNotFound("ended")).Once()

	engine := temporal.NewEngine(client, time.Second, 1)
	id := uuid.NewString()

	require.NoError(t, engine.Start(context.Background(), temporal.Input{OnboardingID: id}))
	require.NoError(t, engine.Signal(context.Background(), id, temporal.Answer{}))
	assert.Empty(t, logs.With("onboarding_id", id))
}
