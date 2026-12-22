package temporal_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/onboarding-service/internal/temporal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
)

const stepTimeout = 30 * time.Second

// world records what the workflow sent and answers each command as a script says.
type world struct {
	mu      sync.Mutex
	sent    []string
	endings []temporal.Ending
}

func (w *world) types() []string {
	w.mu.Lock()
	defer w.mu.Unlock()

	return append([]string(nil), w.sent...)
}

// reply is how the world answers a command: the answers, in order, or nothing at all.
type reply func(command temporal.Command, attempt int) []temporal.Answer

// answerIDs makes every answer an event of its own, as the services publish them.
var answerIDs atomic.Int64

func answer(kind string) temporal.Answer {
	id := fmt.Sprintf("%s-%d", kind, answerIDs.Add(1))
	return temporal.Answer{EventID: id, Type: kind, UserID: "user-1", WalletID: "wallet-1", AccountID: "wal-wallet-1"}
}

// happy answers every command with its success.
func happy(command temporal.Command, _ int) []temporal.Answer {
	switch command.Type {
	case temporal.VerifyCustomer:
		return []temporal.Answer{answer(temporal.CustomerVerified)}
	case temporal.ProvisionIdentity:
		return []temporal.Answer{answer(temporal.IdentityProvisioned)}
	case temporal.CreateWallet:
		return []temporal.Answer{answer(temporal.WalletCreated)}
	case temporal.DeprovisionIdentity:
		return []temporal.Answer{answer(temporal.IdentityDeprovisioned)}
	}

	return nil
}

// run executes the workflow against a world that answers with reply.
func run(t *testing.T, script reply) (temporal.State, *world) {
	t.Helper()

	var suite testsuite.WorkflowTestSuite

	env := suite.NewTestWorkflowEnvironment()
	// Workflow time is simulated; this bounds the wall clock, which a loaded machine stretches
	env.SetTestTimeout(time.Minute)
	env.RegisterWorkflow(temporal.Onboarding)

	acts := &temporal.Activities{}
	env.RegisterActivity(acts)

	w := &world{}
	attempts := map[string]int{}

	env.OnActivity(acts.Send, mock.Anything, mock.Anything).Return(func(_ context.Context, command temporal.Command) error {
		w.mu.Lock()
		w.sent = append(w.sent, command.Type)
		attempts[command.Type]++
		attempt := attempts[command.Type]
		w.mu.Unlock()

		for i, a := range script(command, attempt) {
			env.RegisterDelayedCallback(func() { env.SignalWorkflow(temporal.SignalAnswer, a) }, time.Duration(i+1)*time.Second)
		}

		return nil
	})

	env.OnActivity(acts.Finish, mock.Anything, mock.Anything).Return(func(_ context.Context, ending temporal.Ending) error {
		w.mu.Lock()
		w.endings = append(w.endings, ending)
		w.mu.Unlock()

		return nil
	})

	env.ExecuteWorkflow(temporal.Onboarding, temporal.Input{
		OnboardingID: "onb-1", Name: "Maria", Email: "maria@example.com", CPF: "52998224725", Currency: "BRL",
		StepTimeout: stepTimeout, MaxAttempts: 3, StartedAt: time.Now(),
	})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var state temporal.State
	require.NoError(t, env.GetWorkflowResult(&state))
	require.Len(t, w.endings, 1, "Every onboarding ends once")

	return state, w
}

func TestOnboarding_Completes(t *testing.T) {
	t.Parallel()

	state, w := run(t, happy)

	assert.Equal(t, temporal.StatusCompleted, state.Status)
	assert.Equal(t, []string{temporal.VerifyCustomer, temporal.ProvisionIdentity, temporal.CreateWallet, temporal.OnboardingCompleted}, w.types())
	assert.Equal(t, "user-1", state.UserID)
	assert.Equal(t, "wal-wallet-1", state.AccountID)
	assert.False(t, w.endings[0].Compensated)
}

func TestOnboarding_RejectedByKYC(t *testing.T) {
	t.Parallel()

	state, w := run(t, func(command temporal.Command, attempt int) []temporal.Answer {
		if command.Type == temporal.VerifyCustomer {
			rejected := answer(temporal.CustomerRejected)
			rejected.Reason = "CPF on the deny list"

			return []temporal.Answer{rejected}
		}

		return happy(command, attempt)
	})

	assert.Equal(t, temporal.StatusRejected, state.Status)
	assert.Equal(t, temporal.StepKYC, state.FailedStep)
	assert.Equal(t, "CPF on the deny list", state.FailureReason)
	assert.Equal(t, []string{temporal.VerifyCustomer, temporal.OnboardingRejected}, w.types(), "Nothing to undo")
}

func TestOnboarding_WalletFailureUndoesTheIdentity(t *testing.T) {
	t.Parallel()

	state, w := run(t, func(command temporal.Command, attempt int) []temporal.Answer {
		if command.Type == temporal.CreateWallet {
			return []temporal.Answer{answer(temporal.WalletCreationFailed)}
		}

		return happy(command, attempt)
	})

	assert.Equal(t, temporal.StatusFailed, state.Status)
	assert.Equal(t, temporal.StepWallet, state.FailedStep)
	assert.Equal(t, []string{
		temporal.VerifyCustomer, temporal.ProvisionIdentity, temporal.CreateWallet, temporal.DeprovisionIdentity, temporal.OnboardingFailed,
	}, w.types())
	assert.True(t, w.endings[0].Compensated)
}

func TestOnboarding_IdentityRefusedHasNothingToUndo(t *testing.T) {
	t.Parallel()

	state, w := run(t, func(command temporal.Command, attempt int) []temporal.Answer {
		if command.Type == temporal.ProvisionIdentity {
			return []temporal.Answer{answer(temporal.IdentityProvisionFailed)}
		}

		return happy(command, attempt)
	})

	assert.Equal(t, temporal.StatusFailed, state.Status)
	assert.Equal(t, []string{temporal.VerifyCustomer, temporal.ProvisionIdentity, temporal.OnboardingFailed}, w.types())
	assert.False(t, w.endings[0].Compensated)
}

// Deadlines on Temporal: a silent step gets its command again, then fails, and the identity it
// may have created is undone.
func TestOnboarding_SilentIdentityIsResentThenUndone(t *testing.T) {
	t.Parallel()

	state, w := run(t, func(command temporal.Command, attempt int) []temporal.Answer {
		if command.Type == temporal.ProvisionIdentity {
			return nil
		}

		return happy(command, attempt)
	})

	assert.Equal(t, temporal.StatusFailed, state.Status)
	assert.Equal(t, "timed out", state.FailureReason)
	assert.Equal(t, []string{
		temporal.VerifyCustomer,
		temporal.ProvisionIdentity, temporal.ProvisionIdentity, temporal.ProvisionIdentity,
		temporal.DeprovisionIdentity, temporal.OnboardingFailed,
	}, w.types())
}

// A step answered late is still taken: the resend made no difference to the outcome.
func TestOnboarding_LateAnswerAfterAResend(t *testing.T) {
	t.Parallel()

	state, w := run(t, func(command temporal.Command, attempt int) []temporal.Answer {
		if command.Type == temporal.VerifyCustomer && attempt == 1 {
			return nil
		}

		return happy(command, attempt)
	})

	assert.Equal(t, temporal.StatusCompleted, state.Status)
	assert.Equal(t, []string{temporal.VerifyCustomer, temporal.VerifyCustomer, temporal.ProvisionIdentity, temporal.CreateWallet, temporal.OnboardingCompleted}, w.types())
}

// Duplicates and answers no step waits for change nothing.
func TestOnboarding_IgnoresDuplicatesAndStrayAnswers(t *testing.T) {
	t.Parallel()

	state, w := run(t, func(command temporal.Command, attempt int) []temporal.Answer {
		if command.Type == temporal.VerifyCustomer {
			verified := answer(temporal.CustomerVerified)
			// A stray answer, then the same answer twice
			stray := answer(temporal.WalletCreated)

			return []temporal.Answer{stray, verified, verified}
		}

		if command.Type == temporal.ProvisionIdentity {
			// The duplicate CustomerVerified arrives while IDENTITY waits: ignored
			return []temporal.Answer{answer(temporal.CustomerVerified), answer(temporal.IdentityProvisioned)}
		}

		return happy(command, attempt)
	})

	assert.Equal(t, temporal.StatusCompleted, state.Status)
	assert.Equal(t, []string{temporal.VerifyCustomer, temporal.ProvisionIdentity, temporal.CreateWallet, temporal.OnboardingCompleted}, w.types())
}
