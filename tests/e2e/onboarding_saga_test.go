//go:build e2e

package e2e_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/tests/stack"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The CPFs of the scenarios: the KYC mock decides by the CPF (docs/onboarding.md#kyc).
const (
	// approvedCPF is a valid CPF the KYC approves.
	approvedCPF = "52998224725"

	// deniedCPF is a valid CPF on the deny list: it ends in 0.
	deniedCPF = "98765432100"
)

// onboard starts an onboarding for a customer of its own and waits for it to end.
func onboard(t *testing.T, name, cpf string) (stack.Onboarding, string) {
	t.Helper()

	return onboardOn(t, "", name, cpf)
}

// onboardOn is onboard on an engine: "" or "saga" for the saga engine, "temporal" for Temporal.
func onboardOn(t *testing.T, engine, name, cpf string) (stack.Onboarding, string) {
	t.Helper()

	ctx := scenario(t)
	email := "e2e-" + uuid.NewString() + "@example.com"

	id, err := wallet.Onboardings.StartOn(ctx, newKey(), stack.OnboardingRequest{Name: name, Email: email, CPF: cpf}, engine)
	require.NoError(t, err, "Failed to start the onboarding")

	onboarding, err := wallet.Onboardings.WaitFinal(ctx, id)
	require.NoError(t, err, "The onboarding did not end")

	return onboarding, email
}

// waitForAccount waits for the ledger to open the account of a new wallet. It does so on an event of
// the wallet, which may come after the onboarding ended.
func waitForAccount(ctx context.Context, t *testing.T, accountID string) {
	t.Helper()

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, err := wallet.Ledger.Balance(ctx, accountID)
		assert.NoError(c, err)
	}, 30*time.Second, 200*time.Millisecond, "The ledger did not open the account")
}

// actions lists what happened to an onboarding, step and action, oldest first.
func actions(onboarding stack.Onboarding) []string {
	result := make([]string, 0, len(onboarding.History))
	for _, entry := range onboarding.History {
		result = append(result, entry.Step+" "+entry.Action)
	}

	return result
}

// TestOnboardingCompletes is the happy path: the login, the wallet and its empty ledger account
// exist, the account takes money, and the customer is welcomed by e-mail.
func TestOnboardingCompletes(t *testing.T) {
	t.Parallel()

	ctx := scenario(t)
	onboarding, email := onboard(t, "Maria E2E", approvedCPF)

	require.Equal(t, stack.OnboardingCompleted, onboarding.Status, "history: %v", actions(onboarding))
	assert.NotEmpty(t, onboarding.UserID)
	assert.NotEmpty(t, onboarding.WalletID)
	require.NotEmpty(t, onboarding.AccountID)
	assert.Contains(t, actions(onboarding), "WALLET SUCCEEDED")

	waitForAccount(ctx, t, onboarding.AccountID)
	assert.Zero(t, balance(ctx, t, onboarding.AccountID), "A new wallet starts empty")

	const amount int64 = 500

	in := transfer(ctx, t, counterparty, onboarding.AccountID, amount)
	assert.Equal(t, stack.StatusCompleted, in.Status)
	assert.Equal(t, amount, balance(ctx, t, onboarding.AccountID))

	// Given back, for the books of the counterparty
	out := transfer(ctx, t, onboarding.AccountID, counterparty, amount)
	assert.Equal(t, stack.StatusCompleted, out.Status)

	emails, err := wallet.EmailsTo(ctx, email, 3)
	require.NoError(t, err, "The customer must be welcomed and told of both transfers")
	assert.Len(t, emails, 3)
}

// TestKYCRejectsOnboarding: a CPF on the deny list ends the onboarding REJECTED at its first step,
// with nothing to undo and nothing created.
func TestKYCRejectsOnboarding(t *testing.T) {
	t.Parallel()

	onboarding, _ := onboard(t, "Denied E2E", deniedCPF)

	assert.Equal(t, stack.OnboardingRejected, onboarding.Status, "history: %v", actions(onboarding))
	assert.Equal(t, "KYC", onboarding.FailedStep)
	assert.NotEmpty(t, onboarding.FailureReason)
	assert.Empty(t, onboarding.UserID, "No login is created for a rejected customer")
	assert.Empty(t, onboarding.WalletID)
	assert.NotContains(t, actions(onboarding), "IDENTITY COMMAND_SENT")
}

// TestWalletFailureCompensatesOnboarding: a wallet refused on purpose fails the
// onboarding at WALLET, after the login was created, so the login is undone.
func TestWalletFailureCompensatesOnboarding(t *testing.T) {
	t.Parallel()

	onboarding, _ := onboard(t, "wallet-failure E2E", approvedCPF)

	assert.Equal(t, stack.OnboardingFailed, onboarding.Status, "history: %v", actions(onboarding))
	assert.Equal(t, "WALLET", onboarding.FailedStep)
	assert.NotEmpty(t, onboarding.UserID, "The login existed before the wallet failed")
	assert.Empty(t, onboarding.WalletID)
	assert.Contains(t, actions(onboarding), "IDENTITY COMPENSATED", "The login must be undone")
}

// The same onboarding run by Temporal ends as the saga engine ends it, on each path, with
// the same services answering.
func TestTemporalOnboarding(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		customer       string
		cpf            string
		wantStatus     string
		wantFailedStep string
		wantActions    []string
	}{
		{
			name: "completes", customer: "Maria Temporal", cpf: approvedCPF,
			wantStatus: stack.OnboardingCompleted, wantActions: []string{"WALLET SUCCEEDED", "NOTIFY COMMAND_SENT"},
		},
		{
			name: "is rejected by KYC", customer: "Denied Temporal", cpf: deniedCPF,
			wantStatus: stack.OnboardingRejected, wantFailedStep: "KYC", wantActions: []string{"KYC FAILED"},
		},
		{
			name: "undoes the login when the wallet fails", customer: "wallet-failure Temporal", cpf: approvedCPF,
			wantStatus: stack.OnboardingFailed, wantFailedStep: "WALLET", wantActions: []string{"WALLET FAILED", "IDENTITY COMPENSATED"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			onboarding, _ := onboardOn(t, "temporal", tt.customer, tt.cpf)

			assert.Equal(t, "temporal", onboarding.Engine)
			assert.Equal(t, tt.wantStatus, onboarding.Status, "history: %v", actions(onboarding))
			assert.Equal(t, tt.wantFailedStep, onboarding.FailedStep)

			for _, action := range tt.wantActions {
				assert.Contains(t, actions(onboarding), action)
			}
		})
	}
}
