package decisions_test

import (
	"context"
	"testing"

	"github.com/guttosm/x-wallet/pkg/aftercommit"
	"github.com/guttosm/x-wallet/pkg/saga"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/decisions"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/logtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var logs *logtest.Recorder

func TestMain(m *testing.M) {
	logs = logtest.Install()

	m.Run()
}

func TestCode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		reason string
		want   string
	}{
		{reason: "invalid CPF", want: "invalid_cpf"},
		{reason: "CPF on the deny list", want: "deny_list"},
		{reason: "e-mail already registered", want: "email_taken"},
		{reason: "wallet creation failed on purpose", want: "forced_failure"},
		{reason: "timed out", want: "step_timeout"},
		{reason: "step WALLET did not answer after 3 attempts", want: "step_timeout"},
		{reason: "cancelled: Zulmira Marker asked", want: "cancelled"},
		{reason: "Zulmira Marker", want: "unlisted"},
		{reason: "", want: "unlisted"},
	}

	for _, tt := range tests {
		t.Run(tt.reason, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, decisions.Code(tt.reason))
		})
	}
}

func TestStep(t *testing.T) {
	t.Parallel()

	tests := []struct {
		action string
		reason string
		want   []string
	}{
		{action: saga.ActionSucceeded, want: []string{"saga.step success"}},
		{action: saga.ActionCompensated, want: []string{"saga.step success"}},
		{action: saga.ActionFailed, reason: "CPF on the deny list", want: []string{"saga.step failure (deny_list)"}},
		{action: saga.ActionTimedOut, reason: "whatever", want: []string{"saga.step failure (step_timeout)"}},
		{action: saga.ActionCancelled, reason: "Zulmira Marker", want: []string{"saga.step failure (cancelled)"}},
		{action: saga.ActionCommandSent},
		{action: saga.ActionFinished},
	}

	for _, tt := range tests {
		t.Run(tt.action, func(t *testing.T) {
			t.Parallel()

			decisions.Step(context.Background(), t.Name(), "KYC", tt.action, tt.reason)

			require.Equal(t, tt.want, logs.Decisions("saga_id", t.Name()))

			for _, line := range logs.With("saga_id", t.Name()) {
				assert.Equal(t, "saga.step", line["evt.name"])
				assert.Equal(t, "kyc", line["step"])
				assert.Equal(t, t.Name(), line["onboarding_id"])
			}

			assert.NotContains(t, logs.Text(), "Zulmira")
		})
	}
}

func TestEnded(t *testing.T) {
	t.Parallel()

	tests := []struct {
		status saga.Status
		want   []string
	}{
		{status: saga.Completed, want: []string{"onboarding.completed success"}},
		{status: saga.Rejected, want: []string{"onboarding.rejected failure (deny_list)"}},
		{status: saga.Failed, want: []string{"onboarding.failed failure (deny_list)"}},
		{status: saga.Running},
		{status: saga.Compensating},
	}

	for _, tt := range tests {
		t.Run(string(tt.status), func(t *testing.T) {
			t.Parallel()

			// Nothing is written before the commit
			ctx, commit := aftercommit.With(context.Background())
			decisions.Ended(ctx, decisions.Ending{OnboardingID: t.Name(), Status: tt.status, FailedStep: "KYC", Reason: "CPF on the deny list"})
			assert.Empty(t, logs.With("saga_id", t.Name()))

			commit(ctx)
			assert.Equal(t, tt.want, logs.Decisions("onboarding_id", t.Name()))
		})
	}
}
