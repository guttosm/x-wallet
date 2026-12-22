// Package decisions writes the lines that say what an onboarding decided, the same ones whichever
// engine runs it: the saga engine of pkg/saga or Temporal.
package decisions

import (
	"context"
	"log/slog"
	"strings"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/saga"
)

// The fields of these lines that pkg/logger does not name.
const (
	// StepKey is the step of the onboarding, in lower case, e.g. kyc.
	StepKey = "step"
	// ActionKey is what happened to the step, e.g. compensated.
	ActionKey = "action"
)

// The reasons that are not decided by a step.
const (
	// ReasonStepTimeout is for a step that did not answer, however many times it was asked.
	ReasonStepTimeout = "step_timeout"
	// ReasonCancelled is for an onboarding an operator cancelled.
	ReasonCancelled = "cancelled"
	// ReasonUnlisted is for a reason that has no code here. Its text is never logged.
	ReasonUnlisted = "unlisted"
)

// codes are the codes of the reasons the steps give in their events. The code is the one the
// service that decided writes in its own line, so one query finds both.
var codes = map[string]string{
	"invalid CPF":                       "invalid_cpf",
	"CPF on the deny list":              "deny_list",
	"e-mail already registered":         "email_taken",
	"wallet creation failed on purpose": "forced_failure",
	"timed out":                         ReasonStepTimeout,
}

// Code returns the code of the reason an onboarding failed for.
//
// A text that is not known gives ReasonUnlisted, since it may be something a person typed.
func Code(reason string) string {
	if code, ok := codes[reason]; ok {
		return code
	}

	switch {
	case strings.HasPrefix(reason, "cancelled"):
		return ReasonCancelled
	case strings.HasPrefix(reason, "step ") && strings.Contains(reason, " did not answer"):
		return ReasonStepTimeout
	}

	return ReasonUnlisted
}

// Step writes the saga.step line of a step that ended: it succeeded, failed, timed out, was undone
// or was cancelled. Sending a command writes none, since the published message has its line.
//
//   - ctx: the one of the transaction that records the step. See logger.Decision.
//   - action: one of the Action constants of pkg/saga.
//   - reason: why it failed, as the event says it. Only its Code is logged.
func Step(ctx context.Context, onboardingID, step, action, reason string) {
	outcome, code := logger.Success, ""

	switch action {
	case saga.ActionSucceeded, saga.ActionCompensated:
	case saga.ActionFailed:
		outcome, code = logger.Failure, Code(reason)
	case saga.ActionTimedOut:
		outcome, code = logger.Failure, ReasonStepTimeout
	case saga.ActionCancelled:
		outcome, code = logger.Failure, ReasonCancelled
	default:
		return
	}

	logger.Decision(logger.WithSagaID(ctx, onboardingID), "saga.step", outcome, code,
		slog.String(logger.OnboardingIDKey, onboardingID),
		slog.String(StepKey, strings.ToLower(step)),
		slog.String(ActionKey, strings.ToLower(action)))
}

// Ending is how an onboarding ended.
type Ending struct {
	// The onboarding, which is its saga too.
	OnboardingID string
	// COMPLETED, REJECTED or FAILED.
	Status saga.Status
	// The step that failed. Empty when it completed.
	FailedStep string
	// Why, as the event says it. Only its Code is logged.
	Reason string
	// The login, when one was created.
	UserID string
	// The wallet, when one was opened.
	WalletID string
}

// Ended writes the onboarding.completed, onboarding.rejected or onboarding.failed line.
//
//   - ctx: the one of the transaction that records the end. See logger.Decision.
func Ended(ctx context.Context, ending Ending) {
	name, outcome, code := "", logger.Failure, Code(ending.Reason)

	switch ending.Status {
	case saga.Completed:
		name, outcome, code = "onboarding.completed", logger.Success, ""
	case saga.Rejected:
		name = "onboarding.rejected"
	case saga.Failed:
		name = "onboarding.failed"
	case saga.Running, saga.Compensating:
		return
	}

	attrs := []slog.Attr{slog.String(logger.OnboardingIDKey, ending.OnboardingID)}

	for _, attr := range []slog.Attr{
		slog.String(StepKey, strings.ToLower(ending.FailedStep)),
		slog.String(logger.UserIDKey, ending.UserID),
		slog.String(logger.WalletIDKey, ending.WalletID),
	} {
		if attr.Value.String() != "" {
			attrs = append(attrs, attr)
		}
	}

	// An operator cancels in a request, whose context does not name the saga
	logger.Decision(logger.WithSagaID(ctx, ending.OnboardingID), name, outcome, code, attrs...)
}
