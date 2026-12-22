package temporal

import (
	"context"
	"fmt"

	"github.com/guttosm/x-wallet/pkg/aftercommit"
	onboardingv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/saga"
	"github.com/guttosm/x-wallet/pkg/sagametrics"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/decisions"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"
)

// Activities are what the workflow asks of the service: write events to its outbox and record
// how an onboarding ended. They run in the worker of the onboarding-service.
type Activities struct {
	Pool *pgxpool.Pool
}

// Send writes an event of the onboarding to the outbox, once.
//
//   - An activity is retried after a failure, even one that came after its commit. The activity is
//     recorded (temporal_sent_commands, by workflow run and activity id) in the transaction of the
//     outbox, so a retry finds it and writes nothing: a command or an OnboardingCompleted is
//     published once, and the customer is not welcomed twice.
//   - The steps that ended before the command are logged once the transaction commits, so a retry
//     does not log them again.
//   - A command of a type the workflow does not know is a non-retryable error.
func (a *Activities) Send(ctx context.Context, command Command) error {
	message, err := messageOf(command)
	if err != nil {
		return temporal.NewNonRetryableApplicationError(err.Error(), "UnknownCommand", err)
	}

	ctx = flowContext(ctx, command.OnboardingID, command.CorrelationID)

	info := activity.GetInfo(ctx)
	key := info.WorkflowExecution.RunID + "/" + info.ActivityID

	tx, err := a.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	result, err := tx.Exec(ctx,
		"INSERT INTO temporal_sent_commands (activity_key, onboarding_id, type, sent_at) VALUES ($1, $2, $3, now()) ON CONFLICT DO NOTHING",
		key, command.OnboardingID, command.Type)
	if err != nil {
		return fmt.Errorf("failed to record the command: %w", err)
	}

	if result.RowsAffected() == 0 {
		return nil
	}

	envelope, err := events.New(events.Metadata{
		AggregateID: command.OnboardingID, CorrelationID: command.CorrelationID, SagaID: command.OnboardingID,
	}, message)
	if err != nil {
		return temporal.NewNonRetryableApplicationError(err.Error(), "InvalidCommand", err)
	}

	// The relay is woken, and the steps are logged, only once the command is committed
	hookCtx, runHooks := aftercommit.With(ctx)

	logSteps(hookCtx, command.OnboardingID, command.Decided)

	if err := outbox.Add(hookCtx, tx, events.AggregateOnboarding, envelope); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return err
	}

	runHooks(ctx)

	return nil
}

// Finish records how an onboarding ended, logs it and counts it, once.
func (a *Activities) Finish(ctx context.Context, ending Ending) error {
	ctx = flowContext(ctx, ending.OnboardingID, ending.CorrelationID)

	result, err := a.Pool.Exec(ctx,
		"UPDATE temporal_onboardings SET status = $2, finished_at = now() WHERE onboarding_id = $1 AND finished_at IS NULL",
		ending.OnboardingID, ending.Status)
	if err != nil {
		return fmt.Errorf("failed to record the end of onboarding %s: %w", ending.OnboardingID, err)
	}

	// A retry after the update logs and counts nothing
	if result.RowsAffected() == 0 {
		return nil
	}

	// The update is committed: it is a transaction of its own
	logSteps(ctx, ending.OnboardingID, ending.Decided)
	decisions.Ended(ctx, decisions.Ending{
		OnboardingID: ending.OnboardingID, Status: saga.Status(ending.Status),
		FailedStep: ending.FailedStep, Reason: ending.Reason, UserID: ending.UserID, WalletID: ending.WalletID,
	})

	outcome := sagametrics.Completed

	switch {
	case ending.Status == StatusCompleted:
	case ending.Compensated:
		outcome = sagametrics.Compensated
	default:
		outcome = sagametrics.Failed
	}

	sagametrics.Ended(ctx, sagametrics.OnboardingTemporal, outcome, ending.Reason, ending.Took)

	return nil
}

// flowContext names the onboarding and the request that started it, for the lines of an activity.
func flowContext(ctx context.Context, onboardingID, correlationID string) context.Context {
	return logger.WithSagaID(logger.WithCorrelationID(ctx, correlationID), onboardingID)
}

// logSteps writes the saga.step line of each step.
func logSteps(ctx context.Context, onboardingID string, decided []StepDecision) {
	for _, decision := range decided {
		decisions.Step(ctx, onboardingID, decision.Step, decision.Action, decision.Reason)
	}
}

// messageOf builds the event of a command.
func messageOf(c Command) (proto.Message, error) {
	switch c.Type {
	case VerifyCustomer:
		return &onboardingv1.VerifyCustomer{OnboardingId: c.OnboardingID, Name: c.Name, Cpf: c.CPF}, nil
	case ProvisionIdentity:
		return &onboardingv1.ProvisionIdentity{OnboardingId: c.OnboardingID, Name: c.Name, Email: c.Email}, nil
	case DeprovisionIdentity:
		return &onboardingv1.DeprovisionIdentity{OnboardingId: c.OnboardingID, UserId: c.UserID, Reason: c.Reason}, nil
	case CreateWallet:
		return &onboardingv1.CreateWallet{OnboardingId: c.OnboardingID, UserId: c.UserID, Name: c.Name, Currency: c.Currency}, nil
	case OnboardingCompleted:
		return &onboardingv1.OnboardingCompleted{
			OnboardingId: c.OnboardingID, Name: c.Name, Email: c.Email,
			UserId: c.UserID, WalletId: c.WalletID, AccountId: c.AccountID,
		}, nil
	case OnboardingRejected:
		return &onboardingv1.OnboardingRejected{OnboardingId: c.OnboardingID, Reason: c.Reason}, nil
	case OnboardingFailed:
		return &onboardingv1.OnboardingFailed{OnboardingId: c.OnboardingID, FailedStep: c.FailedStep, Reason: c.Reason}, nil
	default:
		return nil, fmt.Errorf("no event for the command %q", c.Type)
	}
}
