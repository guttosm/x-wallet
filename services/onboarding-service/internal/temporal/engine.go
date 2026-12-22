package temporal

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/jackc/pgx/v5"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
)

// Engine is what the onboarding-service asks of Temporal: start a workflow, signal it an answer,
// read its state. It is the counterpart, on Temporal, of the saga engine of pkg/saga.
type Engine struct {
	client      client.Client
	stepTimeout time.Duration
	maxAttempts int
}

// NewEngine creates a new instance of Engine.
func NewEngine(c client.Client, stepTimeout time.Duration, maxAttempts int) *Engine {
	return &Engine{client: c, stepTimeout: stepTimeout, maxAttempts: maxAttempts}
}

// Register records, in the transaction of the request, that an onboarding runs on Temporal.
func (e *Engine) Register(ctx context.Context, tx pgx.Tx, id string, at time.Time) error {
	_, err := tx.Exec(ctx, "INSERT INTO temporal_onboardings (onboarding_id, created_at) VALUES ($1, $2)", id, at)
	return err
}

// Start starts the workflow of an onboarding, once its request committed. The workflow id is the
// onboarding id, so a second start of the same onboarding is refused by Temporal.
func (e *Engine) Start(ctx context.Context, in Input) error {
	in.StepTimeout, in.MaxAttempts = e.stepTimeout, e.maxAttempts

	start := time.Now()

	_, err := e.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                    in.OnboardingID,
		TaskQueue:             TaskQueue,
		WorkflowIDReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
	}, WorkflowName, in)

	var started *serviceerror.WorkflowExecutionAlreadyStarted
	if errors.As(err, &started) {
		return nil
	}

	if err != nil {
		LogFailure(ctx, "start_workflow", start, err, slog.String(logger.OnboardingIDKey, in.OnboardingID))
	}

	return err
}

// LogFailure writes the line of a call to Temporal that failed.
//
//   - operation: what was asked, in snake_case.
//   - start: when the call was made.
func LogFailure(ctx context.Context, operation string, start time.Time, err error, attrs ...slog.Attr) {
	logger.DependencyFailure(ctx, logger.DependencyCall{
		Name: "temporal", Operation: operation, Duration: time.Since(start), Kind: kindOf(err), Err: err,
	}, attrs...)
}

// kindOf tells how a call failed from the errors of the Temporal client, which hide the ones of the
// network. Empty leaves it to the logger.
func kindOf(err error) logger.DependencyKind {
	var (
		timeout     *serviceerror.DeadlineExceeded
		unavailable *serviceerror.Unavailable
		canceled    *serviceerror.Canceled
		internal    *serviceerror.Internal
		answered    serviceerror.ServiceError
	)

	switch {
	case errors.As(err, &timeout):
		return logger.DependencyTimeout
	case errors.As(err, &unavailable):
		return logger.DependencyUnavailable
	case errors.As(err, &canceled), errors.As(err, &internal):
		return logger.DependencyInternal
	case errors.As(err, &answered):
		return logger.DependencyRefused
	}

	return ""
}

// Owns reports whether an onboarding runs on Temporal.
//
// It returns true when it runs on Temporal.
func (e *Engine) Owns(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, id string,
) (bool, error) {
	var owned bool

	err := q.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM temporal_onboardings WHERE onboarding_id::TEXT = $1)", id).Scan(&owned)

	return owned, err
}

// Signal hands an answer to the workflow of its onboarding. An onboarding whose workflow already
// ended takes no more answers: a late one is dropped, as the saga engine drops it.
//
// It fails if Temporal could not be reached; the consumer retries the message.
func (e *Engine) Signal(ctx context.Context, id string, answer Answer) error {
	start := time.Now()
	err := e.client.SignalWorkflow(ctx, id, "", SignalAnswer, answer)

	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		return nil
	}

	if err != nil {
		LogFailure(ctx, "signal_workflow", start, err, slog.String(logger.OnboardingIDKey, id))

		return fmt.Errorf("failed to signal onboarding %s: %w", id, err)
	}

	return nil
}

// State reads the state of an onboarding from its workflow, running or ended.
func (e *Engine) State(ctx context.Context, id string) (State, error) {
	start := time.Now()

	value, err := e.client.QueryWorkflow(ctx, id, "", QueryState)
	if err != nil {
		LogFailure(ctx, "query_workflow", start, err, slog.String(logger.OnboardingIDKey, id))

		return State{}, fmt.Errorf("failed to query onboarding %s: %w", id, err)
	}

	var state State
	if err := value.Get(&state); err != nil {
		return State{}, fmt.Errorf("failed to read the state of onboarding %s: %w", id, err)
	}

	return state, nil
}
