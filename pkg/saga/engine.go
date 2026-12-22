package saga

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/guttosm/x-wallet/pkg/aftercommit"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
)

// expireBatch is how many overdue sagas one call of Expire handles.
const expireBatch = 50

// Engine runs the sagas of one Definition.
type Engine struct {
	def Definition

	// answers are the event types the steps wait for. Any other is not for this saga.
	answers map[string]bool
	now     func() time.Time
}

// NewEngine creates the engine of a saga.
//
// The error is ErrInvalidDefinition if the definition cannot be run.
func NewEngine(def Definition) (*Engine, error) {
	if err := def.validate(); err != nil {
		return nil, err
	}

	answers := map[string]bool{}
	for _, step := range def.Steps {
		for _, eventType := range append([]string{step.Succeeded, step.Compensated}, step.Failed...) {
			if eventType != "" {
				answers[eventType] = true
			}
		}
	}

	return &Engine{def: def, answers: answers, now: func() time.Time { return time.Now().UTC().Truncate(time.Microsecond) }}, nil
}

// Start starts a saga and sends the command of its first step.
//
//   - ctx: the context of the request that starts it. Its correlation id is carried by every
//     command.
//
// The error is ErrAlreadyExists if the id is taken.
func (e *Engine) Start(ctx context.Context, tx pgx.Tx, id string, data Data) (*Instance, error) {
	now := e.now()

	correlationID := logger.CorrelationID(ctx)
	if correlationID == "" {
		correlationID = id
	}

	if data == nil {
		data = Data{}
	}

	instance := &Instance{
		ID: id, Type: e.def.Type, Status: Running, Data: data, CorrelationID: correlationID,
		Version: 1, CreatedAt: now, UpdatedAt: now,
	}

	if err := insert(ctx, tx, instance); err != nil {
		return nil, err
	}

	if err := e.record(ctx, tx, instance, ActionStarted, "", ""); err != nil {
		return nil, err
	}

	if err := e.sendCommand(ctx, tx, instance, nil, ActionCommandSent); err != nil {
		return nil, err
	}

	return instance, save(ctx, tx, instance, 1, now)
}

// Handle applies an answer of a step to its saga.
//
//   - RUNNING: the success event of the current step records what it says and sends the next
//     command, or ends the saga COMPLETED after the last step. A failure event starts the
//     compensations: the earlier steps that have one are undone, last first.
//   - COMPENSATING: the event that says the current compensation is done sends the next one, or
//     ends the saga REJECTED or FAILED, as the step that failed decides, with its final event.
//   - Any other event, such as a duplicate or a late answer after a timeout, changes nothing.
//   - An event type no step waits for, such as another event of the same topic, is ignored without
//     looking for a saga.
//   - Two answers of the same saga at once cannot both apply: the second one finds another version
//     and fails with ErrConcurrentUpdate, a temporary error the retry policy retries.
//
// The error is a permanent error for a saga that does not exist, or ErrConcurrentUpdate.
func (e *Engine) Handle(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	// Events of the same topics that no step waits for, such as WalletBlocked, belong to no saga
	if envelope.SagaID == "" || !e.answers[envelope.Type] {
		return nil
	}

	instance, err := load(ctx, tx, envelope.SagaID)
	if err != nil {
		return err
	}

	if instance == nil {
		return retry.Permanent(fmt.Errorf("%w: %s, answered by %s %s", ErrNotFound, envelope.SagaID, envelope.Type, envelope.EventID))
	}

	if instance.Type != e.def.Type {
		return nil
	}

	readVersion := instance.Version

	changed, err := e.react(ctx, tx, instance, envelope)
	if err != nil {
		return err
	}

	if !changed {
		slog.InfoContext(logger.WithSagaID(ctx, instance.ID), "Saga event ignored: the saga does not wait for it",
			"event_type", envelope.Type, "event_id", envelope.EventID,
			"status", instance.Status, "step", e.stepName(instance.CurrentStep))

		return nil
	}

	return save(ctx, tx, instance, readVersion, e.now())
}

// react changes the saga for an event, and reports whether the event was one it waited for.
func (e *Engine) react(ctx context.Context, tx pgx.Tx, instance *Instance, envelope *events.Envelope) (bool, error) {
	step := e.def.Steps[instance.CurrentStep]

	switch instance.Status {
	case Running:
		if envelope.Type == step.Succeeded {
			if step.Record != nil {
				if err := step.Record(instance.Data, envelope); err != nil {
					return false, retry.Permanent(fmt.Errorf("saga %s, step %s: %w", instance.ID, step.Name, err))
				}
			}

			if err := e.record(ctx, tx, instance, ActionSucceeded, envelope.Type, envelope.EventID); err != nil {
				return false, err
			}

			return true, e.advance(ctx, tx, instance, envelope)
		}

		if slices.Contains(step.Failed, envelope.Type) {
			reason := envelope.Type
			if step.Reason != nil {
				reason = step.Reason(envelope)
			}

			if err := e.record(ctx, tx, instance, ActionFailed, reason, envelope.EventID); err != nil {
				return false, err
			}

			// The step that answered with a failure did nothing: the compensations start before it
			return true, e.fail(ctx, tx, instance, reason, instance.CurrentStep-1, envelope)
		}

	case Compensating:
		if envelope.Type == step.Compensated {
			if err := e.record(ctx, tx, instance, ActionCompensated, envelope.Type, envelope.EventID); err != nil {
				return false, err
			}

			return true, e.compensateFrom(ctx, tx, instance, instance.CurrentStep-1, envelope)
		}

	case Completed, Rejected, Failed:
	}

	return false, nil
}

// advance moves to the next step, or ends the saga after the last one.
func (e *Engine) advance(ctx context.Context, tx pgx.Tx, instance *Instance, cause *events.Envelope) error {
	if instance.CurrentStep == len(e.def.Steps)-1 {
		return e.finish(ctx, tx, instance, Completed, cause)
	}

	instance.CurrentStep++

	return e.sendCommand(ctx, tx, instance, cause, ActionCommandSent)
}

// sendCommand sends the command of the current step and starts waiting for its answer.
func (e *Engine) sendCommand(ctx context.Context, tx pgx.Tx, instance *Instance, cause *events.Envelope, action string) error {
	step := e.def.Steps[instance.CurrentStep]

	command, err := step.Command(instance.Data)
	if err != nil {
		return retry.Permanent(fmt.Errorf("saga %s, step %s: failed to build the command: %w", instance.ID, step.Name, err))
	}

	envelope, err := e.publish(ctx, tx, instance, command, cause)
	if err != nil {
		return err
	}

	if action == ActionCommandResent {
		instance.Attempts++
	} else {
		instance.Attempts = 1
	}

	if err := e.record(ctx, tx, instance, action, envelope.Type, envelope.EventID); err != nil {
		return err
	}

	// A step that awaits no answer is done once its command is sent
	if step.Succeeded == "" {
		instance.DeadlineAt = nil

		if err := e.record(ctx, tx, instance, ActionSucceeded, "no answer awaited", ""); err != nil {
			return err
		}

		return e.advance(ctx, tx, instance, cause)
	}

	deadline := e.now().Add(e.def.Timeout)
	instance.DeadlineAt = &deadline

	return nil
}

// fail starts undoing the saga after a step failed: from the step at index from, backwards.
func (e *Engine) fail(ctx context.Context, tx pgx.Tx, instance *Instance, reason string, from int, cause *events.Envelope) error {
	step := e.def.Steps[instance.CurrentStep]

	instance.FailedStep = step.Name
	instance.FailureReason = reason
	instance.FailureStatus = step.FailureStatus

	if instance.FailureStatus == "" {
		instance.FailureStatus = Failed
	}

	return e.compensateFrom(ctx, tx, instance, from, cause)
}

// compensateFrom sends the compensation of the last step at or before from that has one, or ends
// the saga when none is left.
func (e *Engine) compensateFrom(ctx context.Context, tx pgx.Tx, instance *Instance, from int, cause *events.Envelope) error {
	for i := from; i >= 0; i-- {
		if e.def.Steps[i].Compensate == nil {
			continue
		}

		instance.Status = Compensating
		instance.CurrentStep = i

		return e.sendCompensation(ctx, tx, instance, cause, ActionCompensationSent)
	}

	return e.finish(ctx, tx, instance, instance.FailureStatus, cause)
}

// sendCompensation sends the compensation of the current step and waits for it to be done.
func (e *Engine) sendCompensation(ctx context.Context, tx pgx.Tx, instance *Instance, cause *events.Envelope, action string) error {
	step := e.def.Steps[instance.CurrentStep]

	command, err := step.Compensate(instance.Data, instance.FailureReason)
	if err != nil {
		return retry.Permanent(fmt.Errorf("saga %s, step %s: failed to build the compensation: %w", instance.ID, step.Name, err))
	}

	envelope, err := e.publish(ctx, tx, instance, command, cause)
	if err != nil {
		return err
	}

	if action == ActionCommandResent {
		instance.Attempts++
	} else {
		instance.Attempts = 1
	}

	deadline := e.now().Add(e.def.Timeout)
	instance.DeadlineAt = &deadline

	return e.record(ctx, tx, instance, action, envelope.Type, envelope.EventID)
}

// finish ends the saga, and publishes its final event when it did not complete.
func (e *Engine) finish(ctx context.Context, tx pgx.Tx, instance *Instance, status Status, cause *events.Envelope) error {
	instance.Status = status
	instance.DeadlineAt = nil

	detail := string(status)
	if status != Completed {
		detail += ": " + instance.FailureReason
	}

	if err := e.record(ctx, tx, instance, ActionFinished, detail, ""); err != nil {
		return err
	}

	var (
		final proto.Message
		err   error
	)

	switch status {
	case Rejected:
		if e.def.Rejected != nil {
			final, err = e.def.Rejected(instance.Data, instance.FailureReason)
		}
	case Failed:
		if e.def.Failed != nil {
			final, err = e.def.Failed(instance.Data, instance.FailedStep, instance.FailureReason)
		}
	case Running, Compensating, Completed:
	}

	if err != nil {
		return retry.Permanent(fmt.Errorf("saga %s: failed to build its final event: %w", instance.ID, err))
	}

	if e.def.Finished != nil {
		e.def.Finished(ctx, instance)
	}

	if final == nil {
		return nil
	}

	_, err = e.publish(ctx, tx, instance, final, cause)

	return err
}

// publish writes a message of the saga to the outbox. A reaction names the event that caused it.
func (e *Engine) publish(ctx context.Context, tx pgx.Tx, instance *Instance, message proto.Message, cause *events.Envelope) (*events.Envelope, error) {
	meta := events.Metadata{AggregateID: instance.ID, CorrelationID: instance.CorrelationID, SagaID: instance.ID}
	if cause != nil {
		meta.CausationID = cause.EventID
	}

	envelope, err := events.New(meta, message)
	if err != nil {
		return nil, retry.Permanent(fmt.Errorf("saga %s: failed to build %T: %w", instance.ID, message, err))
	}

	if err := outbox.Add(ctx, tx, e.def.AggregateType, envelope); err != nil {
		return nil, err
	}

	return envelope, nil
}

// record writes one entry of the history of the saga, for its current step.
func (e *Engine) record(ctx context.Context, tx pgx.Tx, instance *Instance, action, detail, eventID string) error {
	entry := HistoryEntry{Step: e.stepName(instance.CurrentStep), Action: action, Detail: detail, EventID: eventID, At: e.now()}

	if err := appendHistory(ctx, tx, instance.ID, entry); err != nil {
		return err
	}

	if e.def.Recorded != nil {
		e.def.Recorded(ctx, instance, entry)
	}

	return nil
}

// stepName returns the name of a step, or an empty text for an index out of range.
func (e *Engine) stepName(step int) string {
	if step < 0 || step >= len(e.def.Steps) {
		return ""
	}

	return e.def.Steps[step].Name
}

// Expire handles the sagas whose current step did not answer in time.
//
//   - A step that did not answer gets its command again, until it was sent MaxAttempts times. Then
//     it fails with "did not answer", and the compensations start from that step itself: its
//     command may have worked without its answer reaching the saga.
//   - A compensation that did not answer is sent again, however many times: what was done must be
//     undone.
//   - The overdue sagas are locked and skipped, so the replicas of the scheduler share them.
func (e *Engine) Expire(ctx context.Context, pool *pgxpool.Pool) (int, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to begin the expiry transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	// Sagas are counted as ended, and the relay is woken, only once this is committed
	ctx, runHooks := aftercommit.With(ctx)

	ids, err := due(ctx, tx, e.def.Type, e.now(), expireBatch)
	if err != nil {
		return 0, err
	}

	for _, id := range ids {
		instance, err := load(ctx, tx, id)
		if err != nil {
			return 0, err
		}

		ctx := logger.WithSagaID(logger.WithCorrelationID(ctx, instance.CorrelationID), instance.ID)
		readVersion := instance.Version

		if err := e.expire(ctx, tx, instance); err != nil {
			return 0, err
		}

		if err := save(ctx, tx, instance, readVersion, e.now()); err != nil {
			return 0, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("failed to commit the expiry transaction: %w", err)
	}

	runHooks(ctx)

	return len(ids), nil
}

// expire handles one overdue saga.
func (e *Engine) expire(ctx context.Context, tx pgx.Tx, instance *Instance) error {
	step := e.def.Steps[instance.CurrentStep]

	if instance.Status == Compensating {
		slog.WarnContext(logger.WithSagaID(ctx, instance.ID), "Saga compensation did not answer, sending it again",
			"step", step.Name, "attempts", instance.Attempts)

		return e.sendCompensation(ctx, tx, instance, nil, ActionCommandResent)
	}

	if instance.Attempts < e.def.MaxAttempts {
		slog.WarnContext(logger.WithSagaID(ctx, instance.ID), "Saga step did not answer, sending its command again",
			"step", step.Name, "attempts", instance.Attempts)

		return e.sendCommand(ctx, tx, instance, nil, ActionCommandResent)
	}

	reason := fmt.Sprintf("step %s did not answer after %d attempts", step.Name, instance.Attempts)

	if err := e.record(ctx, tx, instance, ActionTimedOut, reason, ""); err != nil {
		return err
	}

	// Timed out is not refused: the saga fails, whatever the step would decide
	instance.FailedStep, instance.FailureReason, instance.FailureStatus = step.Name, reason, Failed

	return e.compensateFrom(ctx, tx, instance, instance.CurrentStep, nil)
}

// Resume sends the command, or the compensation, the saga waits for again, now.
//
// The error is ErrNotFound, or ErrNotAllowed for a saga that ended.
func (e *Engine) Resume(ctx context.Context, tx pgx.Tx, id string) (*Instance, error) {
	return e.operate(ctx, tx, id, func(instance *Instance) error {
		if instance.Status.IsFinal() {
			return fmt.Errorf("%w: saga %s is %s", ErrNotAllowed, instance.ID, instance.Status)
		}

		if err := e.record(ctx, tx, instance, ActionResumed, "by an operator", ""); err != nil {
			return err
		}

		if instance.Status == Compensating {
			return e.sendCompensation(ctx, tx, instance, nil, ActionCommandResent)
		}

		return e.sendCommand(ctx, tx, instance, nil, ActionCommandResent)
	})
}

// Cancel undoes a running saga: its current step and the earlier ones are compensated,
// and the saga ends FAILED.
//
// The error is ErrNotFound, or ErrNotAllowed for a saga that is not RUNNING.
func (e *Engine) Cancel(ctx context.Context, tx pgx.Tx, id, reason string) (*Instance, error) {
	return e.operate(ctx, tx, id, func(instance *Instance) error {
		if instance.Status != Running {
			return fmt.Errorf("%w: saga %s is %s", ErrNotAllowed, instance.ID, instance.Status)
		}

		if err := e.record(ctx, tx, instance, ActionCancelled, reason, ""); err != nil {
			return err
		}

		step := e.def.Steps[instance.CurrentStep]
		instance.FailedStep, instance.FailureReason, instance.FailureStatus = step.Name, "cancelled: "+reason, Failed

		// The command of the current step may have worked: it is undone too
		return e.compensateFrom(ctx, tx, instance, instance.CurrentStep, nil)
	})
}

// operate loads a saga, changes it and saves it, for the operations of an operator.
func (e *Engine) operate(ctx context.Context, tx pgx.Tx, id string, change func(*Instance) error) (*Instance, error) {
	instance, err := load(ctx, tx, id)
	if err != nil {
		return nil, err
	}

	if instance == nil || instance.Type != e.def.Type {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, id)
	}

	readVersion := instance.Version

	if err := change(instance); err != nil {
		return nil, err
	}

	return instance, save(ctx, tx, instance, readVersion, e.now())
}

// Get reads a saga and its history.
//
// It returns what happened to it, oldest first. The error is ErrNotFound if there is no saga of
// this type with this id.
func (e *Engine) Get(ctx context.Context, q Querier, id string) (*Instance, []HistoryEntry, error) {
	instance, err := load(ctx, q, id)
	if err != nil {
		return nil, nil, err
	}

	if instance == nil || instance.Type != e.def.Type {
		return nil, nil, fmt.Errorf("%w: %s", ErrNotFound, id)
	}

	entries, err := history(ctx, q, id)
	if err != nil {
		return nil, nil, err
	}

	return instance, entries, nil
}

// StepName returns the name of the step a saga is on.
func (e *Engine) StepName(instance *Instance) string {
	return e.stepName(instance.CurrentStep)
}
