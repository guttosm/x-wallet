// Package saga is the engine of the orchestrated sagas (ADR-0011).
//
// A Definition lists the steps of a saga declaratively: the command each one sends, the event
// that means it worked, the events that mean it failed, and the compensation that undoes it. The
// Engine runs it: it sends the command of the current step, waits for the answer, advances, and
// when a step fails walks the compensations of the earlier steps backwards. Every change of state
// is written in one transaction with the command it sends, through the outbox, and the answers
// arrive through an idempotent consumer, so a saga survives restarts and duplicates.
//
// The engine knows nothing of the saga it runs: the onboarding is one Definition, and another
// saga is another Definition over the same tables (saga_instances, saga_history).
package saga

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/guttosm/x-wallet/pkg/events"
	"google.golang.org/protobuf/proto"
)

// Status is where a saga is.
type Status string

// The states of a saga.
const (
	// Running: the steps are being run, the current one awaits its answer.
	Running Status = "RUNNING"

	// Compensating: a step failed, and the earlier steps are being undone, last first.
	Compensating Status = "COMPENSATING"

	// Completed: every step succeeded.
	Completed Status = "COMPLETED"

	// Rejected: a step refused the saga, as a KYC check that does not pass, and what came before was undone.
	Rejected Status = "REJECTED"

	// Failed: a step failed, or did not answer in time, and what came before was undone.
	Failed Status = "FAILED"
)

// IsFinal reports whether a saga in this state is over.
//
// It returns true for COMPLETED, REJECTED and FAILED.
func (s Status) IsFinal() bool {
	return s == Completed || s == Rejected || s == Failed
}

// The actions of the history of a saga (saga_history.action).
const (
	ActionStarted          = "STARTED"
	ActionCommandSent      = "COMMAND_SENT"
	ActionCommandResent    = "COMMAND_RESENT"
	ActionSucceeded        = "SUCCEEDED"
	ActionFailed           = "FAILED"
	ActionTimedOut         = "TIMED_OUT"
	ActionCompensationSent = "COMPENSATION_SENT"
	ActionCompensated      = "COMPENSATED"
	ActionCancelled        = "CANCELLED"
	ActionResumed          = "RESUMED"
	ActionFinished         = "FINISHED"
)

// Data is what a saga carries from step to step, such as the user id the identity step created.
// The commands are built from it.
type Data map[string]string

// Errors of the engine.
var (
	// ErrInvalidDefinition is returned for a definition the engine cannot run.
	ErrInvalidDefinition = errors.New("invalid saga definition")

	// ErrNotFound is returned for a saga id that is not in the store.
	ErrNotFound = errors.New("saga not found")

	// ErrAlreadyExists is returned when a saga is started with an id that is taken.
	ErrAlreadyExists = errors.New("saga already exists")

	// ErrConcurrentUpdate is returned when another writer changed the saga since it was read.
	// It is temporary: the caller reads it again and retries.
	ErrConcurrentUpdate = errors.New("saga changed concurrently")

	// ErrNotAllowed is returned for an operation the saga is not in a state for, such as
	// cancelling one that ended.
	ErrNotAllowed = errors.New("operation not allowed in the state of the saga")
)

// Step is one step of a saga.
type Step struct {
	// Its name, e.g. KYC. Shown in the history and in current_step.
	Name string
	// Builds the command the step sends.
	Command func(Data) (proto.Message, error)
	// The event type that means it worked. Empty for a step that awaits no answer, such as a
	// notification: it is done once its command is sent.
	Succeeded string
	// The event types that mean it failed.
	Failed []string
	// How the saga ends when this step fails: Rejected or Failed (the default).
	FailureStatus Status
	// Copies what the success event says into the data. Optional.
	Record func(Data, *events.Envelope) error
	// Reads why the step failed from its failure event. Optional.
	Reason func(*events.Envelope) string
	// Builds the command that undoes the step, given why the saga is undone. Nil for a step with
	// nothing to undo.
	Compensate func(Data, string) (proto.Message, error)
	// The event type that says the compensation is done.
	Compensated string
}

// Definition is a saga.
type Definition struct {
	// The kind of saga, e.g. onboarding.
	Type string
	// The aggregate of the commands, which names their topic (events.Topic).
	AggregateType string
	// The steps, in the order they run.
	Steps []Step
	// How long a step waits for its answer before its command is sent again.
	Timeout time.Duration
	// How many times the command of a step is sent before the step is failed for not answering.
	// Compensations are sent until they are done, whatever this says.
	MaxAttempts int
	// The event published when the saga ends REJECTED. Optional.
	Rejected func(Data, string) (proto.Message, error)
	// The event published when the saga ends FAILED, given the step that failed and why. Optional.
	Failed func(Data, string, string) (proto.Message, error)
	// Called in the transaction of the change that ended the saga, such as to count it in the
	// metrics through aftercommit. Optional.
	Finished func(context.Context, *Instance)
	// Called in the transaction of each change, after its entry is added to the history, such as to
	// log it through aftercommit. The detail of the entry can be free text. Optional.
	Recorded func(context.Context, *Instance, HistoryEntry)
}

// validate checks that the engine can run the definition.
func (d *Definition) validate() error {
	switch {
	case d.Type == "":
		return fmt.Errorf("%w: the type is required", ErrInvalidDefinition)
	case d.AggregateType == "":
		return fmt.Errorf("%w: the aggregate type is required", ErrInvalidDefinition)
	case len(d.Steps) == 0:
		return fmt.Errorf("%w: a saga needs at least one step", ErrInvalidDefinition)
	case d.Timeout <= 0:
		return fmt.Errorf("%w: the timeout must be positive", ErrInvalidDefinition)
	case d.MaxAttempts < 1:
		return fmt.Errorf("%w: at least one attempt is required", ErrInvalidDefinition)
	}

	for i, step := range d.Steps {
		switch {
		case step.Name == "":
			return fmt.Errorf("%w: step %d has no name", ErrInvalidDefinition, i)
		case step.Command == nil:
			return fmt.Errorf("%w: step %s has no command", ErrInvalidDefinition, step.Name)
		case step.Compensate != nil && step.Compensated == "":
			return fmt.Errorf("%w: step %s compensates but names no event that says it is done", ErrInvalidDefinition, step.Name)
		case step.Succeeded == "" && i != len(d.Steps)-1:
			return fmt.Errorf("%w: only the last step can await no answer, and %s is not last", ErrInvalidDefinition, step.Name)
		}
	}

	return nil
}

// Instance is the state of one saga.
type Instance struct {
	// The saga id, a UUID. Also the aggregate id of its commands.
	ID string
	// The kind of saga.
	Type string
	// The step being run, or being compensated.
	CurrentStep int
	// Where the saga is.
	Status Status
	// What the steps learnt.
	Data Data
	// The correlation id of the request that started it, carried by every command.
	CorrelationID string
	// The step that failed, once one did.
	FailedStep string
	// Why.
	FailureReason string
	// How the saga ends once the compensations are done.
	FailureStatus Status
	// How many times the command of the current step was sent.
	Attempts int
	// Until when an answer is awaited. Nil when nothing is awaited.
	DeadlineAt *time.Time
	// Grows with every change, and guards against concurrent updates.
	Version int
	// When the saga started.
	CreatedAt time.Time
	// When it last changed.
	UpdatedAt time.Time
}

// HistoryEntry is one thing that happened to a saga.
type HistoryEntry struct {
	// The step it happened to.
	Step string
	// What happened, one of the Action constants.
	Action string
	// The event type or the reason, when there is one.
	Detail string
	// The event that caused it or that it sent, when there is one.
	EventID string
	// When.
	At time.Time
}
