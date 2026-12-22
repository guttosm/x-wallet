// Package temporal runs the onboarding saga on Temporal, next to the saga engine of the
// service (pkg/saga), so the two can be compared (docs/adr/0016). The steps, their commands and
// the services that answer them are the same: KYC → IDENTITY → WALLET → NOTIFY. What changes is
// who keeps the state: Temporal's event history instead of saga_instances.
//
// The workflow sends each command through an activity that writes it to the outbox of the
// service, and waits for the answer as a signal: the consumer of the answers signals the workflow
// of an onboarding instead of applying the answer to the saga engine.
package temporal

import (
	"errors"
	"slices"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// Names shared by the workflow, the worker and the clients.
const (
	TaskQueue    = "onboarding"
	WorkflowName = "Onboarding"
	SignalAnswer = "answer"
	QueryState   = "state"
)

// The steps and the states, the same names as the saga engine (pkg/saga, service.Definition).
const (
	StepKYC      = "KYC"
	StepIdentity = "IDENTITY"
	StepWallet   = "WALLET"
	StepNotify   = "NOTIFY"

	StatusRunning      = "RUNNING"
	StatusCompensating = "COMPENSATING"
	StatusCompleted    = "COMPLETED"
	StatusRejected     = "REJECTED"
	StatusFailed       = "FAILED"
)

// The commands and answers, as the types of the events (pkg/contracts).
const (
	VerifyCustomer      = "VerifyCustomer"
	ProvisionIdentity   = "ProvisionIdentity"
	DeprovisionIdentity = "DeprovisionIdentity"
	CreateWallet        = "CreateWallet"
	OnboardingCompleted = "OnboardingCompleted"
	OnboardingRejected  = "OnboardingRejected"
	OnboardingFailed    = "OnboardingFailed"

	CustomerVerified        = "CustomerVerified"
	CustomerRejected        = "CustomerRejected"
	IdentityProvisioned     = "IdentityProvisioned"
	IdentityProvisionFailed = "IdentityProvisionFailed"
	IdentityDeprovisioned   = "IdentityDeprovisioned"
	WalletCreated           = "WalletCreated"
	WalletCreationFailed    = "WalletCreationFailed"
)

// errTimedOut is a step that used every attempt without an answer.
var errTimedOut = errors.New("timed out")

// Input starts an onboarding.
type Input struct {
	// The onboarding, also the workflow id and the aggregate of its events.
	OnboardingID string
	// The customer and the currency of the wallet.
	Name string
	// The customer and the currency of the wallet.
	Email string
	// The customer and the currency of the wallet.
	CPF string
	// The customer and the currency of the wallet.
	Currency string
	// The request that started it, on every event.
	CorrelationID string
	// How long a step waits for its answer before the command is sent again.
	StepTimeout time.Duration
	// How many times a command is sent before its step fails.
	MaxAttempts int
	// When the request was accepted.
	StartedAt time.Time
}

// Answer is an answer of a step, signalled by the consumer of the answers.
type Answer struct {
	// The event, so a duplicate is ignored.
	EventID string
	// The event type, e.g. CustomerVerified.
	Type string
	// Why, for a failure.
	Reason string
	// What the step made, for a success.
	UserID string
	// What the step made, for a success.
	WalletID string
	// What the step made, for a success.
	AccountID string
}

// Entry is one thing that happened, as in saga_history.
type Entry struct {
	Step   string
	Action string
	Detail string
	At     time.Time
}

// State is what the query QueryState answers, and what the workflow returns.
type State struct {
	Status        string
	CurrentStep   string
	FailedStep    string
	FailureReason string
	UserID        string
	WalletID      string
	AccountID     string
	CreatedAt     time.Time
	UpdatedAt     time.Time
	History       []Entry
}

// Command is an event the workflow publishes, through the outbox, by the activity Send.
type Command struct {
	OnboardingID  string
	CorrelationID string
	Type          string
	Name          string
	Email         string
	CPF           string
	Currency      string
	UserID        string
	WalletID      string
	AccountID     string
	FailedStep    string
	Reason        string

	// Decided are the steps that ended since the last activity, for the log.
	Decided []StepDecision
}

// Ending is how an onboarding ended, for the activity Finish.
type Ending struct {
	OnboardingID  string
	CorrelationID string
	Status        string
	FailedStep    string
	Reason        string
	UserID        string
	WalletID      string
	Compensated   bool
	Took          time.Duration

	// Decided are the steps that ended since the last activity, for the log.
	Decided []StepDecision
}

// StepDecision is how a step ended.
//
// The workflow never logs: Temporal runs its code again on every replay, and each line would be
// written again. It hands what it decided to its next activity, Send or Finish, which runs outside
// the replay and logs it in the transaction that makes a retry of the activity do nothing. An
// activity just for the log would change the history of the workflows already running.
type StepDecision struct {
	// The step, e.g. KYC.
	Step string
	// How it ended: SUCCEEDED, FAILED, TIMED_OUT or COMPENSATED.
	Action string
	// Why it failed, as the answer says it.
	Reason string
}

// run is one execution of the workflow.
type run struct {
	ctx     workflow.Context
	in      Input
	state   State
	answers workflow.ReceiveChannel
	seen    map[string]bool

	// decided are the steps that ended and that no activity was told about yet
	decided []StepDecision
	// compensated is set once the identity was undone
	compensated bool
	// acts names the activities: a nil *Activities is enough, the worker runs the registered one
	acts *Activities
}

// Onboarding is the workflow of an onboarding. It behaves as service.Definition does on
// the saga engine:
//   - each step sends its command and waits StepTimeout for its answer, sending it again up to
//     MaxAttempts times; a step that never answers fails;
//   - KYC refused ends REJECTED; IDENTITY refused ends FAILED with nothing to undo;
//   - WALLET refused or silent, and IDENTITY silent, deprovision the identity first (the command
//     may have worked without its answer arriving), waiting for the confirmation as long as it
//     takes, then end FAILED;
//   - NOTIFY sends OnboardingCompleted and the onboarding is COMPLETED.
//
// Answers that the step does not wait for, and answers already received, are ignored.
func Onboarding(ctx workflow.Context, in Input) (State, error) {
	r := &run{
		in:      in,
		state:   State{Status: StatusRunning, CurrentStep: StepKYC, CreatedAt: in.StartedAt, UpdatedAt: in.StartedAt},
		answers: workflow.GetSignalChannel(ctx, SignalAnswer),
		seen:    map[string]bool{},
	}

	if err := workflow.SetQueryHandler(ctx, QueryState, func() (State, error) { return r.state, nil }); err != nil {
		return r.state, err
	}

	// Activities write to the database of the service: retried until it answers
	r.ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute,
		},
	})

	r.record(StepKYC, "STARTED", "")

	return r.state, r.steps()
}

func (r *run) steps() error {
	answer, err := r.exchange(StepKYC, r.command(VerifyCustomer), []string{CustomerVerified, CustomerRejected}, r.in.MaxAttempts, false)

	switch {
	case errors.Is(err, errTimedOut):
		return r.end(StatusFailed, StepKYC, "timed out")
	case err != nil:
		return err
	case answer.Type == CustomerRejected:
		return r.end(StatusRejected, StepKYC, reasonOf(answer))
	}

	r.state.CurrentStep = StepIdentity

	answer, err = r.exchange(StepIdentity, r.command(ProvisionIdentity), []string{IdentityProvisioned, IdentityProvisionFailed}, r.in.MaxAttempts, false)

	switch {
	case errors.Is(err, errTimedOut):
		// The login may exist although its answer never came: it is undone
		return r.compensate(StepIdentity, "timed out")
	case err != nil:
		return err
	case answer.Type == IdentityProvisionFailed:
		return r.end(StatusFailed, StepIdentity, reasonOf(answer))
	}

	r.state.UserID = answer.UserID
	r.state.CurrentStep = StepWallet

	answer, err = r.exchange(StepWallet, r.command(CreateWallet), []string{WalletCreated, WalletCreationFailed}, r.in.MaxAttempts, false)

	switch {
	case errors.Is(err, errTimedOut):
		return r.compensate(StepWallet, "timed out")
	case err != nil:
		return err
	case answer.Type == WalletCreationFailed:
		return r.compensate(StepWallet, reasonOf(answer))
	}

	r.state.WalletID, r.state.AccountID = answer.WalletID, answer.AccountID
	r.state.CurrentStep = StepNotify

	if err := r.send(r.command(OnboardingCompleted)); err != nil {
		return err
	}

	r.record(StepNotify, "COMMAND_SENT", OnboardingCompleted)
	r.decide(StepNotify, "SUCCEEDED", "")
	r.state.Status = StatusCompleted
	r.record(StepNotify, "FINISHED", StatusCompleted)

	return r.finish(Ending{Status: StatusCompleted})
}

// compensate undoes the identity, then ends the onboarding FAILED at the step that failed.
func (r *run) compensate(failedStep, reason string) error {
	r.state.Status = StatusCompensating
	r.state.FailedStep, r.state.FailureReason = failedStep, reason

	undo := r.command(DeprovisionIdentity)
	undo.Reason = reason

	// A compensation is sent until it is done (attempts 0: no limit)
	if _, err := r.exchange(StepIdentity, undo, []string{IdentityDeprovisioned}, 0, true); err != nil {
		return err
	}

	r.record(StepIdentity, "COMPENSATED", IdentityDeprovisioned)
	r.decide(StepIdentity, "COMPENSATED", "")

	r.compensated = true

	return r.end(StatusFailed, failedStep, reason)
}

// end publishes OnboardingRejected or OnboardingFailed and ends the onboarding.
func (r *run) end(status, failedStep, reason string) error {
	r.state.Status, r.state.FailedStep, r.state.FailureReason = status, failedStep, reason

	final := r.command(OnboardingFailed)
	if status == StatusRejected {
		final = r.command(OnboardingRejected)
	}

	final.FailedStep, final.Reason = failedStep, reason

	if err := r.send(final); err != nil {
		return err
	}

	r.record(failedStep, "FINISHED", status)

	return r.finish(Ending{Status: status, FailedStep: failedStep, Reason: reason, Compensated: r.compensated})
}

func (r *run) finish(ending Ending) error {
	ending.OnboardingID, ending.CorrelationID = r.in.OnboardingID, r.in.CorrelationID
	ending.UserID, ending.WalletID = r.state.UserID, r.state.WalletID
	ending.Decided = r.takeDecided()
	ending.Took = workflow.Now(r.ctx).Sub(r.in.StartedAt)
	return workflow.ExecuteActivity(r.ctx, r.acts.Finish, ending).Get(r.ctx, nil)
}

// exchange sends a command and waits for one of the answers a step waits for. A step that does not
// answer within StepTimeout gets the command again; after maxAttempts (0: no limit) it times out.
func (r *run) exchange(step string, command Command, awaited []string, maxAttempts int, compensation bool) (Answer, error) {
	for attempt := 1; ; attempt++ {
		if err := r.send(command); err != nil {
			return Answer{}, err
		}

		switch {
		case compensation:
			r.record(step, "COMPENSATION_SENT", command.Type)
		case attempt == 1:
			r.record(step, "COMMAND_SENT", command.Type)
		default:
			r.record(step, "COMMAND_RESENT", command.Type)
		}

		if answer, ok := r.wait(awaited); ok {
			if !compensation {
				action, reason := "SUCCEEDED", ""
				if answer.Type != awaited[0] {
					action, reason = "FAILED", reasonOf(answer)
				}

				r.record(step, action, answer.Type)
				r.decide(step, action, reason)
			}

			return answer, nil
		}

		r.record(step, "TIMED_OUT", "")

		if maxAttempts > 0 && attempt >= maxAttempts {
			r.decide(step, "TIMED_OUT", "")

			return Answer{}, errTimedOut
		}
	}
}

// wait waits StepTimeout for an answer of one of the awaited types.
func (r *run) wait(awaited []string) (Answer, bool) {
	timerCtx, cancel := workflow.WithCancel(r.ctx)
	defer cancel()

	timer := workflow.NewTimer(timerCtx, r.in.StepTimeout)

	for {
		var (
			answer   Answer
			received bool
		)

		selector := workflow.NewSelector(r.ctx)
		selector.AddReceive(r.answers, func(channel workflow.ReceiveChannel, _ bool) {
			channel.Receive(r.ctx, &answer)
			received = true
		})
		selector.AddFuture(timer, func(workflow.Future) {})
		selector.Select(r.ctx)

		if !received {
			return Answer{}, false
		}

		// A duplicate, or an answer of another step, such as a late one after a timeout
		if r.seen[answer.EventID] || !slices.Contains(awaited, answer.Type) {
			continue
		}

		r.seen[answer.EventID] = true

		return answer, true
	}
}

func (r *run) send(command Command) error {
	command.Decided = r.takeDecided()

	return workflow.ExecuteActivity(r.ctx, r.acts.Send, command).Get(r.ctx, nil)
}

// decide notes how a step ended, for the next activity to log.
func (r *run) decide(step, action, reason string) {
	r.decided = append(r.decided, StepDecision{Step: step, Action: action, Reason: reason})
}

// takeDecided returns the steps that ended since the last activity, once.
func (r *run) takeDecided() []StepDecision {
	decided := r.decided
	r.decided = nil

	return decided
}

func (r *run) command(kind string) Command {
	return Command{
		OnboardingID: r.in.OnboardingID, CorrelationID: r.in.CorrelationID, Type: kind,
		Name: r.in.Name, Email: r.in.Email, CPF: r.in.CPF, Currency: r.in.Currency,
		UserID: r.state.UserID, WalletID: r.state.WalletID, AccountID: r.state.AccountID,
	}
}

func (r *run) record(step, action, detail string) {
	now := workflow.Now(r.ctx)
	r.state.History = append(r.state.History, Entry{Step: step, Action: action, Detail: detail, At: now})
	r.state.UpdatedAt = now
}

func reasonOf(answer Answer) string {
	if answer.Reason != "" {
		return answer.Reason
	}

	return answer.Type
}
