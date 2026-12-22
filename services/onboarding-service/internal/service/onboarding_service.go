// Package service holds the onboarding saga and what the API asks of it.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/mail"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/aftercommit"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/saga"
	"github.com/guttosm/x-wallet/pkg/sagametrics"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/temporal"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The engines an onboarding can run on (docs/temporal.md).
const (
	// EngineSaga is the saga engine of the service (pkg/saga), the default.
	EngineSaga = "saga"
	// EngineTemporal is the same onboarding as a Temporal workflow.
	EngineTemporal = "temporal"
)

// startAttempts is how many times a workflow is started once its request committed.
const startAttempts = 3

// ConsumerName is the consumer group, and the name in the inbox, of the answers of the steps.
const ConsumerName = "onboarding-service.step-events"

// defaultCurrency is the currency of the wallet an onboarding opens.
const defaultCurrency = "BRL"

// maxNameLength bounds the name of a customer.
const maxNameLength = 200

// ErrInvalidOnboarding is returned for a request to onboard that is not valid.
var ErrInvalidOnboarding = errors.New("invalid onboarding")

// ErrOnboardingNotFound is returned for an onboarding id that does not exist.
var ErrOnboardingNotFound = errors.New("onboarding not found")

// ErrEngineUnavailable is returned when the engine of an onboarding cannot be reached.
var ErrEngineUnavailable = errors.New("onboarding engine unavailable")

// ErrNotAllowed is returned when an operator asks for something the onboarding is not in a state for.
var ErrNotAllowed = errors.New("not allowed in the state of the onboarding")

// StartOnboarding is what a customer gives to open an account.
type StartOnboarding struct {
	// Full name.
	Name string
	// E-mail, the username of the login.
	Email string
	// CPF, with or without punctuation.
	CPF string
	// EngineSaga, the default when empty, or EngineTemporal.
	Engine string
}

// Onboarding is an onboarding and what happened to it.
type Onboarding struct {
	// Its state.
	Saga *saga.Instance
	// The step it is on.
	Step string
	// What happened, oldest first.
	History []saga.HistoryEntry
	// What runs it: EngineSaga or EngineTemporal.
	Engine string
}

// OnboardingService runs the onboarding saga.
type OnboardingService interface {
	// Start validates the request and starts the saga in the transaction of the request.
	Start(ctx context.Context, tx pgx.Tx, request StartOnboarding) (*Onboarding, error)
	// Get reads an onboarding and its history.
	Get(ctx context.Context, id string) (*Onboarding, error)
	// ApplyEvent applies an answer of a step, in the transaction of the inbox.
	ApplyEvent(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error
	// Expire handles the steps that did not answer in time.
	Expire(ctx context.Context) (int, error)
	// Resume sends again what the onboarding waits for.
	Resume(ctx context.Context, tx pgx.Tx, id string) (*Onboarding, error)
	// Cancel undoes a running onboarding.
	Cancel(ctx context.Context, tx pgx.Tx, id, reason string) (*Onboarding, error)
}

type onboardingService struct {
	pool     *pgxpool.Pool
	engine   *saga.Engine
	temporal *temporal.Engine
}

// Option changes the service.
type Option func(*onboardingService)

// WithTemporal lets onboardings run on Temporal. Without it, asking for the Temporal
// engine is a request that is not valid.
func WithTemporal(engine *temporal.Engine) Option {
	return func(s *onboardingService) { s.temporal = engine }
}

// NewOnboardingService creates a new instance of OnboardingService.
func NewOnboardingService(pool *pgxpool.Pool, engine *saga.Engine, options ...Option) OnboardingService {
	s := &onboardingService{pool: pool, engine: engine}
	for _, option := range options {
		option(s)
	}

	return s
}

// Start validates the request and starts the onboarding.
//
//   - The name is trimmed, the e-mail lowercased, the CPF reduced to its digits. Only the format is
//     checked here: whether the CPF is valid and may open an account is the KYC step.
//   - The saga and its first command, VerifyCustomer, are written in tx; the onboarding is counted
//     as started once tx commits.
func (s *onboardingService) Start(ctx context.Context, tx pgx.Tx, request StartOnboarding) (*Onboarding, error) {
	name := strings.TrimSpace(request.Name)
	email := strings.ToLower(strings.TrimSpace(request.Email))
	cpf := digits(request.CPF)

	switch {
	case name == "" || len(name) > maxNameLength:
		return nil, fmt.Errorf("%w: name must have 1 to %d characters", ErrInvalidOnboarding, maxNameLength)
	case !validEmail(email):
		return nil, fmt.Errorf("%w: email must be an e-mail address", ErrInvalidOnboarding)
	case len(cpf) != 11:
		return nil, fmt.Errorf("%w: cpf must have 11 digits", ErrInvalidOnboarding)
	case request.Engine != "" && request.Engine != EngineSaga && request.Engine != EngineTemporal:
		return nil, fmt.Errorf("%w: engine must be %s or %s", ErrInvalidOnboarding, EngineSaga, EngineTemporal)
	case request.Engine == EngineTemporal && s.temporal == nil:
		return nil, fmt.Errorf("%w: the temporal engine is not available", ErrInvalidOnboarding)
	}

	id, err := uuid.NewV7()
	if err != nil {
		return nil, fmt.Errorf("failed to generate the onboarding id: %w", err)
	}

	if request.Engine == EngineTemporal {
		return s.startOnTemporal(ctx, tx, temporal.Input{
			OnboardingID: id.String(), Name: name, Email: email, CPF: cpf, Currency: defaultCurrency,
			CorrelationID: logger.CorrelationID(ctx), StartedAt: time.Now().UTC(),
		})
	}

	instance, err := s.engine.Start(ctx, tx, id.String(), saga.Data{
		keyID: id.String(), keyName: name, keyEmail: email, keyCPF: cpf, keyCurrency: defaultCurrency,
	})
	if err != nil {
		return nil, err
	}

	aftercommit.Do(ctx, func(ctx context.Context) { sagametrics.Started(ctx, sagametrics.Onboarding) })

	return &Onboarding{Saga: instance, Step: s.engine.StepName(instance), Engine: EngineSaga}, nil
}

// startOnTemporal records the onboarding in the transaction of the request and starts its
// workflow once that commits: a request that rolls back starts nothing. Should Temporal refuse the
// start every time, the onboarding stays registered without a workflow and GET answers 503; the
// saga engine has no such gap, its state and first command are in the same transaction.
func (s *onboardingService) startOnTemporal(ctx context.Context, tx pgx.Tx, in temporal.Input) (*Onboarding, error) {
	if err := s.temporal.Register(ctx, tx, in.OnboardingID, in.StartedAt); err != nil {
		return nil, fmt.Errorf("failed to register the onboarding: %w", err)
	}

	aftercommit.Do(ctx, func(ctx context.Context) {
		// The request that starts an onboarding does not know its saga yet
		ctx = logger.WithSagaID(ctx, in.OnboardingID)

		var err error

		for attempt := 1; attempt <= startAttempts; attempt++ {
			if err = s.temporal.Start(ctx, in); err == nil {
				sagametrics.Started(ctx, sagametrics.OnboardingTemporal)
				return
			}

			time.Sleep(time.Duration(attempt) * 200 * time.Millisecond)
		}

		slog.ErrorContext(ctx, "Onboarding left without a workflow", logger.OnboardingIDKey, in.OnboardingID, "error", err)
	})

	return &Onboarding{
		Saga: &saga.Instance{
			ID: in.OnboardingID, Type: sagametrics.OnboardingTemporal, Status: saga.Running,
			CorrelationID: in.CorrelationID, CreatedAt: in.StartedAt, UpdatedAt: in.StartedAt,
		},
		Step: temporal.StepKYC, Engine: EngineTemporal,
	}, nil
}

func (s *onboardingService) Get(ctx context.Context, id string) (*Onboarding, error) {
	if uuid.Validate(id) != nil {
		return nil, ErrOnboardingNotFound
	}

	if s.temporal != nil {
		owned, err := s.temporal.Owns(ctx, s.pool, id)
		if err != nil {
			return nil, err
		}

		if owned {
			return s.getFromTemporal(ctx, id)
		}
	}

	instance, history, err := s.engine.Get(ctx, s.pool, id)
	if errors.Is(err, saga.ErrNotFound) {
		return nil, ErrOnboardingNotFound
	}

	if err != nil {
		return nil, err
	}

	return &Onboarding{Saga: instance, Step: s.engine.StepName(instance), History: history, Engine: EngineSaga}, nil
}

// getFromTemporal reads an onboarding from its workflow, in the shape of a saga of the engine.
func (s *onboardingService) getFromTemporal(ctx context.Context, id string) (*Onboarding, error) {
	state, err := s.temporal.State(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrEngineUnavailable, err)
	}

	history := make([]saga.HistoryEntry, 0, len(state.History))
	for _, entry := range state.History {
		history = append(history, saga.HistoryEntry{Step: entry.Step, Action: entry.Action, Detail: entry.Detail, At: entry.At})
	}

	return &Onboarding{
		Saga: &saga.Instance{
			ID: id, Type: sagametrics.OnboardingTemporal, Status: saga.Status(state.Status),
			FailedStep: state.FailedStep, FailureReason: state.FailureReason,
			Data:      saga.Data{keyUserID: state.UserID, keyWalletID: state.WalletID, keyAccountID: state.AccountID},
			CreatedAt: state.CreatedAt, UpdatedAt: state.UpdatedAt,
		},
		Step: state.CurrentStep, History: history, Engine: EngineTemporal,
	}, nil
}

// ApplyEvent applies an answer: to the workflow of the onboarding when it runs on Temporal, as a
// signal, else to the saga engine.
func (s *onboardingService) ApplyEvent(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	if s.temporal != nil && envelope.SagaID != "" {
		owned, err := s.temporal.Owns(ctx, tx, envelope.SagaID)
		if err != nil {
			return err
		}

		if owned {
			return s.temporal.Signal(ctx, envelope.SagaID, answerOf(envelope))
		}
	}

	return s.engine.Handle(ctx, tx, envelope)
}

func (s *onboardingService) Expire(ctx context.Context) (int, error) {
	return s.engine.Expire(ctx, s.pool)
}

func (s *onboardingService) Resume(ctx context.Context, tx pgx.Tx, id string) (*Onboarding, error) {
	return s.operate(id, func() (*saga.Instance, error) { return s.engine.Resume(ctx, tx, id) })
}

func (s *onboardingService) Cancel(ctx context.Context, tx pgx.Tx, id, reason string) (*Onboarding, error) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "no reason given"
	}

	return s.operate(id, func() (*saga.Instance, error) { return s.engine.Cancel(ctx, tx, id, reason) })
}

// operate runs an operation of an operator and translates the errors of the engine.
func (s *onboardingService) operate(id string, operation func() (*saga.Instance, error)) (*Onboarding, error) {
	if uuid.Validate(id) != nil {
		return nil, ErrOnboardingNotFound
	}

	instance, err := operation()

	switch {
	case errors.Is(err, saga.ErrNotFound):
		return nil, ErrOnboardingNotFound
	case errors.Is(err, saga.ErrNotAllowed):
		return nil, fmt.Errorf("%w: %w", ErrNotAllowed, err)
	case err != nil:
		return nil, err
	}

	return &Onboarding{Saga: instance, Step: s.engine.StepName(instance)}, nil
}

// digits keeps the digits of a text, such as the CPF 529.982.247-25.
func digits(text string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsDigit(r) {
			return r
		}

		return -1
	}, text)
}

// validEmail reports whether a text is a bare e-mail address, with a domain that has a dot.
func validEmail(email string) bool {
	address, err := mail.ParseAddress(email)
	if err != nil || address.Address != email || address.Name != "" {
		return false
	}

	at := strings.LastIndex(email, "@")

	return at > 0 && strings.Contains(email[at+1:], ".")
}
