// Package service holds the KYC check of the onboarding saga.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/chaos"
	kycv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/kyc/v1"
	onboardingv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/kyc-service/internal/entity"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

// ConsumerName is the consumer group, and the name in the inbox, of the commands of the onboarding.
const ConsumerName = "kyc-service.onboarding-commands"

// ErrInvalidCommand is returned for a command that can never be handled.
var ErrInvalidCommand = errors.New("invalid KYC command")

// Settings shapes the mock provider of the check.
type Settings struct {
	// How long a check takes.
	Latency time.Duration
	// Errors injected before the check: retried by the consumer.
	Faults chaos.Faults
	// The share of checks never answered: the saga resends them after its deadline.
	TimeoutRate float64
	// The source of chance of the timeouts. Nil is random.
	Chance func() float64
}

// KYCService checks the customers of the onboarding saga.
type KYCService interface {
	// Handle answers a VerifyCustomer command, in the transaction of the inbox. Other commands are ignored.
	Handle(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error
}

type kycService struct {
	repo     CheckRepository
	settings Settings
	now      func() time.Time
}

// NewKYCService creates a new instance of KYCService.
func NewKYCService(repo CheckRepository, settings Settings) KYCService {
	if settings.Chance == nil {
		settings.Chance = rand.Float64
	}

	return &kycService{repo: repo, settings: settings, now: func() time.Time { return time.Now().UTC() }}
}

// Handle answers VerifyCustomer.
//
//   - The first command of an onboarding is checked: after the latency of the mock provider, the
//     CPF decides, the decision is stored, and CustomerVerified or CustomerRejected is
//     written to the outbox, all in the transaction of the inbox.
//   - A command sent again, because the saga did not get the answer in time, is answered with the
//     decision already stored: the customer is never checked twice.
//   - With KYC_FAULT_TIMEOUT_RATE a first check can be left unanswered on purpose, as a provider
//     that timed out: nothing is stored or sent, and the saga resends the command after
//     its deadline. With KYC_FAULT_ERROR_RATE it fails with a temporary error, retried by the
//     consumer.
func (s *kycService) Handle(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	if envelope.Type != events.TypeOf(&onboardingv1.VerifyCustomer{}) {
		return nil
	}

	var command onboardingv1.VerifyCustomer
	if err := envelope.DecodePayload(&command); err != nil {
		return retry.Permanent(fmt.Errorf("%w: %w", ErrInvalidCommand, err))
	}

	if uuid.Validate(command.GetOnboardingId()) != nil {
		return retry.Permanent(fmt.Errorf("%w: onboarding_id is not a UUID", ErrInvalidCommand))
	}

	check, err := s.repo.Find(ctx, tx, command.GetOnboardingId())
	if err != nil {
		return err
	}

	if check == nil {
		if s.settings.TimeoutRate > 0 && s.settings.Chance() < s.settings.TimeoutRate {
			slog.WarnContext(ctx, "KYC provider did not answer, on purpose", logger.OnboardingIDKey, command.GetOnboardingId())
			return nil
		}

		if err := s.settings.Faults.Inject(ctx); err != nil {
			return err
		}

		if err := sleep(ctx, s.settings.Latency); err != nil {
			return err
		}

		check = &entity.Check{
			OnboardingID: command.GetOnboardingId(),
			CPFHash:      entity.HashCPF(command.GetCpf()),
			Decision:     entity.Decide(command.GetCpf()),
			CheckedAt:    s.now(),
		}

		if err := s.repo.Save(ctx, tx, *check); err != nil {
			return err
		}

		outcome := logger.Success
		if !check.Decision.Verified {
			outcome = logger.Failure
		}

		logger.Decision(ctx, "kyc.decision", outcome, check.Decision.Code(),
			slog.String(logger.OnboardingIDKey, check.OnboardingID))
	}

	var answer proto.Message = &kycv1.CustomerVerified{OnboardingId: check.OnboardingID}
	if !check.Decision.Verified {
		answer = &kycv1.CustomerRejected{OnboardingId: check.OnboardingID, Reason: check.Decision.Reason}
	}

	reply, err := events.New(envelope.Next(check.OnboardingID), answer)
	if err != nil {
		return retry.Permanent(fmt.Errorf("failed to build the answer: %w", err))
	}

	return outbox.Add(ctx, tx, events.AggregateKYC, reply)
}

// sleep waits like a provider called over the network, or until ctx ends.
func sleep(ctx context.Context, latency time.Duration) error {
	if latency <= 0 {
		return nil
	}

	timer := time.NewTimer(latency)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
