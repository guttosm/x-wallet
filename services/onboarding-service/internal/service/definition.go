package service

import (
	"context"
	"strings"
	"time"

	"github.com/guttosm/x-wallet/pkg/aftercommit"
	identityv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/identity/v1"
	kycv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/kyc/v1"
	onboardingv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	walletv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/wallet/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/saga"
	"github.com/guttosm/x-wallet/pkg/sagametrics"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/decisions"
	"google.golang.org/protobuf/proto"
)

// SagaType is the type of the onboarding sagas in saga_instances.
const SagaType = "onboarding"

// The steps of the onboarding, in the order they run.
const (
	StepKYC      = "KYC"
	StepIdentity = "IDENTITY"
	StepWallet   = "WALLET"
	StepNotify   = "NOTIFY"
)

// The keys of the data of an onboarding saga.
const (
	keyID        = "onboarding_id"
	keyName      = "name"
	keyEmail     = "email"
	keyCPF       = "cpf"
	keyCurrency  = "currency"
	keyUserID    = "user_id"
	keyWalletID  = "wallet_id"
	keyAccountID = "account_id"
)

// Definition returns the onboarding saga (ADR-0011):
//
//		KYC → IDENTITY → WALLET → NOTIFY
//
//	  - KYC sends VerifyCustomer. CustomerRejected ends the saga REJECTED: nothing was done yet.
//	  - IDENTITY sends ProvisionIdentity and records the user. Its compensation is DeprovisionIdentity.
//	    IdentityProvisionFailed ends the saga FAILED: KYC has nothing to undo.
//	  - WALLET sends CreateWallet and records the wallet and its account. WalletCreationFailed
//	    deprovisions the identity, then ends the saga FAILED.
//	  - NOTIFY sends OnboardingCompleted, which the notification-service turns into the welcome
//	    e-mail. Nothing answers it: the saga is COMPLETED once it is sent.
func Definition(timeout time.Duration, maxAttempts int) saga.Definition {
	return saga.Definition{
		Type:          SagaType,
		AggregateType: events.AggregateOnboarding,
		Timeout:       timeout,
		MaxAttempts:   maxAttempts,
		Steps: []saga.Step{
			{
				Name: StepKYC,
				Command: func(d saga.Data) (proto.Message, error) {
					return &onboardingv1.VerifyCustomer{OnboardingId: d[keyID], Name: d[keyName], Cpf: d[keyCPF]}, nil
				},
				Succeeded:     events.TypeOf(&kycv1.CustomerVerified{}),
				Failed:        []string{events.TypeOf(&kycv1.CustomerRejected{})},
				FailureStatus: saga.Rejected,
				Reason:        reason(&kycv1.CustomerRejected{}),
			},
			{
				Name: StepIdentity,
				Command: func(d saga.Data) (proto.Message, error) {
					return &onboardingv1.ProvisionIdentity{OnboardingId: d[keyID], Name: d[keyName], Email: d[keyEmail]}, nil
				},
				Succeeded: events.TypeOf(&identityv1.IdentityProvisioned{}),
				Failed:    []string{events.TypeOf(&identityv1.IdentityProvisionFailed{})},
				Record: func(d saga.Data, envelope *events.Envelope) error {
					var answer identityv1.IdentityProvisioned
					if err := envelope.DecodePayload(&answer); err != nil {
						return err
					}

					d[keyUserID] = answer.GetUserId()

					return nil
				},
				Reason: reason(&identityv1.IdentityProvisionFailed{}),
				Compensate: func(d saga.Data, why string) (proto.Message, error) {
					return &onboardingv1.DeprovisionIdentity{OnboardingId: d[keyID], UserId: d[keyUserID], Reason: why}, nil
				},
				Compensated: events.TypeOf(&identityv1.IdentityDeprovisioned{}),
			},
			{
				Name: StepWallet,
				Command: func(d saga.Data) (proto.Message, error) {
					return &onboardingv1.CreateWallet{
						OnboardingId: d[keyID], UserId: d[keyUserID], Name: d[keyName], Currency: d[keyCurrency],
					}, nil
				},
				Succeeded: events.TypeOf(&walletv1.WalletCreated{}),
				Failed:    []string{events.TypeOf(&walletv1.WalletCreationFailed{})},
				Record: func(d saga.Data, envelope *events.Envelope) error {
					var answer walletv1.WalletCreated
					if err := envelope.DecodePayload(&answer); err != nil {
						return err
					}

					d[keyWalletID] = answer.GetWalletId()
					d[keyAccountID] = answer.GetAccountId()

					return nil
				},
				Reason: reason(&walletv1.WalletCreationFailed{}),
			},
			{
				Name: StepNotify,
				Command: func(d saga.Data) (proto.Message, error) {
					return &onboardingv1.OnboardingCompleted{
						OnboardingId: d[keyID], Name: d[keyName], Email: d[keyEmail],
						UserId: d[keyUserID], WalletId: d[keyWalletID], AccountId: d[keyAccountID],
					}, nil
				},
			},
		},
		Rejected: func(d saga.Data, why string) (proto.Message, error) {
			return &onboardingv1.OnboardingRejected{OnboardingId: d[keyID], Reason: why}, nil
		},
		Failed: func(d saga.Data, step, why string) (proto.Message, error) {
			return &onboardingv1.OnboardingFailed{OnboardingId: d[keyID], FailedStep: step, Reason: why}, nil
		},
		Finished: finished,
		Recorded: func(ctx context.Context, instance *saga.Instance, entry saga.HistoryEntry) {
			decisions.Step(ctx, instance.ID, entry.Step, entry.Action, entry.Detail)
		},
	}
}

// finished reports an onboarding that ended, once its ending is committed: a line and the metrics.
func finished(ctx context.Context, instance *saga.Instance) {
	decisions.Ended(ctx, decisions.Ending{
		OnboardingID: instance.ID, Status: instance.Status,
		FailedStep: instance.FailedStep, Reason: instance.FailureReason,
		UserID: instance.Data[keyUserID], WalletID: instance.Data[keyWalletID],
	})
	countEnding(ctx, instance)
}

// countEnding counts an onboarding that ended, once its ending is committed.
func countEnding(ctx context.Context, instance *saga.Instance) {
	outcome := sagametrics.Completed

	switch instance.Status {
	case saga.Rejected:
		outcome = sagametrics.Failed
	case saga.Failed:
		// Only a failure after the identity was created had something to undo
		outcome = sagametrics.Failed
		if instance.FailedStep == StepWallet || instance.FailedStep == StepNotify {
			outcome = sagametrics.Compensated
		}
	case saga.Running, saga.Compensating, saga.Completed:
	}

	reason, took := instance.FailureReason, time.Since(instance.CreatedAt)

	// What an operator writes when cancelling is free text: the tag keeps only that it was cancelled
	if strings.HasPrefix(reason, "cancelled") {
		reason = "cancelled"
	}

	aftercommit.Do(ctx, func(ctx context.Context) {
		sagametrics.Ended(ctx, sagametrics.Onboarding, outcome, reason, took)
	})
}

// reason reads the reason field of a failure event, or names the event when it has none.
func reason(template interface{ GetReason() string }) func(*events.Envelope) string {
	return func(envelope *events.Envelope) string {
		message := proto.Clone(template.(proto.Message))
		if envelope.DecodePayload(message) != nil {
			return envelope.Type
		}

		if why := message.(interface{ GetReason() string }).GetReason(); why != "" {
			return why
		}

		return envelope.Type
	}
}
