// Package service creates, disables and completes the logins of the onboarding saga.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/aftercommit"
	identityv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/identity/v1"
	onboardingv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	walletv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/wallet/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/identity-service/internal/keycloak"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

// ConsumerName is the consumer group, and the name in the inbox, of the events the service reads.
const ConsumerName = "identity-service.events"

// CustomerRole is the realm role every onboarded customer gets.
const CustomerRole = "customer"

// The attributes the service sets on a user.
const (
	// AttributeExternalID is the onboarding that created the user.
	AttributeExternalID = "external_id"

	// AttributeWalletID and AttributeAccountID are set once the wallet exists. The
	// account_id reaches the tokens, and the APIs let a customer move money only from it.
	AttributeWalletID  = "wallet_id"
	AttributeAccountID = "account_id"
)

// ReasonEmailTaken is why a login cannot be created for an e-mail another user has.
const ReasonEmailTaken = "e-mail already registered"

// The reasons of the lines identity.provisioned and identity.deprovisioned.
const (
	reasonEmailTaken = "email_taken"

	// The login was as asked already: the command was sent again, or an earlier attempt changed
	// Keycloak and then failed
	reasonAlreadyProvisioned   = "already_provisioned"
	reasonAlreadyDeprovisioned = "already_deprovisioned"

	// The onboarding never got a login
	reasonNoLogin = "no_login"
)

// ErrInvalidEvent is returned for an event that can never be handled.
var ErrInvalidEvent = errors.New("invalid identity event")

// Directory is what the service needs of the identity provider. keycloak.Client implements it.
type Directory interface {
	FindByUsername(ctx context.Context, username string) (*keycloak.User, error)
	Create(ctx context.Context, user keycloak.User) (string, error)
	AssignRealmRole(ctx context.Context, userID, role string) error
	Disable(ctx context.Context, userID string) error
	SetAttributes(ctx context.Context, userID string, attributes map[string]string) error
}

// IdentityService handles the events of the onboarding that concern logins.
type IdentityService interface {
	// Handle handles ProvisionIdentity, DeprovisionIdentity and WalletCreated, in the transaction of the inbox. Other events are ignored.
	Handle(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error
}

type identityService struct {
	directory Directory
}

// NewIdentityService creates a new instance of IdentityService.
func NewIdentityService(directory Directory) IdentityService {
	return &identityService{directory: directory}
}

// Handle dispatches an event to what handles it.
//
//   - The calls to Keycloak are made before the answer is written to the outbox, and are
//     idempotent, so an event delivered again does them again harmlessly: the user is found before
//     it is created, disabling a disabled user changes nothing, attributes are set to the same
//     values.
//   - Keycloak being unreachable is a temporary error: the event is retried with backoff.
func (s *identityService) Handle(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	switch envelope.Type {
	case events.TypeOf(&onboardingv1.ProvisionIdentity{}):
		return s.provision(ctx, tx, envelope)
	case events.TypeOf(&onboardingv1.DeprovisionIdentity{}):
		return s.deprovision(ctx, tx, envelope)
	case events.TypeOf(&walletv1.WalletCreated{}):
		return s.recordWallet(ctx, tx, envelope)
	default:
		return nil
	}
}

// provision creates the login of a customer.
//
//   - The username is the onboarding id, so the user is looked for before it is created: a command
//     sent again finds the user the first one created (idempotent by external_id).
//   - The user gets the realm role customer and the attribute external_id.
//   - An e-mail another user has is a refusal: IdentityProvisionFailed, and the saga ends FAILED.
func (s *identityService) provision(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	var command onboardingv1.ProvisionIdentity
	if err := decode(envelope, &command, command.GetOnboardingId); err != nil {
		return err
	}

	onboardingID := command.GetOnboardingId()

	user, err := s.directory.FindByUsername(ctx, onboardingID)
	if err != nil {
		return classify(err)
	}

	var userID, reason string
	if user != nil {
		userID, reason = user.ID, reasonAlreadyProvisioned
	} else {
		first, last := splitName(command.GetName())

		userID, err = s.directory.Create(ctx, keycloak.User{
			Username: onboardingID, Email: strings.ToLower(command.GetEmail()),
			FirstName: first, LastName: last, Enabled: true,
			Attributes: map[string][]string{AttributeExternalID: {onboardingID}},
		})

		if errors.Is(err, keycloak.ErrConflict) {
			// Someone else has the e-mail: the customer cannot be onboarded with it
			logger.Decision(ctx, "identity.provisioned", logger.Failure, reasonEmailTaken,
				slog.String(logger.OnboardingIDKey, onboardingID))

			return s.answer(ctx, tx, envelope, &identityv1.IdentityProvisionFailed{OnboardingId: onboardingID, Reason: ReasonEmailTaken})
		}

		if err != nil {
			return classify(err)
		}
	}

	if err := s.directory.AssignRealmRole(ctx, userID, CustomerRole); err != nil {
		return classify(err)
	}

	logger.Decision(ctx, "identity.provisioned", logger.Success, reason,
		slog.String(logger.OnboardingIDKey, onboardingID), slog.String(logger.UserIDKey, userID))

	return s.answer(ctx, tx, envelope, &identityv1.IdentityProvisioned{OnboardingId: onboardingID, UserId: userID})
}

// deprovision undoes provision when a later step of the onboarding failed.
//
// The user is disabled, not deleted: it keeps a trace of the onboarding that failed, and the e-mail
// stays taken until an operator decides. A user that does not exist is fine: the identity step may
// never have run.
func (s *identityService) deprovision(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	var command onboardingv1.DeprovisionIdentity
	if err := decode(envelope, &command, command.GetOnboardingId); err != nil {
		return err
	}

	onboardingID := command.GetOnboardingId()

	if err := lockLogin(ctx, tx, onboardingID); err != nil {
		return err
	}

	user, err := s.directory.FindByUsername(ctx, onboardingID)
	if err != nil {
		return classify(err)
	}

	userID, reason := command.GetUserId(), reasonNoLogin

	if user != nil {
		userID, reason = user.ID, ""
		if !user.Enabled {
			reason = reasonAlreadyDeprovisioned
		}

		if err := s.directory.Disable(ctx, user.ID); err != nil && !errors.Is(err, keycloak.ErrNotFound) {
			return classify(err)
		}
	}

	// Why the onboarding is undone may be a text an operator typed: its code is in the lines of the
	// onboarding-service, under the same saga_id
	attrs := []slog.Attr{slog.String(logger.OnboardingIDKey, onboardingID)}
	if userID != "" {
		attrs = append(attrs, slog.String(logger.UserIDKey, userID))
	}

	logger.Decision(ctx, "identity.deprovisioned", logger.Success, reason, attrs...)

	return s.answer(ctx, tx, envelope, &identityv1.IdentityDeprovisioned{OnboardingId: onboardingID, UserId: userID})
}

// recordWallet sets the wallet and the account of a customer on their login, so the
// account reaches their tokens. Nothing answers it.
func (s *identityService) recordWallet(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	var created walletv1.WalletCreated
	if err := decode(envelope, &created, created.GetOnboardingId); err != nil {
		return err
	}

	userID := created.GetUserId()
	if userID == "" {
		return retry.Permanent(fmt.Errorf("%w: WalletCreated %s names no user", ErrInvalidEvent, envelope.EventID))
	}

	if err := lockLogin(ctx, tx, created.GetOnboardingId()); err != nil {
		return err
	}

	err := s.directory.SetAttributes(ctx, userID, map[string]string{
		AttributeWalletID: created.GetWalletId(), AttributeAccountID: created.GetAccountId(),
	})

	if errors.Is(err, keycloak.ErrNotFound) {
		aftercommit.Do(ctx, func(context.Context) {
			slog.WarnContext(ctx, "Wallet created for a login that does not exist",
				logger.UserIDKey, userID, logger.WalletIDKey, created.GetWalletId())
		})

		return nil
	}

	if err != nil {
		return classify(err)
	}

	aftercommit.Do(ctx, func(context.Context) {
		slog.InfoContext(ctx, "Wallet recorded on the login",
			logger.UserIDKey, userID, logger.WalletIDKey, created.GetWalletId())
	})

	return nil
}

// lockLogin makes the changes to one login wait for each other, until the transaction ends.
//
// Keycloak has no partial update: a change reads the whole user and writes it back. The wallet and
// the end of an onboarding come from different topics, so without the lock both could read the
// user at once, and recording the wallet could write back a login that was just disabled.
func lockLogin(ctx context.Context, tx pgx.Tx, onboardingID string) error {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "login:"+onboardingID); err != nil {
		return fmt.Errorf("failed to lock the login of onboarding %s: %w", onboardingID, err)
	}

	return nil
}

// answer writes the answer of a command to the outbox, as a reaction to it.
func (s *identityService) answer(ctx context.Context, tx pgx.Tx, command *events.Envelope, message proto.Message) error {
	reply, err := events.New(command.Next(command.AggregateID), message)
	if err != nil {
		return retry.Permanent(fmt.Errorf("failed to build the answer: %w", err))
	}

	return outbox.Add(ctx, tx, events.AggregateIdentity, reply)
}

// decode reads the payload of an event and checks it names an onboarding.
func decode(envelope *events.Envelope, message proto.Message, onboardingID func() string) error {
	if err := envelope.DecodePayload(message); err != nil {
		return retry.Permanent(fmt.Errorf("%w: %w", ErrInvalidEvent, err))
	}

	if uuid.Validate(onboardingID()) != nil {
		return retry.Permanent(fmt.Errorf("%w: onboarding_id is not a UUID", ErrInvalidEvent))
	}

	return nil
}

// classify makes a refusal of Keycloak permanent; anything else, such as Keycloak being down, is retried.
func classify(err error) error {
	if errors.Is(err, keycloak.ErrRefused) {
		return retry.Permanent(err)
	}

	return err
}

// splitName splits a full name in a first name and the rest.
func splitName(name string) (first, last string) {
	fields := strings.Fields(name)
	if len(fields) == 0 {
		return "", ""
	}

	return fields[0], strings.Join(fields[1:], " ")
}
