// Package service opens, blocks and unblocks the wallets of the customers.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	onboardingv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	walletv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/wallet/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/wallet-service/internal/entity"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

// ConsumerName is the consumer group, and the name in the inbox, of the commands of the onboarding.
const ConsumerName = "wallet-service.onboarding-commands"

// ReasonForcedFailure is why a wallet is refused on purpose.
const ReasonForcedFailure = "wallet creation failed on purpose"

// Errors of the service.
var (
	// ErrWalletNotFound is returned for a wallet that does not exist.
	ErrWalletNotFound = errors.New("wallet not found")

	// ErrInvalidCommand is returned for a command that can never be handled.
	ErrInvalidCommand = errors.New("invalid wallet command")
)

// Failure decides which wallets are refused on purpose, to show the compensation of the
// onboarding end to end.
type Failure struct {
	// Refuse every wallet (WALLET_FORCE_FAILURE).
	Always bool
	// Refuse the wallets of customers whose name contains it, ignoring case
	// (WALLET_FAILURE_MARKER). Empty refuses none by name.
	Marker string
}

// refuses reports whether the wallet of a customer is refused on purpose.
func (f Failure) refuses(name string) bool {
	return f.Always || (f.Marker != "" && strings.Contains(strings.ToLower(name), strings.ToLower(f.Marker)))
}

// WalletService opens and changes the wallets.
type WalletService interface {
	// Handle answers CreateWallet, in the transaction of the inbox. Other commands are ignored.
	Handle(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error
	// Get reads a wallet.
	Get(ctx context.Context, tx pgx.Tx, id string) (*entity.Wallet, error)
	// Block blocks a wallet and announces it.
	Block(ctx context.Context, tx pgx.Tx, id, reason string) (*entity.Wallet, error)
	// Unblock unblocks a wallet and announces it.
	Unblock(ctx context.Context, tx pgx.Tx, id string) (*entity.Wallet, error)
}

type walletService struct {
	repo    WalletRepository
	failure Failure
	now     func() time.Time
}

// NewWalletService creates a new instance of WalletService.
func NewWalletService(repo WalletRepository, failure Failure) WalletService {
	return &walletService{repo: repo, failure: failure, now: func() time.Time { return time.Now().UTC() }}
}

// Handle answers CreateWallet.
//
//   - The wallet of an onboarding is looked for first: a command sent again by the saga gets
//     WalletCreated for the wallet already open, and nothing is opened twice.
//   - A new wallet is ACTIVE, with the ledger account wal-<wallet id>; WalletCreated carries both,
//     and the ledger opens the account from it.
//   - A customer the failure settings name gets WalletCreationFailed instead, and the
//     onboarding deprovisions their identity.
func (s *walletService) Handle(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	if envelope.Type != events.TypeOf(&onboardingv1.CreateWallet{}) {
		return nil
	}

	var command onboardingv1.CreateWallet
	if err := envelope.DecodePayload(&command); err != nil {
		return retry.Permanent(fmt.Errorf("%w: %w", ErrInvalidCommand, err))
	}

	wallet, err := s.repo.FindByOnboarding(ctx, tx, command.GetOnboardingId())
	if err != nil {
		return err
	}

	if wallet == nil {
		if s.failure.refuses(command.GetName()) {
			logger.Decision(ctx, "wallet.opened", logger.Failure, "forced_failure",
				slog.String(logger.OnboardingIDKey, command.GetOnboardingId()))

			return s.answer(ctx, tx, envelope, command.GetOnboardingId(),
				&walletv1.WalletCreationFailed{OnboardingId: command.GetOnboardingId(), Reason: ReasonForcedFailure})
		}

		currency := command.GetCurrency()
		if currency == "" {
			currency = "BRL"
		}

		wallet, err = entity.NewWallet(command.GetOnboardingId(), command.GetUserId(), currency, s.now())
		if errors.Is(err, entity.ErrInvalidWallet) {
			return retry.Permanent(fmt.Errorf("%w: %w", ErrInvalidCommand, err))
		}

		if err != nil {
			return err
		}

		if err := s.repo.Create(ctx, tx, wallet); err != nil {
			return err
		}

		logger.Decision(ctx, "wallet.opened", logger.Success, "",
			slog.String(logger.WalletIDKey, wallet.ID),
			slog.String(logger.OnboardingIDKey, wallet.OnboardingID),
			slog.String(logger.CurrencyKey, wallet.Currency))
	}

	return s.answer(ctx, tx, envelope, wallet.OnboardingID, &walletv1.WalletCreated{
		OnboardingId: wallet.OnboardingID, WalletId: wallet.ID, AccountId: wallet.AccountID,
		UserId: wallet.UserID, Currency: wallet.Currency,
	})
}

func (s *walletService) Get(ctx context.Context, tx pgx.Tx, id string) (*entity.Wallet, error) {
	if uuid.Validate(id) != nil {
		return nil, ErrWalletNotFound
	}

	wallet, err := s.repo.FindByID(ctx, tx, id)
	if err != nil {
		return nil, err
	}

	if wallet == nil {
		return nil, ErrWalletNotFound
	}

	return wallet, nil
}

// Block blocks a wallet.
//
// WalletBlocked is written with the change: the ledger blocks the account, so a transfer to it
// fails at the credit and is reversed. Blocking a blocked wallet announces nothing.
func (s *walletService) Block(ctx context.Context, tx pgx.Tx, id, reason string) (*entity.Wallet, error) {
	return s.change(ctx, tx, id, "wallet.blocked", func(wallet *entity.Wallet) (proto.Message, error) {
		changed, err := wallet.Block(reason, s.now())
		if err != nil || !changed {
			return nil, err
		}

		return &walletv1.WalletBlocked{WalletId: wallet.ID, AccountId: wallet.AccountID, Reason: wallet.BlockReason}, nil
	})
}

// Unblock unblocks a wallet, announcing WalletUnblocked when it was blocked.
func (s *walletService) Unblock(ctx context.Context, tx pgx.Tx, id string) (*entity.Wallet, error) {
	return s.change(ctx, tx, id, "wallet.unblocked", func(wallet *entity.Wallet) (proto.Message, error) {
		if !wallet.Unblock(s.now()) {
			return nil, nil
		}

		return &walletv1.WalletUnblocked{WalletId: wallet.ID, AccountId: wallet.AccountID}, nil
	})
}

// change locks a wallet, changes it, and writes the change with the event that announces it.
//
//   - decision: the name of the line that says it. A change that changed nothing writes none.
func (s *walletService) change(ctx context.Context, tx pgx.Tx, id, decision string, apply func(*entity.Wallet) (proto.Message, error)) (*entity.Wallet, error) {
	if uuid.Validate(id) != nil {
		return nil, ErrWalletNotFound
	}

	wallet, err := s.repo.FindForUpdate(ctx, tx, id)
	if err != nil {
		return nil, err
	}

	if wallet == nil {
		return nil, ErrWalletNotFound
	}

	event, err := apply(wallet)
	if err != nil || event == nil {
		return wallet, err
	}

	if err := s.repo.UpdateStatus(ctx, tx, wallet); err != nil {
		return nil, err
	}

	correlationID := logger.CorrelationID(ctx)
	if correlationID == "" {
		correlationID = wallet.ID
	}

	envelope, err := events.New(events.Metadata{AggregateID: wallet.ID, CorrelationID: correlationID, SagaID: wallet.ID}, event)
	if err != nil {
		return nil, err
	}

	if err := outbox.Add(ctx, tx, events.AggregateWallet, envelope); err != nil {
		return nil, err
	}

	// The reason of a block is what an operator typed: it stays in the database and in the event
	logger.Decision(ctx, decision, logger.Success, "",
		slog.String(logger.WalletIDKey, wallet.ID),
		slog.String(logger.OnboardingIDKey, wallet.OnboardingID))

	return wallet, nil
}

// answer writes the answer of a command, keyed by the onboarding so it stays in order with its saga.
func (s *walletService) answer(ctx context.Context, tx pgx.Tx, command *events.Envelope, onboardingID string, message proto.Message) error {
	reply, err := events.New(command.Next(onboardingID), message)
	if err != nil {
		return retry.Permanent(fmt.Errorf("failed to build the answer: %w", err))
	}

	return outbox.Add(ctx, tx, events.AggregateWallet, reply)
}
