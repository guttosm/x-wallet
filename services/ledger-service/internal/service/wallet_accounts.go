package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/guttosm/x-wallet/pkg/aftercommit"
	walletv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/wallet/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/jackc/pgx/v5"
)

// WalletConsumerName names this service as a consumer of the events of the wallet-service.
const WalletConsumerName = "ledger-service.wallet-events"

// ErrAccountNotOpenYet is returned for a block of an account whose WalletCreated was not handled
// yet: the events of a wallet and of its onboarding travel on different keys. It is temporary.
var ErrAccountNotOpenYet = errors.New("account of the wallet not open yet")

// WalletAccounts keeps the accounts of the wallets in step with the wallets.
type WalletAccounts struct {
	repo LedgerRepository
	now  func() time.Time
}

// NewWalletAccounts creates a new instance of WalletAccounts.
func NewWalletAccounts(repo LedgerRepository) *WalletAccounts {
	return &WalletAccounts{repo: repo, now: func() time.Time { return time.Now().UTC().Truncate(time.Microsecond) }}
}

// Apply handles an event of the wallet-service, in the transaction of the inbox.
//
//   - WalletCreated opens the CUSTOMER account of the wallet, in its currency, with no money: from
//     then on it can receive transfers. An account that exists already is kept.
//   - WalletBlocked blocks the account: a credit to it is refused, so a transfer to it is reversed.
//     WalletUnblocked makes it active again. A block of an account not open yet is
//     retried, until WalletCreated is handled.
//   - Other events of the topic are ignored.
//   - An account that is opened or changes status has a line once that commits. An event that changes
//     nothing has none.
//
// The error is a permanent error for an event that can never be applied, or the error of the books.
func (w *WalletAccounts) Apply(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	switch envelope.Type {
	case events.TypeOf(&walletv1.WalletCreated{}):
		var created walletv1.WalletCreated
		if err := envelope.DecodePayload(&created); err != nil {
			return retry.Permanent(err)
		}

		account, err := entity.NewAccount(created.GetAccountId(), entity.AccountCustomer, created.GetCurrency(), w.now())
		if err != nil {
			return retry.Permanent(fmt.Errorf("WalletCreated %s: %w", envelope.EventID, err))
		}

		opened, err := w.repo.EnsureAccount(ctx, tx, account)
		if err != nil {
			return err
		}

		if opened {
			aftercommit.Do(ctx, func(context.Context) {
				slog.InfoContext(ctx, "Account of a wallet opened", logger.WalletIDKey, created.GetWalletId())
			})
		}

		return nil

	case events.TypeOf(&walletv1.WalletBlocked{}):
		var blocked walletv1.WalletBlocked
		if err := envelope.DecodePayload(&blocked); err != nil {
			return retry.Permanent(err)
		}

		return w.setStatus(ctx, tx, blocked.GetWalletId(), blocked.GetAccountId(), (*entity.Account).Block)

	case events.TypeOf(&walletv1.WalletUnblocked{}):
		var unblocked walletv1.WalletUnblocked
		if err := envelope.DecodePayload(&unblocked); err != nil {
			return retry.Permanent(err)
		}

		return w.setStatus(ctx, tx, unblocked.GetWalletId(), unblocked.GetAccountId(), (*entity.Account).Unblock)

	default:
		return nil
	}
}

// setStatus locks the account of a wallet and changes its status.
//
//   - walletID: names the wallet in the log and in the errors, where the account id must not be.
func (w *WalletAccounts) setStatus(ctx context.Context, tx pgx.Tx, walletID, accountID string, change func(*entity.Account)) error {
	account, err := w.repo.FindAccountForUpdate(ctx, tx, accountID)
	if err != nil {
		return err
	}

	if account == nil {
		return fmt.Errorf("%w: wallet %s", ErrAccountNotOpenYet, walletID)
	}

	before := account.Status
	change(account)

	if err := w.repo.SaveAccountStatus(ctx, tx, account); err != nil {
		return err
	}

	if account.Status != before {
		aftercommit.Do(ctx, func(context.Context) {
			slog.InfoContext(ctx, "Account of a wallet changed", logger.WalletIDKey, walletID, "status", account.Status)
		})
	}

	return nil
}
