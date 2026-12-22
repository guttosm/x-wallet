//go:build e2e

package e2e_test

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/tests/stack"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// brl is the currency of every transfer of the suite.
const brl = "BRL"

// The seeded accounts (README.md) and what each one is to the suite. The tests run at the same
// time and the accounts outlive a run, so an account whose balance a test asserts belongs to that
// test alone, and a test that takes money from an account gives it back.
const (
	// counterparty is the other end of the scenarios. Several tests move it at once: what a
	// transfer did to it is read from its statement, and its balance is never asserted.
	counterparty = "acc-001"

	// payer belongs to TestTransferCompletes.
	payer = "acc-003"

	// repeatedPayer belongs to TestIdempotencyKeyStartsOneTransfer.
	repeatedPayer = "acc-002"

	// emptyAccount holds nothing, and no test sends money to it.
	emptyAccount = "acc-empty"

	// blockedAccount cannot receive money.
	blockedAccount = "acc-blocked"

	// dollarAccount holds USD.
	dollarAccount = "acc-usd"
)

// The reasons the services give for a transfer that fails (docs/fraud.md and docs/ledger.md).
const (
	reasonTransferLimit     = "transfer limit exceeded"
	reasonDailyLimit        = "daily limit exceeded"
	reasonVelocity          = "too many transfers in a short period"
	reasonInsufficientFunds = "insufficient funds"
	reasonBlocked           = "destination account is blocked"
	reasonUnknown           = "destination account not found"
	reasonCurrency          = "destination account does not hold BRL"
)

// The steps of a saga in the ledger and the sides of a posting, as the statement names them.
const (
	stepDebit    = "DEBIT"
	stepCredit   = "CREDIT"
	stepReversal = "REVERSAL"
	sideDebit    = "DEBIT"
	sideCredit   = "CREDIT"
)

// movement is what a statement says one step of a saga did to an account.
type movement struct {
	Step   string
	Side   string
	Amount int64
}

// TestTransferCompletes is the happy path: the money leaves the source, crosses the transit
// account and reaches the destination, and the transfer ends COMPLETED.
func TestTransferCompletes(t *testing.T) {
	t.Parallel()

	const amount int64 = 1234

	ctx := scenario(t)
	before := balance(ctx, t, payer)

	sent := transfer(ctx, t, payer, counterparty, amount)

	assert.Equal(t, stack.StatusCompleted, sent.Status)
	assert.Empty(t, sent.FailureReason)
	assert.Equal(t, completedTimeline(), sent.Timeline)
	assert.Equal(t, []movement{{stepDebit, sideDebit, amount}}, movements(ctx, t, payer, sent.ID))
	assert.Equal(t, []movement{{stepCredit, sideCredit, amount}}, movements(ctx, t, counterparty, sent.ID))
	assert.Equal(t, before-amount, balance(ctx, t, payer), "The source must be debited by exactly the amount")

	// The way back is a second happy path, seen from the destination, and it leaves the payer
	// with what it had for the next run
	returned := transfer(ctx, t, counterparty, payer, amount)

	assert.Equal(t, stack.StatusCompleted, returned.Status)
	assert.Empty(t, returned.FailureReason)
	assert.Equal(t, completedTimeline(), returned.Timeline)
	assert.Equal(t, []movement{{stepDebit, sideDebit, amount}}, movements(ctx, t, counterparty, returned.ID))
	assert.Equal(t, []movement{{stepCredit, sideCredit, amount}}, movements(ctx, t, payer, returned.ID))
	assert.Equal(t, before, balance(ctx, t, payer), "The destination must be credited by exactly the amount")
}

// TestFraudRejectsTransfer covers the three fraud rules. Each case sends, from an account that
// nobody else uses, the transfers that take it to a limit and one past it: the fraud-service must
// refuse exactly that one, with the reason of the rule, and nothing may be posted.
//
// The fraud-service does not know the ledger, so it approves the others even though the account
// does not exist; the ledger then refuses them for lack of funds, which keeps the money out of
// the scenario. Approved transfers count for the limits whatever the ledger does (docs/fraud.md).
func TestFraudRejectsTransfer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		amounts []int64
		reason  string
	}{
		{
			name:    "an amount above the transfer limit",
			amounts: []int64{transferLimit, transferLimit + 1},
			reason:  reasonTransferLimit,
		},
		{
			name:    "a total above the daily limit",
			amounts: slices.Repeat([]int64{transferLimit}, int(dailyLimit/transferLimit)+1),
			reason:  reasonDailyLimit,
		},
		{
			name:    "more transfers than the velocity limit",
			amounts: slices.Repeat([]int64{1}, velocityLimit+1),
			reason:  reasonVelocity,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := scenario(t)
			source := newAccount()

			// Every transfer is requested before the first one is waited for: the rules judge a
			// transfer by when it was requested, and the velocity window is short
			ids := make([]string, 0, len(tt.amounts))

			for _, amount := range tt.amounts {
				accepted, err := wallet.Transfers.Start(ctx, newKey(), stack.TransferRequest{From: source, To: counterparty, Amount: amount, Currency: brl})
				require.NoError(t, err, "Failed to start the transfer")

				ids = append(ids, accepted.TransferID)
			}

			var refused []stack.Transfer

			for _, id := range ids {
				ended := final(ctx, t, id)

				assert.Equal(t, stack.StatusRejected, ended.Status, "Transfer %s", id)

				if ended.FailureReason == tt.reason {
					refused = append(refused, ended)

					continue
				}

				assert.Equal(t, reasonInsufficientFunds, ended.FailureReason, "Transfer %s", id)
				requireRejectedByLedger(t, ended)
			}

			require.Len(t, refused, 1, "The rule must refuse exactly the transfer that crosses the limit")
			assert.Equal(t, slices.Max(tt.amounts), refused[0].Amount)
			assert.Equal(t, rejectedByFraudTimeline(tt.reason), refused[0].Timeline)

			requireNoPostings(ctx, t, source, ids...)
			requireNoPostings(ctx, t, counterparty, ids...)
		})
	}
}

// TestInsufficientFundsRejectsTransfer covers the source that cannot pay: the fraud-service
// approves, the ledger refuses the debit, and the transfer ends REJECTED with nothing posted.
func TestInsufficientFundsRejectsTransfer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		from string
	}{
		{name: "a source that holds nothing", from: emptyAccount},
		{name: "a source that does not exist", from: newAccount()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := scenario(t)

			ended := transfer(ctx, t, tt.from, counterparty, 100)

			assert.Equal(t, stack.StatusRejected, ended.Status)
			assert.Equal(t, reasonInsufficientFunds, ended.FailureReason)
			requireRejectedByLedger(t, ended)

			requireNoPostings(ctx, t, tt.from, ended.ID)
			requireNoPostings(ctx, t, counterparty, ended.ID)
		})
	}
}

// TestDestinationFailureReversesTransfer covers the compensation: the source is debited, the
// ledger cannot credit the destination, and the debit is reversed. The transfer ends REVERSED
// with the reason, and the statement of the source shows the debit and its reversal.
func TestDestinationFailureReversesTransfer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		to     string
		reason string
	}{
		{name: "a blocked destination", to: blockedAccount, reason: reasonBlocked},
		{name: "a destination in another currency", to: dollarAccount, reason: reasonCurrency},
		{name: "a destination that does not exist", to: newAccount(), reason: reasonUnknown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			const amount int64 = 700

			ctx := scenario(t)

			ended := transfer(ctx, t, counterparty, tt.to, amount)

			assert.Equal(t, stack.StatusReversed, ended.Status)
			assert.Equal(t, tt.reason, ended.FailureReason)
			assert.Equal(t, reversedTimeline(tt.reason), ended.Timeline)

			// The debit and the reversal are the same amount, so the source is where it was
			assert.Equal(t,
				[]movement{{stepDebit, sideDebit, amount}, {stepReversal, sideCredit, amount}},
				movements(ctx, t, counterparty, ended.ID))

			requireNoPostings(ctx, t, tt.to, ended.ID)
		})
	}
}

// TestIdempotencyKeyStartsOneTransfer sends the same request twice under one Idempotency-Key:
// both answers name the same transfer, and the money moves once.
func TestIdempotencyKeyStartsOneTransfer(t *testing.T) {
	t.Parallel()

	const amount int64 = 321

	ctx := scenario(t)
	before := balance(ctx, t, repeatedPayer)
	key := newKey()
	request := stack.TransferRequest{From: repeatedPayer, To: counterparty, Amount: amount, Currency: brl}

	first, err := wallet.Transfers.Start(ctx, key, request)
	require.NoError(t, err, "Failed to start the transfer")
	assert.False(t, first.Replayed, "The first answer is not a replay")

	second, err := wallet.Transfers.Start(ctx, key, request)
	require.NoError(t, err, "Failed to repeat the request")
	assert.True(t, second.Replayed, "The second answer must be the stored one")
	assert.Equal(t, first.TransferID, second.TransferID)

	// The key belongs to the request it came with: another request under it is refused
	other := request
	other.Amount = amount + 1

	_, err = wallet.Transfers.Start(ctx, key, other)

	var refusal *stack.StatusError

	require.ErrorAs(t, err, &refusal)
	assert.Equal(t, http.StatusConflict, refusal.Status)

	ended := final(ctx, t, first.TransferID)

	assert.Equal(t, stack.StatusCompleted, ended.Status)
	assert.Equal(t, amount, ended.Amount)
	assert.Equal(t, []movement{{stepDebit, sideDebit, amount}}, movements(ctx, t, repeatedPayer, ended.ID))
	assert.Equal(t, []movement{{stepCredit, sideCredit, amount}}, movements(ctx, t, counterparty, ended.ID))
	assert.Equal(t, before-amount, balance(ctx, t, repeatedPayer), "The source must be debited once")

	// The way back leaves the payer with what it had for the next run
	returned := transfer(ctx, t, counterparty, repeatedPayer, amount)

	assert.Equal(t, stack.StatusCompleted, returned.Status)
	assert.Equal(t, before, balance(ctx, t, repeatedPayer))
}

// newKey returns an Idempotency-Key that no other request uses.
func newKey() string {
	return "e2e-" + uuid.NewString()
}

// newAccount returns the id of an account that does not exist in the ledger and that no other
// test uses. The fraud-service keeps the history of any account id it is asked about.
func newAccount() string {
	return "e2e-" + uuid.NewString()
}

// completedTimeline is the timeline of a transfer that went all the way.
func completedTimeline() []stack.Transition {
	return []stack.Transition{
		{To: stack.StatusRequested},
		{From: stack.StatusRequested, To: stack.StatusFraudApproved},
		{From: stack.StatusFraudApproved, To: stack.StatusDebited},
		{From: stack.StatusDebited, To: stack.StatusCompleted},
	}
}

// rejectedByFraudTimeline is the timeline of a transfer the fraud-service refused.
func rejectedByFraudTimeline(reason string) []stack.Transition {
	return []stack.Transition{
		{To: stack.StatusRequested},
		{From: stack.StatusRequested, To: stack.StatusRejected, Reason: reason},
	}
}

// requireRejectedByLedger checks the timeline of a transfer whose source could not pay.
//
// The approval and the refusal come through two topics, so the refusal can arrive first. The
// transfer then goes straight to REJECTED, and the late approval changes nothing (ADR-0014).
func requireRejectedByLedger(t *testing.T, ended stack.Transfer) {
	t.Helper()

	inOrder := []stack.Transition{
		{To: stack.StatusRequested},
		{From: stack.StatusRequested, To: stack.StatusFraudApproved},
		{From: stack.StatusFraudApproved, To: stack.StatusRejected, Reason: reasonInsufficientFunds},
	}
	refusalFirst := []stack.Transition{
		{To: stack.StatusRequested},
		{From: stack.StatusRequested, To: stack.StatusRejected, Reason: reasonInsufficientFunds},
	}

	require.Contains(t, [][]stack.Transition{inOrder, refusalFirst}, ended.Timeline, "Transfer %s", ended.ID)
}

// reversedTimeline is the timeline of a transfer that was debited and then compensated.
func reversedTimeline(reason string) []stack.Transition {
	return []stack.Transition{
		{To: stack.StatusRequested},
		{From: stack.StatusRequested, To: stack.StatusFraudApproved},
		{From: stack.StatusFraudApproved, To: stack.StatusDebited},
		{From: stack.StatusDebited, To: stack.StatusCompensating, Reason: reason},
		{From: stack.StatusCompensating, To: stack.StatusReversed},
	}
}

// balance reads what an account holds.
func balance(ctx context.Context, t *testing.T, accountID string) int64 {
	t.Helper()

	held, err := wallet.Ledger.Balance(ctx, accountID)
	require.NoError(t, err, "Failed to read the balance of %s", accountID)

	return held
}

// movements reads what a transfer did to an account, oldest first.
func movements(ctx context.Context, t *testing.T, accountID, transferID string) []movement {
	t.Helper()

	items, err := wallet.Ledger.SagaItems(ctx, accountID, transferID)
	require.NoError(t, err, "Failed to read the statement of %s", accountID)

	done := make([]movement, 0, len(items))

	for _, item := range items {
		assert.Equal(t, brl, item.Currency, "Entry %s", item.EntryID)

		done = append(done, movement{Step: item.Step, Side: item.Side, Amount: item.Amount})
	}

	return done
}

// requireNoPostings fails the test if any of the transfers wrote to the account. An account that
// does not exist has no postings: the ledger answers 404 for it.
func requireNoPostings(ctx context.Context, t *testing.T, accountID string, transferIDs ...string) {
	t.Helper()

	statement, err := wallet.Ledger.Statement(ctx, accountID)

	var answer *stack.StatusError
	if errors.As(err, &answer) && answer.Status == http.StatusNotFound {
		return
	}

	require.NoError(t, err, "Failed to read the statement of %s", accountID)

	for _, item := range statement {
		require.NotContains(t, transferIDs, item.SagaID, "Transfer %s must not have posted to %s", item.SagaID, accountID)
	}
}
