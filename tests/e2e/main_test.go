//go:build e2e

// Package e2e_test runs the end-to-end scenarios of the wallet against the running stack.
package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/tests/stack"
	"github.com/stretchr/testify/require"
)

// The fraud limits the stack runs with during the suite. The fraud rules look at what an account
// did before, and the seeded accounts are the same on every run: with the default of 5 transfers
// in 10 minutes the second run of the suite would be refused. So the limits are set far from
// anything a seeded account does, and yet low enough in number for an account that only one test
// uses to reach them with a handful of transfers (TestFraudRejectsTransfer).
const (
	// transferLimit is the most one transfer may move: far more than the ledger holds.
	transferLimit int64 = 1_000_000_000_000

	// dailyLimit is the most an account may send in a day: reached by three transfers at the limit.
	dailyLimit = 3 * transferLimit

	// velocityLimit is the most transfers an account may make within velocityWindow. A seeded
	// account makes fewer than ten in a run, and two runs do not fit in one window.
	velocityLimit = 20

	// velocityWindow is short, for the transfers of a run to be forgotten before the next one.
	velocityWindow = 20 * time.Second
)

const (
	// startTimeout is how long the stack may take to be ready and seeded. Images that are missing
	// are built in it, so build them before (docs/testing.md) where that takes longer.
	startTimeout = 8 * time.Minute

	// scenarioTimeout is how long one scenario may take, with every saga it starts.
	scenarioTimeout = 2 * time.Minute

	// booksTimeout is how long the stack may take to come to rest once the tests ended.
	booksTimeout = time.Minute
)

// wallet is the stack every test of the package runs against.
var wallet *stack.Stack

// TestMain starts the stack with the limits of the suite and seeds it, runs the tests, checks
// that they left the books sound, and puts the default limits back.
func TestMain(m *testing.M) {
	if err := start(); err != nil {
		fmt.Fprintln(os.Stderr, "e2e: failed to start the stack:", err)

		os.Exit(1)
	}

	code := m.Run()

	if err := finish(); err != nil {
		fmt.Fprintln(os.Stderr, "e2e:", err)

		code = max(code, 1)
	}

	os.Exit(code)
}

// start brings the stack up with the fraud limits of the suite and opens the demo accounts.
// Only the fraud-service is recreated, and only when it was running with other limits.
func start() error {
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()

	var err error

	wallet, err = stack.New(ctx)
	if err != nil {
		return err
	}

	err = wallet.Up(ctx, map[string]string{
		"FRAUD_MAX_TRANSFER_AMOUNT":    strconv.FormatInt(transferLimit, 10),
		"FRAUD_DAILY_LIMIT":            strconv.FormatInt(dailyLimit, 10),
		"FRAUD_VELOCITY_MAX_TRANSFERS": strconv.Itoa(velocityLimit),
		"FRAUD_VELOCITY_WINDOW":        velocityWindow.String(),
	})
	if err != nil {
		return err
	}

	return wallet.Seed(ctx)
}

// finish checks the books once every test ended, whatever the tests did, and then puts the
// default fraud limits back, so the stack is left as "docker compose up -d" starts it.
func finish() error {
	ctx, cancel := context.WithTimeout(context.Background(), booksTimeout)
	defer cancel()

	books := wallet.SoundBooks(ctx)

	ctx, cancel = context.WithTimeout(context.Background(), startTimeout)
	defer cancel()

	return errors.Join(books, wallet.Up(ctx, nil))
}

// scenario returns the context of one scenario, which ends with the test or after scenarioTimeout.
func scenario(t *testing.T) context.Context {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), scenarioTimeout)
	t.Cleanup(cancel)

	return ctx
}

// transfer starts a transfer in BRL under a key of its own and waits for its saga to end.
func transfer(ctx context.Context, t *testing.T, from, to string, amount int64) stack.Transfer {
	t.Helper()

	accepted, err := wallet.Transfers.Start(ctx, newKey(), stack.TransferRequest{From: from, To: to, Amount: amount, Currency: brl})
	require.NoError(t, err, "Failed to start the transfer")

	return final(ctx, t, accepted.TransferID)
}

// final waits for the saga of a transfer to end.
func final(ctx context.Context, t *testing.T, transferID string) stack.Transfer {
	t.Helper()

	ended, err := wallet.Transfers.WaitFinal(ctx, transferID)
	require.NoError(t, err, "The transfer did not reach a final state")

	return ended
}
