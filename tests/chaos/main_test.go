//go:build chaos

// Package chaos_test takes parts of the docker-compose stack down while transfers run, brings
// them back, and checks that every saga converges and the books stay sound.
//
// The tests stop, kill and pause containers that every other test uses, so they never run in
// parallel, with each other or with another suite: run them alone, with make test-chaos.
package chaos_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/tests/stack"
)

const (
	// startTimeout is how long the stack may take to be ready and seeded, images built included.
	startTimeout = 8 * time.Minute

	// booksTimeout is how long the stack may take to come to rest once the tests ended.
	booksTimeout = 2 * time.Minute
)

// wallet is the stack every test of the package runs against.
var wallet *stack.Stack

// TestMain starts the stack with fraud limits no test reaches and seeds it, runs the tests,
// checks that the books are sound, and puts the default limits back.
func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	if err := start(); err != nil {
		fmt.Fprintln(os.Stderr, "chaos: failed to start the stack:", err)

		return 1
	}

	code := m.Run()

	if err := finish(); err != nil {
		fmt.Fprintln(os.Stderr, "chaos:", err)

		return max(code, 1)
	}

	return code
}

func start() error {
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()

	var err error

	wallet, err = stack.New(ctx)
	if err != nil {
		return err
	}

	if err := wallet.Up(ctx, stack.NoFraudLimits()); err != nil {
		return err
	}

	return wallet.Seed(ctx)
}

// finish brings back anything a failed test left down, checks the books, and puts the default
// fraud limits back, so the stack is left as "docker compose up -d" starts it.
func finish() error {
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()

	// Up starts what is stopped and the unpause frees what is paused; neither touches what runs
	_ = wallet.Unpause(ctx, stack.Kafka)
	restored := wallet.Up(ctx, stack.NoFraudLimits())

	booksCtx, booksCancel := context.WithTimeout(context.Background(), booksTimeout)
	defer booksCancel()

	return errors.Join(restored, wallet.SoundBooks(booksCtx), wallet.Up(ctx, nil))
}
