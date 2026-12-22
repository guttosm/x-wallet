//go:build chaos

package chaos_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/tests/stack"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The seeded accounts (README.md) the scenarios move money between.
const (
	payer          = "acc-001"
	payee          = "acc-002"
	blockedAccount = "acc-blocked"
	brl            = "BRL"
)

const (
	// amount is what each transfer of a scenario moves.
	amount int64 = 100

	// downtime is how long a service or the broker stays down.
	downtime = 5 * time.Second

	// scenarioTimeout covers a scenario: the outage, the recovery and every saga it started. A
	// killed consumer keeps its partitions until Kafka expires its session, 45 s by default.
	scenarioTimeout = 4 * time.Minute
)

// scenario is a batch of transfers from the payer: two of every three go to the payee and must
// complete, the others go to the blocked account and must be reversed.
type scenario struct {
	ids      []string
	reversed map[string]bool

	payerBefore, payeeBefore int64
}

func newScenario(ctx context.Context, t *testing.T) *scenario {
	t.Helper()

	return &scenario{
		reversed:    map[string]bool{},
		payerBefore: balance(ctx, t, payer),
		payeeBefore: balance(ctx, t, payee),
	}
}

// send requests n more transfers.
func (s *scenario) send(ctx context.Context, t *testing.T, n int) {
	t.Helper()

	for range n {
		to := payee
		if len(s.ids)%3 == 0 {
			to = blockedAccount
		}

		accepted, err := wallet.Transfers.Start(ctx, "chaos-"+uuid.NewString(),
			stack.TransferRequest{From: payer, To: to, Amount: amount, Currency: brl})
		require.NoError(t, err, "Failed to start a transfer")

		s.ids = append(s.ids, accepted.TransferID)
		s.reversed[accepted.TransferID] = to == blockedAccount
	}
}

// requireConverged waits for every saga, checks each ended as it should and that exactly the
// completed ones moved money, and gives the payer its money back for the next scenario.
func (s *scenario) requireConverged(ctx context.Context, t *testing.T) {
	t.Helper()

	var moved int64

	for _, id := range s.ids {
		ended, err := wallet.Transfers.WaitFinal(ctx, id)
		require.NoError(t, err, "Transfer %s did not converge", id)

		if s.reversed[id] {
			assert.Equal(t, stack.StatusReversed, ended.Status, "Transfer %s", id)
			continue
		}

		assert.Equal(t, stack.StatusCompleted, ended.Status, "Transfer %s", id)
		moved += amount
	}

	assert.Equal(t, s.payerBefore-moved, balance(ctx, t, payer), "The payer must lose exactly what was completed")
	assert.Equal(t, s.payeeBefore+moved, balance(ctx, t, payee), "The payee must gain exactly what was completed")

	require.NoError(t, wallet.SoundBooks(ctx))

	if moved == 0 {
		return
	}

	back, err := wallet.Transfers.Start(ctx, "chaos-"+uuid.NewString(),
		stack.TransferRequest{From: payee, To: payer, Amount: moved, Currency: brl})
	require.NoError(t, err)

	returned, err := wallet.Transfers.WaitFinal(ctx, back.TransferID)
	require.NoError(t, err)
	require.Equal(t, stack.StatusCompleted, returned.Status, "The money must go back to the payer")
}

// TestServiceDownMidSaga takes a service of the saga down while transfers are running, keeps
// sending transfers while it is down, brings it back, and checks that every saga converges to
// the right outcome and the books are sound. A kill gives the service no chance to
// finish what it was doing; a stop lets it shut down gracefully.
//
//nolint:paralleltest // stops and kills containers of the stack, which every other test uses
func TestServiceDownMidSaga(t *testing.T) {
	tests := []struct {
		name    string
		service stack.Service
		kill    bool
	}{
		{name: "ledger-service killed", service: stack.LedgerService, kill: true},
		{name: "ledger-service stopped", service: stack.LedgerService},
		{name: "fraud-service killed", service: stack.FraudService, kill: true},
		{name: "transfer-service killed", service: stack.TransferService, kill: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), scenarioTimeout)
			defer cancel()

			require.NoError(t, wallet.WaitReady(ctx))

			s := newScenario(ctx, t)

			// Sagas in flight when the service goes down
			s.send(ctx, t, 9)

			if tt.kill {
				require.NoError(t, wallet.Kill(ctx, tt.service))
			} else {
				require.NoError(t, wallet.Stop(ctx, tt.service))
			}

			t.Cleanup(func() { _ = wallet.Start(context.WithoutCancel(ctx), tt.service) })

			// Transfers keep coming while it is down, unless it is the one that takes them
			if tt.service != stack.TransferService {
				s.send(ctx, t, 6)
			}

			time.Sleep(downtime)

			require.NoError(t, wallet.Start(ctx, tt.service))
			require.NoError(t, wallet.WaitReady(ctx, tt.service))

			s.requireConverged(ctx, t)
		})
	}
}

// TestBrokerUnavailable takes Kafka away while transfers are requested: the API keeps accepting
// them and the outbox keeps their events. When Kafka is back every event is published, none is
// lost, and every saga converges. Paused, the broker holds connections open and answers
// nothing; stopped, it refuses them.
//
//nolint:paralleltest // pauses and stops the broker, which every other test uses
func TestBrokerUnavailable(t *testing.T) {
	tests := []struct {
		name       string
		down, back func(context.Context, stack.Service) error
	}{
		{name: "paused", down: wallet.Pause, back: wallet.Unpause},
		{name: "stopped", down: wallet.Stop, back: wallet.Start},
	}

	const transfers = 12

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), scenarioTimeout)
			defer cancel()

			require.NoError(t, wallet.WaitReady(ctx))

			s := newScenario(ctx, t)

			require.NoError(t, tt.down(ctx, stack.Kafka))

			restored := false
			t.Cleanup(func() {
				if !restored {
					_ = tt.back(context.WithoutCancel(ctx), stack.Kafka)
				}
			})

			s.send(ctx, t, transfers)

			// Nothing can be published: every TransferRequested waits in the outbox, and no saga moves
			time.Sleep(downtime)

			pending, err := stack.PendingEventsOf(ctx, stack.TransferService, s.ids...)
			require.NoError(t, err)
			assert.EqualValues(t, transfers, pending, "The outbox must hold every event while the broker is down")

			for _, id := range s.ids {
				current, err := wallet.Transfers.Get(ctx, id)
				require.NoError(t, err)
				assert.Equal(t, stack.StatusRequested, current.Status, "No saga can move without the broker")
			}

			require.NoError(t, tt.back(ctx, stack.Kafka))
			restored = true

			s.requireConverged(ctx, t)

			// Every event of these sagas was published, by every service: none is left behind
			for _, service := range []stack.Service{stack.TransferService, stack.FraudService, stack.LedgerService} {
				pending, err := stack.PendingEventsOf(ctx, service, s.ids...)
				require.NoError(t, err)
				assert.Zero(t, pending, "Events left in the outbox of the %s", service)
			}
		})
	}
}

// balance reads what an account holds.
func balance(ctx context.Context, t *testing.T, accountID string) int64 {
	t.Helper()

	held, err := wallet.Ledger.Balance(ctx, accountID)
	require.NoError(t, err, "Failed to read the balance of %s", accountID)

	return held
}

// TestFlakyFraudCheck runs the saga against a fraud check made slow and unreliable on purpose:
// every event waits 200 ms and one in five fails. The retry policy absorbs it, so every
// saga still converges, none is dead-lettered, and the books are sound. With five attempts an
// event is given up on with a chance of 0.2^5, about 1 in 3000.
//
//nolint:paralleltest // restarts the fraud-service with other settings, which every other test uses
func TestFlakyFraudCheck(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), scenarioTimeout+startTimeout)
	defer cancel()

	settings := stack.NoFraudLimits()
	settings["FRAUD_FAULT_LATENCY"] = "200ms"
	settings["FRAUD_FAULT_ERROR_RATE"] = "0.2"

	require.NoError(t, wallet.Up(ctx, settings))
	t.Cleanup(func() { _ = wallet.Up(context.WithoutCancel(ctx), stack.NoFraudLimits()) })

	s := newScenario(ctx, t)
	s.send(ctx, t, 12)
	s.requireConverged(ctx, t)

	logs, err := wallet.Logs(ctx, stack.FraudService, time.Time{})
	require.NoError(t, err)
	assert.Contains(t, logs, "injected fault", "The faults were on: some checks failed and were retried")
}
