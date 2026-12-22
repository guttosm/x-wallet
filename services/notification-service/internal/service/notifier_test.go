package service_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/notification-service/internal/mail"
	"github.com/guttosm/x-wallet/services/notification-service/internal/service"
	"github.com/guttosm/x-wallet/services/notification-service/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mailer records what it sends, and refuses everything while down.
type mailer struct {
	mu   sync.Mutex
	sent []mail.Message
	down bool
}

func (m *mailer) Send(_ context.Context, message mail.Message) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.down {
		return errors.New("554 transaction failed")
	}

	m.sent = append(m.sent, message)

	return nil
}

func (m *mailer) to() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	result := make([]string, 0, len(m.sent))
	for _, message := range m.sent {
		result = append(result, message.To+": "+message.Subject)
	}

	return result
}

type env struct {
	t        *testing.T
	pool     *pgxpool.Pool
	mailer   *mailer
	notifier *service.Notifier
}

func newEnv(t *testing.T) *env {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
	m := &mailer{}

	return &env{t: t, pool: pool, mailer: m, notifier: service.NewNotifier(pool, m)}
}

// deliver hands the fixture of an event to the notifier, in a transaction, as the inbox does.
func (e *env) deliver(event string) {
	e.t.Helper()

	envelope, err := events.Parse(contracttest.Fixture(e.t, event, 1))
	require.NoError(e.t, err)

	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	require.NoError(e.t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	require.NoError(e.t, e.notifier.Handle(ctx, tx, envelope))
	require.NoError(e.t, tx.Commit(ctx))
}

func (e *env) statuses() map[string]int {
	e.t.Helper()

	rows, err := e.pool.Query(context.Background(), "SELECT status, count(*) FROM emails GROUP BY status")
	require.NoError(e.t, err)

	result := map[string]int{}

	var (
		status string
		count  int
	)

	_, err = pgx.ForEachRow(rows, []any{&status, &count}, func() error {
		result[status] = count
		return nil
	})
	require.NoError(e.t, err)

	return result
}

// Each event asks for the e-mails of the customers it concerns, once.
func TestHandle_QueuesTheEmailsOfAnEvent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		events []string
		want   []string
	}{
		{
			name:   "an onboarding welcomes the customer",
			events: []string{"OnboardingCompleted"},
			want:   []string{"maria@example.com: Bem-vindo à X Wallet, Maria Silva"},
		},
		{
			name:   "a transfer tells the sender and the receiver",
			events: []string{"TransferCompleted"},
			want:   []string{"alice@example.com: Transferência de R$ 15,00 concluída", "bob@example.com: Você recebeu R$ 15,00"},
		},
		{
			name:   "a reversal tells the sender, not the blocked receiver",
			events: []string{"TransferReversed"},
			want:   []string{"alice@example.com: Transferência de R$ 15,00 estornada"},
		},
		{
			// The same event delivered three times
			name:   "a duplicate queues nothing more",
			events: []string{"TransferReversed", "TransferReversed", "TransferReversed"},
			want:   []string{"alice@example.com: Transferência de R$ 15,00 estornada"},
		},
		{
			name:   "events of no notification are ignored",
			events: []string{"VerifyCustomer", "TransferRequested"},
			want:   []string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e := newEnv(t)

			for _, event := range tt.events {
				e.deliver(event)
			}

			sent, err := e.notifier.SendPending(context.Background())
			require.NoError(t, err)

			assert.Equal(t, len(tt.want), sent)
			assert.ElementsMatch(t, tt.want, e.mailer.to())
		})
	}
}

// After an onboarding, the account of the customer is a recipient: their transfers are e-mailed.
func TestHandle_OnboardingMakesTheAccountARecipient(t *testing.T) {
	t.Parallel()

	e := newEnv(t)
	e.deliver("OnboardingCompleted")

	var email string
	require.NoError(t, e.pool.QueryRow(context.Background(),
		"SELECT email FROM recipients WHERE account_id = 'wal-0194f3b0-2b3c-7d4e-9f50-6b7c8d9e0f12'").Scan(&email))
	assert.Equal(t, "maria@example.com", email)
}

// An e-mail is never sent twice.
func TestSendPending_NeverTwice(t *testing.T) {
	t.Parallel()

	t.Run("a sent e-mail is not sent again", func(t *testing.T) {
		t.Parallel()

		e := newEnv(t)
		e.deliver("TransferReversed")

		for range 3 {
			_, err := e.notifier.SendPending(context.Background())
			require.NoError(t, err)
		}

		assert.Len(t, e.mailer.to(), 1)
		assert.Equal(t, map[string]int{"SENT": 1}, e.statuses())
	})

	t.Run("an e-mail a crash left SENDING is not sent again", func(t *testing.T) {
		t.Parallel()

		e := newEnv(t)
		e.deliver("TransferReversed")

		// The sender claimed it and died before confirming it
		_, err := e.pool.Exec(context.Background(), "UPDATE emails SET status = 'SENDING', attempts = 1")
		require.NoError(t, err)

		sent, err := e.notifier.SendPending(context.Background())
		require.NoError(t, err)

		assert.Zero(t, sent)
		assert.Empty(t, e.mailer.to(), "Lost rather than sent twice: a person looks at what stays SENDING")
	})

	t.Run("a refused e-mail is tried again, then given up", func(t *testing.T) {
		t.Parallel()

		e := newEnv(t)
		e.mailer.down = true
		e.deliver("TransferReversed")

		_, err := e.notifier.SendPending(context.Background())
		require.NoError(t, err)
		assert.Equal(t, map[string]int{"PENDING": 1}, e.statuses(), "A refusal means the server did not take it")

		for range 4 {
			_, err := e.notifier.SendPending(context.Background())
			require.NoError(t, err)
		}

		assert.Equal(t, map[string]int{"FAILED": 1}, e.statuses(), "After the last attempt it is FAILED")
	})
}
