package service_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
	"github.com/guttosm/x-wallet/services/transfer-service/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var cmd = service.RequestTransfer{
	SourceAccountID:      "acc-source",
	DestinationAccountID: "acc-destination",
	Amount:               1500,
	Currency:             "BRL",
}

func newService(t *testing.T) (service.TransferService, *pgxpool.Pool) {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)

	return service.NewTransferService(postgres.NewTransferRepository(pool)), pool
}

func count(t *testing.T, pool *pgxpool.Pool, table string) int {
	t.Helper()

	var n int
	require.NoError(t, pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n))

	return n
}

// request runs the service in a transaction, and commits it, as the idempotency middleware does.
func request(ctx context.Context, t *testing.T, svc service.TransferService, pool *pgxpool.Pool, cmd service.RequestTransfer) (*entity.Transfer, error) {
	t.Helper()

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	transfer, err := svc.Request(ctx, tx, cmd)
	if err != nil {
		return nil, err
	}

	require.NoError(t, tx.Commit(ctx))

	return transfer, nil
}

func TestRequest_SavesTheTransferAndAnnouncesIt(t *testing.T) {
	t.Parallel()

	svc, pool := newService(t)
	ctx := logger.WithCorrelationID(context.Background(), "req-123")

	transfer, err := request(ctx, t, svc, pool, cmd)

	require.NoError(t, err)
	assert.Equal(t, entity.TransferRequested, transfer.Status)
	assert.WithinDuration(t, time.Now(), transfer.CreatedAt, time.Minute)

	// The transfer is saved, with the first step of its timeline
	assert.Equal(t, 1, count(t, pool, "transfers"))
	assert.Equal(t, 1, count(t, pool, "transfer_transitions"))

	found, err := svc.Get(context.Background(), transfer.ID)
	require.NoError(t, err)
	assert.Equal(t, transfer, found)

	// And the event that tells the saga about it is waiting in the outbox
	var (
		aggregateType, aggregateID, eventType string
		payload                               []byte
		publishedAt                           *time.Time
	)
	require.NoError(t, pool.QueryRow(context.Background(),
		"SELECT aggregate_type, aggregate_id, event_type, payload, published_at FROM outbox").
		Scan(&aggregateType, &aggregateID, &eventType, &payload, &publishedAt))

	assert.Equal(t, "transfer", aggregateType)
	assert.Equal(t, transfer.ID, aggregateID)
	assert.Equal(t, "TransferRequested", eventType)
	assert.Nil(t, publishedAt, "The relay publishes it, the service does not")
	assert.Equal(t, "wallet.transfer.events", events.Topic(aggregateType))

	// The event the service publishes respects the schema of TransferRequested, exactly
	envelope := contracttest.Conforms(t, payload)
	assert.Equal(t, transfer.ID, envelope.AggregateID)
	assert.Equal(t, transfer.ID, envelope.SagaID)
	assert.Equal(t, "req-123", envelope.CorrelationID, "The event carries the correlation id of the request")
	assert.Empty(t, envelope.CausationID, "A request, not an event, caused it")
	assert.Equal(t, 1, envelope.Version)

	var requested transferv1.TransferRequested
	require.NoError(t, envelope.DecodePayload(&requested))
	assert.Equal(t, transfer.ID, requested.GetTransferId())
	assert.Equal(t, "acc-source", requested.GetSourceAccountId())
	assert.Equal(t, "acc-destination", requested.GetDestinationAccountId())
	assert.EqualValues(t, 1500, requested.GetAmount())
	assert.Equal(t, "BRL", requested.GetCurrency())

	// Money travels as a string in the JSON of the payload
	var raw struct {
		Payload map[string]any `json:"payload"`
	}
	require.NoError(t, json.Unmarshal(payload, &raw))
	assert.Equal(t, "1500", raw.Payload["amount"])
}

func TestRequest_WithoutCorrelationIDFallsBackToTheTransferID(t *testing.T) {
	t.Parallel()

	svc, pool := newService(t)

	transfer, err := request(context.Background(), t, svc, pool, cmd)
	require.NoError(t, err)

	var payload []byte
	require.NoError(t, pool.QueryRow(context.Background(), "SELECT payload FROM outbox").Scan(&payload))

	envelope, err := events.Parse(payload)
	require.NoError(t, err)
	assert.Equal(t, transfer.ID, envelope.CorrelationID)
}

func TestRequest_InvalidTransferWritesNothing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cmd  service.RequestTransfer
	}{
		{name: "same account", cmd: service.RequestTransfer{SourceAccountID: "a", DestinationAccountID: "a", Amount: 1, Currency: "BRL"}},
		{name: "zero amount", cmd: service.RequestTransfer{SourceAccountID: "a", DestinationAccountID: "b", Amount: 0, Currency: "BRL"}},
		{name: "currency that is not a code", cmd: service.RequestTransfer{SourceAccountID: "a", DestinationAccountID: "b", Amount: 1, Currency: "real"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// The tables are counted, so each case has a database of its own
			svc, pool := newService(t)

			_, err := request(context.Background(), t, svc, pool, tt.cmd)

			assert.ErrorIs(t, err, entity.ErrInvalidTransfer)
			assert.Zero(t, count(t, pool, "transfers"))
			assert.Zero(t, count(t, pool, "outbox"))
		})
	}
}

func TestRequest_TransferAndEventStayOrGoTogether(t *testing.T) {
	t.Parallel()

	svc, pool := newService(t)
	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)

	_, err = svc.Request(ctx, tx, cmd)
	require.NoError(t, err)

	// The caller changes its mind: neither the transfer nor the event may remain
	require.NoError(t, tx.Rollback(ctx))

	assert.Zero(t, count(t, pool, "transfers"))
	assert.Zero(t, count(t, pool, "transfer_transitions"))
	assert.Zero(t, count(t, pool, "outbox"))
}

func TestRequest_EachTransferHasItsOwnIDAndEvent(t *testing.T) {
	t.Parallel()

	svc, pool := newService(t)

	first, err := request(context.Background(), t, svc, pool, cmd)
	require.NoError(t, err)
	second, err := request(context.Background(), t, svc, pool, cmd)
	require.NoError(t, err)

	assert.NotEqual(t, first.ID, second.ID)
	assert.Equal(t, 2, count(t, pool, "transfers"))
	assert.Equal(t, 2, count(t, pool, "outbox"))
}

func TestGet(t *testing.T) {
	t.Parallel()

	svc, pool := newService(t)

	created, err := request(context.Background(), t, svc, pool, cmd)
	require.NoError(t, err)

	// The cases only read, each by its own id, so they share the database
	tests := []struct {
		name    string
		id      string
		wantErr error
	}{
		{name: "existing transfer", id: created.ID},
		{name: "unknown transfer", id: uuid.NewString(), wantErr: service.ErrTransferNotFound},
		{name: "id that is not a UUID", id: "not-a-uuid", wantErr: service.ErrTransferNotFound},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			found, err := svc.Get(context.Background(), tt.id)

			if tt.wantErr != nil {
				assert.ErrorIs(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.id, found.ID)
		})
	}
}
