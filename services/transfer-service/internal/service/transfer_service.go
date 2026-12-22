// Package service holds the business logic of the transfer-service.
package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/guttosm/x-wallet/pkg/aftercommit"
	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/sagametrics"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/jackc/pgx/v5"
)

// AggregateType is the kind of aggregate a transfer is, and so the name of the topic of its events.
const AggregateType = events.AggregateTransfer

// ErrTransferNotFound is returned when there is no transfer with the id asked for.
var ErrTransferNotFound = errors.New("transfer not found")

// RequestTransfer is what a client asks for when it starts a transfer.
type RequestTransfer struct {
	// The account the money leaves.
	SourceAccountID string
	// The account the money goes to.
	DestinationAccountID string
	// The amount in minor units (cents).
	Amount int64
	// The ISO 4217 code.
	Currency string
}

// TransferService defines the interface for starting and reading transfers.
type TransferService interface {
	// Request accepts a new transfer.
	//
	//   - ctx: the context for the operation. Its correlation id is put in the event.
	//   - tx: the transaction to write in. The caller commits it, and nothing is visible before
	//     that.
	//
	// The error is entity.ErrInvalidTransfer if the data is not valid.
	Request(ctx context.Context, tx pgx.Tx, cmd RequestTransfer) (*entity.Transfer, error)

	// Get retrieves a transfer with its timeline.
	//
	// The error is ErrTransferNotFound if there is none.
	Get(ctx context.Context, id string) (*entity.Transfer, error)

	// ApplyEvent updates a transfer with an event published by the fraud-service or the ledger-service.
	//
	//   - tx: the transaction to write in. The caller commits it.
	//
	// Errors that retrying cannot fix are marked with retry.Permanent.
	ApplyEvent(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error
}

type transferService struct {
	repo TransferRepository
	now  func() time.Time
}

// NewTransferService creates a new instance of TransferService.
func NewTransferService(repo TransferRepository) TransferService {
	return &transferService{repo: repo, now: now}
}

// Request accepts a new transfer.
//
//   - Saves the transfer and the TransferRequested event in the same transaction, through the
//     outbox. The event is published once the transaction commits, and only then, so the rest of
//     the saga never hears about a transfer that was not saved, and a saved transfer is never left
//     unannounced.
//   - The transfer id is the aggregate and the saga id of the event, and the correlation id is the
//     one of the request that asked for it.
//
// The error is entity.ErrInvalidTransfer if the data is not valid.
func (s *transferService) Request(ctx context.Context, tx pgx.Tx, cmd RequestTransfer) (*entity.Transfer, error) {
	transfer, err := entity.NewTransfer(cmd.SourceAccountID, cmd.DestinationAccountID, cmd.Amount, cmd.Currency, s.now())
	if err != nil {
		return nil, err
	}

	if err := s.repo.Create(ctx, tx, transfer); err != nil {
		return nil, err
	}

	correlationID := logger.CorrelationID(ctx)
	if correlationID == "" {
		correlationID = transfer.ID
	}

	envelope, err := events.New(
		events.Metadata{AggregateID: transfer.ID, CorrelationID: correlationID, SagaID: transfer.ID},
		&transferv1.TransferRequested{
			TransferId:           transfer.ID,
			SourceAccountId:      transfer.SourceAccountID,
			DestinationAccountId: transfer.DestinationAccountID,
			Amount:               transfer.Amount,
			Currency:             transfer.Currency,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("failed to build the TransferRequested event: %w", err)
	}

	if err := outbox.Add(ctx, tx, AggregateType, envelope); err != nil {
		return nil, err
	}

	// Counted once the transfer is stored: a request that fails, or is a replay, starts nothing
	aftercommit.Do(ctx, func(ctx context.Context) { sagametrics.Started(ctx, sagametrics.Transfer) })

	// The request has no saga in its context: it starts one
	logDecision(logger.WithSagaID(ctx, transfer.ID), transfer, decisionRequested, logger.Success, "")

	return transfer, nil
}

// Get retrieves a transfer with its timeline.
//
// The error is ErrTransferNotFound if there is none.
func (s *transferService) Get(ctx context.Context, id string) (*entity.Transfer, error) {
	transfer, err := s.repo.FindByID(ctx, id)
	if err != nil {
		return nil, err
	}

	if transfer == nil {
		return nil, ErrTransferNotFound
	}

	return transfer, nil
}

// now is the clock of the service. PostgreSQL keeps microseconds, so the time is cut to that:
// what the service holds in memory, and answers to a client, is then what the database stores.
// It is in UTC, like every time this service records or publishes.
func now() time.Time {
	return time.Now().UTC().Truncate(time.Microsecond)
}
