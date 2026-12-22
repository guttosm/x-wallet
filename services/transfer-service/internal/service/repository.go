package service

import (
	"context"

	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/jackc/pgx/v5"
)

// TransferRepository defines the interface for interacting with the persistent storage of transfers.
type TransferRepository interface {
	// Create stores a new transfer and the transitions it already has.
	//
	//   - tx: the transaction to write in. Nothing is visible until the caller commits it.
	Create(ctx context.Context, tx pgx.Tx, transfer *entity.Transfer) error

	// FindByID retrieves a transfer and its timeline, as they are in a single moment.
	//
	// It returns the transfer, or nil if there is none with this id.
	FindByID(ctx context.Context, id string) (*entity.Transfer, error)

	// FindByIDForUpdate retrieves a transfer and its timeline, and locks the transfer until the
	// transaction ends, so that two events for the same transfer are applied one after the other.
	//
	// It returns the transfer, or nil if there is none with this id.
	FindByIDForUpdate(ctx context.Context, tx pgx.Tx, id string) (*entity.Transfer, error)

	// Update stores the new state of a transfer, and the transitions it went through since it was read.
	//
	//   - readVersion: the version the transfer had when it was read. The transitions after that
	//     many are the ones saved, since a transfer has one transition for each version.
	//
	// It fails if the stored version is not readVersion.
	Update(ctx context.Context, tx pgx.Tx, transfer *entity.Transfer, readVersion int) error
}
