package reconciliation

import (
	"context"
	"time"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
)

// Repository defines the interface for reading the books the way the reconciliation needs them:
// whole, and at one moment.
//
// It only reads, and is kept apart from service.LedgerRepository: the saga writes inside the
// transaction it is given and depends on none of this, and the reconciliation must not be able to
// write.
type Repository interface {
	// ReadBooks reads, for each currency, the numbers a reconciliation compares.
	//
	//   - Every number comes from the same snapshot of the database, so a saga that commits a step
	//     while the books are read is seen entirely before it or entirely after it, never half.
	//   - stuckBefore: a saga in flight that was debited before this moment counts as stuck. The
	//     zero time counts none.
	//
	// It returns the books of each currency that has postings, ordered by currency. Empty for a
	// ledger with no postings.
	ReadBooks(ctx context.Context, stuckBefore time.Time) ([]entity.CurrencyBooks, error)
}
