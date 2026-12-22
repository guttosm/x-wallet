package outbox

import (
	"context"
	"time"

	"github.com/guttosm/x-wallet/pkg/database"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Retention is how long a published event is kept, to follow what a saga did and when.
const Retention = 7 * 24 * time.Hour

// Rows another replica is deleting are skipped instead of waited for.
const deletePublished = `
DELETE FROM outbox
WHERE id IN (
    SELECT id
    FROM outbox
    WHERE published_at < $1
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)`

// DeletePublished removes the events that were published before the retention. An event that is
// still pending is never removed, however old it is.
//
// It returns how many events were deleted.
func DeletePublished(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	return database.DeleteInBatches(ctx, pool, deletePublished, time.Now().Add(-Retention))
}
