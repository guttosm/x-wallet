package inbox

import (
	"context"
	"time"

	"github.com/guttosm/x-wallet/pkg/database"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Retention is how long a handled event is remembered. It must be longer than the broker can
// deliver one again: Kafka keeps messages for 7 days by default. A dead letter replayed by hand after
// it is not recognised as a duplicate.
const Retention = 30 * 24 * time.Hour

const deleteProcessed = `
DELETE FROM processed_messages
WHERE (consumer, event_id) IN (
    SELECT consumer, event_id
    FROM processed_messages
    WHERE processed_at < $1
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)`

// DeleteProcessed forgets the events that were handled before the retention.
//
// It returns how many were forgotten.
func DeleteProcessed(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	return database.DeleteInBatches(ctx, pool, deleteProcessed, time.Now().Add(-Retention))
}
