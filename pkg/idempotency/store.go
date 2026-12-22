package idempotency

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/guttosm/x-wallet/pkg/database"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// stored is the response kept for a key.
type stored struct {
	hash    string
	status  int
	body    []byte
	headers map[string][]string
}

const selectStored = `
SELECT request_hash, status, response, headers
FROM idempotency_keys
WHERE scope = $1 AND key = $2 AND expires_at > now()`

// An expired row is replaced, which is what lets a key be used again after its TTL.
const upsertStored = `
INSERT INTO idempotency_keys (scope, key, request_hash, status, response, headers, expires_at)
VALUES ($1, $2, $3, $4, $5, $6, now() + make_interval(secs => $7))
ON CONFLICT (scope, key) DO UPDATE SET
    request_hash = EXCLUDED.request_hash,
    status       = EXCLUDED.status,
    response     = EXCLUDED.response,
    headers      = EXCLUDED.headers,
    created_at   = now(),
    expires_at   = EXCLUDED.expires_at`

// find returns the response stored for the key, or nil if there is none or it expired.
func find(ctx context.Context, tx pgx.Tx, scope, key string) (*stored, error) {
	var record stored

	err := tx.QueryRow(ctx, selectStored, scope, key).
		Scan(&record.hash, &record.status, &record.body, &record.headers)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	return &record, nil
}

// save stores the response for the key, in the transaction of the request.
func save(ctx context.Context, tx pgx.Tx, scope, key string, record stored, ttl time.Duration) error {
	headers := record.headers
	if headers == nil {
		headers = map[string][]string{}
	}

	body := record.body
	if body == nil {
		body = []byte{}
	}

	_, err := tx.Exec(ctx, upsertStored,
		scope, key, record.hash, record.status, body, headers, ttl.Seconds())

	return err
}

// Keys another replica is deleting are skipped instead of waited for.
const deleteExpired = `
DELETE FROM idempotency_keys
WHERE (scope, key) IN (
    SELECT scope, key
    FROM idempotency_keys
    WHERE expires_at <= $1
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)`

// DeleteExpired removes the keys that are past their TTL.
//
// Expired keys are ignored by the middleware already, so this only frees space.
func DeleteExpired(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	return database.DeleteInBatches(ctx, pool, deleteExpired, time.Now())
}

// hashRequest fingerprints what the client asked for: method, path with query, and body.
func hashRequest(r *http.Request, body []byte) string {
	sum := sha256.New()

	sum.Write([]byte(r.Method + "\n" + r.URL.RequestURI() + "\n"))
	sum.Write(body)

	return hex.EncodeToString(sum.Sum(nil))
}

// lockName is the name of the advisory lock of a key. The length of the scope keeps
// two different (scope, key) pairs from making the same name.
func lockName(scope, key string) string {
	return strconv.Itoa(len(scope)) + ":" + scope + key
}

// changedHeaders returns the headers the handler added or changed. Headers set before it
// ran, such as the correlation ID, belong to the request and are not part of the response to replay.
func changedHeaders(before, after http.Header) map[string][]string {
	changed := map[string][]string{}

	for name, values := range after {
		// A cookie belongs to the client that received it, not to whoever repeats the request
		if name == "Set-Cookie" || slices.Equal(before[name], values) {
			continue
		}

		changed[name] = slices.Clone(values)
	}

	return changed
}

// restoreHeaders puts the headers back as they were, to discard what a handler set.
func restoreHeaders(header, before http.Header) {
	clear(header)
	maps.Copy(header, before)
}
