package saga

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// uniqueViolation is the PostgreSQL error code of a row that breaks a UNIQUE constraint.
const uniqueViolation = "23505"

const insertInstance = `
INSERT INTO saga_instances (saga_id, type, current_step, status, data, correlation_id,
                            failed_step, failure_reason, failure_status, attempts, deadline_at,
                            version, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`

const selectInstance = `
SELECT saga_id::TEXT, type, current_step, status, data, correlation_id, failed_step, failure_reason,
       failure_status, attempts, deadline_at, version, created_at, updated_at
FROM saga_instances
WHERE saga_id = $1`

// The version guards against concurrent updates: the row changes only if nobody changed it since it was read.
const updateInstance = `
UPDATE saga_instances
SET current_step = $3, status = $4, data = $5, failed_step = $6, failure_reason = $7,
    failure_status = $8, attempts = $9, deadline_at = $10, version = $11, updated_at = $12
WHERE saga_id = $1 AND version = $2`

const insertHistory = `
INSERT INTO saga_history (saga_id, step, action, detail, event_id, occurred_at)
VALUES ($1, $2, $3, $4, $5, $6)`

const selectHistory = `
SELECT step, action, detail, COALESCE(event_id::TEXT, ''), occurred_at
FROM saga_history
WHERE saga_id = $1
ORDER BY id`

// Locked and skipped, so the replicas of the scheduler share the overdue sagas between them.
const selectDue = `
SELECT saga_id::TEXT
FROM saga_instances
WHERE type = $1 AND status IN ('RUNNING', 'COMPENSATING') AND deadline_at < $2
ORDER BY deadline_at
LIMIT $3
FOR UPDATE SKIP LOCKED`

// Querier runs statements: a pool for reads, a transaction for everything that writes.
type Querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// insert stores a new saga.
func insert(ctx context.Context, q Querier, instance *Instance) error {
	data, err := json.Marshal(instance.Data)
	if err != nil {
		return fmt.Errorf("failed to encode the data of saga %s: %w", instance.ID, err)
	}

	_, err = q.Exec(ctx, insertInstance,
		instance.ID, instance.Type, instance.CurrentStep, string(instance.Status), data, instance.CorrelationID,
		instance.FailedStep, instance.FailureReason, string(instance.FailureStatus), instance.Attempts,
		instance.DeadlineAt, instance.Version, instance.CreatedAt, instance.UpdatedAt)

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == uniqueViolation {
		return fmt.Errorf("%w: %s", ErrAlreadyExists, instance.ID)
	}

	if err != nil {
		return fmt.Errorf("failed to store saga %s: %w", instance.ID, err)
	}

	return nil
}

// load reads a saga, or returns nil if there is none with this id.
func load(ctx context.Context, q Querier, id string) (*Instance, error) {
	var (
		instance              Instance
		status, failureStatus string
		data                  []byte
	)

	err := q.QueryRow(ctx, selectInstance, id).Scan(
		&instance.ID, &instance.Type, &instance.CurrentStep, &status, &data, &instance.CorrelationID,
		&instance.FailedStep, &instance.FailureReason, &failureStatus, &instance.Attempts,
		&instance.DeadlineAt, &instance.Version, &instance.CreatedAt, &instance.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to read saga %s: %w", id, err)
	}

	if err := json.Unmarshal(data, &instance.Data); err != nil {
		return nil, fmt.Errorf("failed to decode the data of saga %s: %w", id, err)
	}

	if instance.Data == nil {
		instance.Data = Data{}
	}

	instance.Status = Status(status)
	instance.FailureStatus = Status(failureStatus)
	instance.CreatedAt = instance.CreatedAt.UTC()
	instance.UpdatedAt = instance.UpdatedAt.UTC()

	if instance.DeadlineAt != nil {
		deadline := instance.DeadlineAt.UTC()
		instance.DeadlineAt = &deadline
	}

	return &instance, nil
}

// save writes the changes of a saga, if its version is still the one that was read.
func save(ctx context.Context, q Querier, instance *Instance, readVersion int, now time.Time) error {
	data, err := json.Marshal(instance.Data)
	if err != nil {
		return fmt.Errorf("failed to encode the data of saga %s: %w", instance.ID, err)
	}

	result, err := q.Exec(ctx, updateInstance,
		instance.ID, readVersion, instance.CurrentStep, string(instance.Status), data, instance.FailedStep,
		instance.FailureReason, string(instance.FailureStatus), instance.Attempts, instance.DeadlineAt,
		readVersion+1, now)
	if err != nil {
		return fmt.Errorf("failed to update saga %s: %w", instance.ID, err)
	}

	if result.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s, read at version %d", ErrConcurrentUpdate, instance.ID, readVersion)
	}

	instance.Version = readVersion + 1
	instance.UpdatedAt = now

	return nil
}

// appendHistory records what happened to a saga.
func appendHistory(ctx context.Context, q Querier, sagaID string, entry HistoryEntry) error {
	var eventID any
	if entry.EventID != "" {
		eventID = entry.EventID
	}

	if _, err := q.Exec(ctx, insertHistory, sagaID, entry.Step, entry.Action, entry.Detail, eventID, entry.At); err != nil {
		return fmt.Errorf("failed to record the history of saga %s: %w", sagaID, err)
	}

	return nil
}

// history reads what happened to a saga, oldest first.
func history(ctx context.Context, q Querier, sagaID string) ([]HistoryEntry, error) {
	rows, err := q.Query(ctx, selectHistory, sagaID)
	if err != nil {
		return nil, fmt.Errorf("failed to read the history of saga %s: %w", sagaID, err)
	}

	entries, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (HistoryEntry, error) {
		var entry HistoryEntry

		err := row.Scan(&entry.Step, &entry.Action, &entry.Detail, &entry.EventID, &entry.At)
		entry.At = entry.At.UTC()

		return entry, err
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read the history of saga %s: %w", sagaID, err)
	}

	return entries, nil
}

// due locks the sagas of a type whose deadline passed, for the scheduler.
func due(ctx context.Context, q Querier, sagaType string, now time.Time, limit int) ([]string, error) {
	rows, err := q.Query(ctx, selectDue, sagaType, now, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to find overdue sagas: %w", err)
	}

	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("failed to read overdue sagas: %w", err)
	}

	return ids, nil
}
