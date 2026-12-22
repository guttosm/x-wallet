package testutil

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// listTables lists the tables of the public schema, except the bookkeeping of the migrations.
// Views are left out: they are computed from the tables, which are compared already.
const listTables = `
SELECT table_name FROM information_schema.tables
WHERE table_schema = 'public' AND table_type = 'BASE TABLE' AND table_name <> 'goose_db_version'
ORDER BY table_name`

// DatabaseState is every row of every table of a database, rendered as JSON and sorted, by table
// name. Nothing is left out of a row: generated ids, versions, payloads and timestamps are all in
// it, so two states are equal only if nothing at all was written in between.
type DatabaseState map[string][]string

// Without returns the state with some of its tables left out.
//
// It returns a copy of the state without those tables.
func (s DatabaseState) Without(tables ...string) DatabaseState {
	rest := make(DatabaseState, len(s))

	for table, rows := range s {
		rest[table] = rows
	}

	for _, table := range tables {
		delete(rest, table)
	}

	return rest
}

// Snapshot reads every row of every table of the database, so two moments can be compared.
//
//   - Each row is rendered as JSON, and the rows of a table are sorted, so the snapshot does not
//     depend on the order PostgreSQL returns them in.
//   - Everything is read in one REPEATABLE READ transaction, so the tables are seen at the same
//     moment.
//   - It is how the duplicate tests prove that a repeated delivery or request wrote
//     nothing.
func Snapshot(t *testing.T, pool *pgxpool.Pool) DatabaseState {
	t.Helper()

	ctx := context.Background()

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	require.NoError(t, err, "Failed to begin the snapshot transaction")
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, listTables)
	require.NoError(t, err, "Failed to list the tables")

	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err, "Failed to list the tables")

	state := make(DatabaseState, len(tables))

	for _, table := range tables {
		rows, err := tx.Query(ctx, "SELECT to_jsonb(t)::text FROM "+pgx.Identifier{table}.Sanitize()+" t ORDER BY 1")
		require.NoError(t, err, "Failed to read table %s", table)

		state[table], err = pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err, "Failed to read table %s", table)
	}

	return state
}

// AssertOnlyTableGrew checks that, between two states, one table gained exactly some rows and
// kept the ones it had, and every other table stayed exactly as it was.
//
//   - added: how many rows it must have gained.
func AssertOnlyTableGrew(t *testing.T, before, after DatabaseState, table string, added int) {
	t.Helper()

	assert.Equal(t, before.Without(table), after.Without(table), "Nothing but %s may change", table)
	assert.Subset(t, after[table], before[table], "%s keeps the rows it had", table)
	assert.Len(t, after[table], len(before[table])+added, "%s gains one row for each new one", table)
}
