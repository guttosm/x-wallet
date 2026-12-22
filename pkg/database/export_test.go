package database

import (
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/trace"
)

// OperationOf and PoolConfig expose operationOf and poolConfig to the tests.
var (
	OperationOf = operationOf
	PoolConfig  = poolConfig
)

// NewQueryTracer returns the tracer ConnectPostgresContext installs, sending its spans to provider.
func NewQueryTracer(database string, provider trace.TracerProvider) pgx.QueryTracer {
	return &queryTracer{database: database, provider: provider}
}
