package database_test

import (
	"context"
	"errors"
	"testing"

	"github.com/guttosm/x-wallet/pkg/database"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestOperationOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		sql  string
		want string
	}{
		{name: "select", sql: "SELECT 1", want: "SELECT"},
		{name: "leading blank lines", sql: "\n\n  insert into outbox (id) values ($1)", want: "INSERT"},
		{name: "comment lines are skipped", sql: "-- the pending events\n-- oldest first\nSELECT id FROM outbox", want: "SELECT"},
		{name: "common table expression", sql: "WITH pending AS (SELECT 1) SELECT * FROM pending", want: "WITH"},
		{name: "transaction control", sql: "begin", want: "BEGIN"},
		{name: "empty statement", sql: "  \n ", want: "QUERY"},
		{name: "only comments", sql: "-- nothing\n", want: "QUERY"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, database.OperationOf(tt.sql))
		})
	}
}

func TestQueryTracer(t *testing.T) {
	t.Parallel()

	errStatement := errors.New("relation does not exist")

	tests := []struct {
		name       string
		withParent bool
		err        error
		wantSpan   bool
		wantStatus codes.Code
	}{
		{name: "a statement outside a trace gets no span", withParent: false, wantSpan: false},
		{name: "a statement inside a trace gets a child span", withParent: true, wantSpan: true, wantStatus: codes.Unset},
		{name: "no rows is not a failure", withParent: true, err: pgx.ErrNoRows, wantSpan: true, wantStatus: codes.Unset},
		{name: "a failed statement marks its span", withParent: true, err: errStatement, wantSpan: true, wantStatus: codes.Error},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			tracer := database.NewQueryTracer("ledger", provider)

			ctx := context.Background()

			var parent trace.Span
			if tt.withParent {
				ctx, parent = provider.Tracer("test").Start(ctx, "process wallet.fraud.events")
			}

			queryCtx := tracer.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT balance FROM account_balances WHERE account_id = $1", Args: []any{"acc-001"}})
			tracer.TraceQueryEnd(queryCtx, nil, pgx.TraceQueryEndData{Err: tt.err})

			if parent != nil {
				parent.End()
			}

			var queries []sdktrace.ReadOnlySpan
			for _, span := range recorder.Ended() {
				if span.Name() == "postgresql SELECT" {
					queries = append(queries, span)
				}
			}

			if !tt.wantSpan {
				assert.Empty(t, queries)
				return
			}

			require.Len(t, queries, 1)

			span := queries[0]
			assert.Equal(t, trace.SpanKindClient, span.SpanKind())
			assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID(), "The statement is a child of the span of its context")
			assert.Equal(t, tt.wantStatus, span.Status().Code)

			attributes := map[attribute.Key]string{}
			for _, kv := range span.Attributes() {
				attributes[kv.Key] = kv.Value.String()
			}

			assert.Equal(t, "postgresql", attributes["db.system.name"])
			assert.Equal(t, "postgresql", attributes["db.system"])
			assert.Equal(t, "ledger", attributes["db.namespace"])
			assert.Equal(t, "SELECT", attributes["db.operation.name"])
			assert.Equal(t, "SELECT balance FROM account_balances WHERE account_id = $1", attributes["db.query.text"])
			assert.NotContains(t, attributes["db.query.text"], "acc-001", "The arguments are never reported")
		})
	}
}
