package integration_test

import (
	"context"
	"sync"
	"testing"

	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// seen is what a consumer found in the context of the message it handled.
type seen struct {
	mu            sync.Mutex
	spans         []trace.SpanContext
	correlationID []string
}

func (s *seen) record(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.spans = append(s.spans, trace.SpanContextFromContext(ctx))
	s.correlationID = append(s.correlationID, logger.CorrelationID(ctx))
}

func (s *seen) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.spans)
}

// TestTrace_SagaStepsShareOneTrace follows one saga step across two services through real
// PostgreSQL and Kafka. A request span stores an event in the outbox of the
// first service; its relay publishes it; the second service handles it and, in the same
// transaction, stores its answer in its own outbox; that relay publishes the answer to a third
// consumer. Every span on the way must belong to the trace of the request, each the child of the
// one before, and the correlation id must reach each handler.
//
//nolint:paralleltest // installs a recording tracer provider and the propagator, which the process shares
func TestTrace_SagaStepsShareOneTrace(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

	previousProvider, previousPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		otel.SetTextMapPropagator(previousPropagator)
	})

	brokers := testutil.KafkaBrokers(t)
	requestType, requestTopic := newAggregate(t, brokers, 1)
	answerType, answerTopic := newAggregate(t, brokers, 1)
	firstDB, secondDB := newServiceDB(t), newServiceDB(t)

	startRelay(t, firstDB, brokers)
	startRelay(t, secondDB, brokers)

	var second, third seen

	// The second service answers each request in the transaction of its handler, as the fraud-service does
	startConsumer(t, brokers, newGroup(), requestTopic, func(ctx context.Context, message messaging.Message) error {
		second.record(ctx)

		envelope, err := events.Parse(message.Value)
		if err != nil {
			return err
		}

		answer, err := events.New(envelope.Next(envelope.AggregateID), &transferv1.TransferRequested{
			TransferId: envelope.AggregateID, SourceAccountId: "a", DestinationAccountId: "b", Amount: 1, Currency: "BRL",
		})
		if err != nil {
			return err
		}

		tx, err := secondDB.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

		if err := outbox.Add(ctx, tx, answerType, answer); err != nil {
			return err
		}

		return tx.Commit(ctx)
	})

	startConsumer(t, brokers, newGroup(), answerTopic, func(ctx context.Context, _ messaging.Message) error {
		third.record(ctx)
		return nil
	})

	// The request, as the HTTP span of POST /transfers would be
	requestCtx, request := provider.Tracer("test").Start(context.Background(), "POST /transfers")
	event := newEvent(t, "transfer-1")
	require.NoError(t, storeEvent(requestCtx, firstDB, requestType, event, true))
	request.End()

	require.Eventually(t, func() bool { return third.count() == 1 }, waitTimeout, waitTick, "The answer did not reach the third consumer")

	traceID := request.SpanContext().TraceID()

	assert.Equal(t, traceID, second.spans[0].TraceID(), "The consumer of the request continues the trace of the request")
	assert.Equal(t, traceID, third.spans[0].TraceID(), "The consumer of the answer continues the same trace")
	assert.Equal(t, event.CorrelationID, second.correlationID[0], "The correlation id reaches the handler")
	assert.Equal(t, event.CorrelationID, third.correlationID[0], "And the handler of the next step")

	// The chain of spans: request → publish → process → publish → process, each the child of the one before
	chain := []struct {
		name   string
		kind   trace.SpanKind
		parent string
	}{
		{name: "publish " + requestTopic, kind: trace.SpanKindProducer, parent: "POST /transfers"},
		{name: "process " + requestTopic, kind: trace.SpanKindConsumer, parent: "publish " + requestTopic},
		{name: "publish " + answerTopic, kind: trace.SpanKindProducer, parent: "process " + requestTopic},
		{name: "process " + answerTopic, kind: trace.SpanKindConsumer, parent: "publish " + answerTopic},
	}

	// A span is recorded when it ends, which for the last consumer is just after its handler returned
	var spans map[string]sdktrace.ReadOnlySpan

	require.Eventually(t, func() bool {
		spans = map[string]sdktrace.ReadOnlySpan{}
		for _, span := range recorder.Ended() {
			if span.SpanContext().TraceID() == traceID {
				spans[span.Name()] = span
			}
		}

		return len(spans) >= len(chain)+1
	}, waitTimeout, waitTick, "Not every span of the chain ended")

	for _, link := range chain {
		span, ok := spans[link.name]
		require.True(t, ok, "Span %q is missing", link.name)

		assert.Equal(t, link.kind, span.SpanKind(), link.name)
		assert.Equal(t, spans[link.parent].SpanContext().SpanID(), span.Parent().SpanID(), "%s must be the child of %s", link.name, link.parent)
	}
}
