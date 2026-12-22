package logger

import "context"

type contextKey int

const (
	correlationIDContextKey contextKey = iota
	sagaIDContextKey
)

// WithCorrelationID returns a context that carries the correlation ID of the current flow.
func WithCorrelationID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, correlationIDContextKey, id)
}

// CorrelationID returns the correlation ID carried by the context, or an empty string.
func CorrelationID(ctx context.Context) string {
	id, _ := ctx.Value(correlationIDContextKey).(string)
	return id
}

// WithSagaID returns a context that carries the identifier of the saga being processed.
func WithSagaID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, sagaIDContextKey, id)
}

// SagaID returns the saga ID carried by the context, or an empty string.
func SagaID(ctx context.Context) string {
	id, _ := ctx.Value(sagaIDContextKey).(string)
	return id
}
