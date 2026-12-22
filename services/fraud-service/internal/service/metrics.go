package service

import (
	"context"
	"strings"
	"sync"

	"github.com/guttosm/x-wallet/pkg/aftercommit"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/entity"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// meterName names the meter of the fraud-service.
const meterName = "github.com/guttosm/x-wallet/services/fraud-service"

// noRule is the rule tag of an approved transfer, which broke none.
const noRule = "none"

// decisions counts the decisions of the fraud check, created on first use from the meter
// provider telemetry.Setup installed.
var decisions = sync.OnceValue(func() metric.Int64Counter {
	counter, _ := otel.Meter(meterName).Int64Counter("fraud.decisions",
		metric.WithDescription("Transfers checked by the fraud rules, by outcome (approved or rejected) and the rule that rejected them"),
		metric.WithUnit("{transfer}"))

	return counter
})

// countDecision counts a decision once it is committed: a redelivered transfer keeps its
// first decision and is not counted again.
func countDecision(ctx context.Context, decision *entity.Decision) {
	rule := noRule
	if decision.Rule != "" {
		rule = strings.ToLower(string(decision.Rule))
	}

	outcome := strings.ToLower(string(decision.Status))

	aftercommit.Do(ctx, func(ctx context.Context) {
		if counter := decisions(); counter != nil {
			counter.Add(ctx, 1, metric.WithAttributes(
				attribute.String("outcome", outcome),
				attribute.String("rule", rule),
			))
		}
	})
}
