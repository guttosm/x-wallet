package logger

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"syscall"
	"time"

	"github.com/guttosm/x-wallet/pkg/aftercommit"
)

// Outcome is how a decision ended.
type Outcome string

// The outcomes of a decision.
const (
	// Success is for a decision that lets the flow go on: approved, posted, provisioned.
	Success Outcome = "success"
	// Failure is for one that stops it: refused, rejected, reversed. The service itself works.
	Failure Outcome = "failure"
)

// Decision writes the line that says what a service decided, and why:
//
//	logger.Decision(ctx, "fraud.decision", logger.Failure, "daily_limit",
//		slog.String(logger.TransferIDKey, transfer.ID),
//		slog.String(logger.CurrencyKey, transfer.Currency),
//		slog.String(logger.AmountBandKey, logger.AmountBand(transfer.Amount)))
//
// writes, at the info level, the message `fraud.decision failure (daily_limit)` with evt.name,
// evt.outcome and evt.reason.
//
//   - Call it inside the transaction that records the decision, with its context. It goes through
//     aftercommit by itself: the line is written once the transaction commits, and never when it rolls
//     back or the event was a duplicate. Do not wrap it in aftercommit.Do. With no transaction in the
//     context the line is written at once.
//   - It carries the trace_id, the correlation_id and the saga_id of ctx. Do not pass them again.
//   - It replaces the free-text line that says the same thing: do not keep both.
//   - name: the decision, as <service>.<what>, from a fixed list. Never built from a value.
//   - reason: why, as a code in snake_case. Empty when there is nothing to explain, and then
//     evt.reason is left out. Never a text somebody typed.
//   - attrs: internal ids, currency and amount_band only. Never an account id, an amount, a name, an
//     e-mail or a CPF.
func Decision(ctx context.Context, name string, outcome Outcome, reason string, attrs ...slog.Attr) {
	message := name + " " + string(outcome)

	all := make([]slog.Attr, 0, 3+len(attrs))
	all = append(all, slog.String(EventNameKey, name), slog.String(EventOutcomeKey, string(outcome)))

	if reason != "" {
		message += " (" + reason + ")"

		all = append(all, slog.String(EventReasonKey, reason))
	}

	all = append(all, attrs...)

	// The context of the decision, not the one of the commit: it has the span and the saga
	aftercommit.Do(ctx, func(context.Context) {
		slog.LogAttrs(ctx, slog.LevelInfo, message, all...)
	})
}

// DependencyKind is how a call to a dependency failed.
type DependencyKind string

// The kinds of failure of a dependency.
const (
	// DependencyTimeout is for a dependency that did not answer in time.
	DependencyTimeout DependencyKind = "timeout"
	// DependencyUnavailable is for one that could not be reached, or closed the connection.
	DependencyUnavailable DependencyKind = "unavailable"
	// DependencyRefused is for one that answered, and said no. Only the caller can tell.
	DependencyRefused DependencyKind = "refused"
	// DependencyInternal is for any other failure.
	DependencyInternal DependencyKind = "internal"
)

// DependencyCall is a call to a dependency that failed.
type DependencyCall struct {
	// The dependency, e.g. keycloak.
	Name string
	// What was asked of it, in snake_case, e.g. create_user. Never a URL or a statement.
	Operation string
	// How long the call took.
	Duration time.Duration
	// How it failed. Empty derives it from Err, which finds the timeouts and the connections that
	// failed. Set DependencyRefused when the dependency answered with a refusal.
	Kind DependencyKind
	// How serious the failure is. Nil is a warning, for a call whose caller handles the error. Set
	// slog.LevelError where the failure ends, and no other line says what became of the work.
	Level slog.Leveler
	// Why. It is written as Cause gives it.
	Err error
}

// DependencyFailure writes the line that says a call to a dependency failed:
//
//	start := time.Now()
//	if err := keycloak.CreateUser(ctx, user); err != nil {
//		logger.DependencyFailure(ctx, logger.DependencyCall{
//			Name: "keycloak", Operation: "create_user", Duration: time.Since(start), Err: err,
//		}, slog.String(logger.OnboardingIDKey, onboardingID))
//
//		return err
//	}
//
// writes, at the warn level unless the call sets another, the message `keycloak create_user timeout` with dependency.name,
// dependency.operation, duration, error.kind and error.cause.
//
//   - Written at once, whether the transaction commits or not: the call failed either way.
//   - Call it where the dependency is called, once per call, and return the error as usual. Whoever
//     handles it, such as the retry of a consumer, says what became of the work.
//   - An answer the business expects, such as an e-mail that is already registered, is not a failure
//     of the dependency: it is a Decision.
//   - attrs: internal ids only, and none that starts with `error` or `dependency`.
func DependencyFailure(ctx context.Context, call DependencyCall, attrs ...slog.Attr) {
	kind := call.Kind
	if kind == "" {
		kind = dependencyKindOf(call.Err)
	}

	level := slog.LevelWarn
	if call.Level != nil {
		level = call.Level.Level()
	}

	all := make([]slog.Attr, 0, 5+len(attrs))
	all = append(all,
		slog.String(DependencyNameKey, call.Name),
		slog.String(DependencyOperationKey, call.Operation),
		slog.Duration(DurationKey, call.Duration),
		slog.String(ErrorKindKey, string(kind)),
		slog.String(ErrorCauseKey, Cause(call.Err)),
	)
	all = append(all, attrs...)

	slog.LogAttrs(ctx, level, call.Name+" "+call.Operation+" "+string(kind), all...)
}

// dependencyKindOf tells how a call failed from its error.
func dependencyKindOf(err error) DependencyKind {
	var network net.Error

	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &network) && network.Timeout():
		return DependencyTimeout
	case isConnectionError(err):
		return DependencyUnavailable
	}

	return DependencyInternal
}

// isConnectionError reports whether the dependency could not be reached, or went away.
func isConnectionError(err error) bool {
	var (
		operation *net.OpError
		lookup    *net.DNSError
	)

	return errors.As(err, &operation) || errors.As(err, &lookup) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// AmountBand returns the band of an amount of money, the only form in which a line may tell it.
//
//   - amount: in minor units (cents), so 1500 is 15.00.
//
// It returns under_100, 100_to_1k, 1k_to_10k or 10k_and_over, in major units. The lower bound belongs
// to the band: 100.00 is 100_to_1k.
func AmountBand(amount int64) string {
	switch {
	case amount < 100_00:
		return "under_100"
	case amount < 1_000_00:
		return "100_to_1k"
	case amount < 10_000_00:
		return "1k_to_10k"
	}

	return "10k_and_over"
}
