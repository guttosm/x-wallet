// Package service holds the business logic of the fraud-service.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	fraudv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/fraud/v1"
	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/fraud-service/internal/entity"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

// AggregateType is the kind of aggregate the events of this service are filed under, and so the
// name of their topic. The events themselves are about a transfer, and are keyed by it.
const AggregateType = events.AggregateFraud

// ConsumerName names this service as a consumer of the events of the transfer-service. It is the
// consumer group, and the name under which the inbox remembers the events that were handled.
const ConsumerName = "fraud-service.transfer-events"

// transferRequestedType is the event this service reacts to. The name comes from the schema, so
// it cannot drift from what the transfer-service publishes.
var transferRequestedType = events.TypeOf(&transferv1.TransferRequested{})

// transferRequestedVersion is the only version of its schema this service understands.
const transferRequestedVersion = 1

var (
	// ErrUnsupportedEventVersion is returned for a known event that comes in a version this service does not understand.
	ErrUnsupportedEventVersion = errors.New("unsupported event version")

	// ErrEventMismatch is returned for an event that is not consistent with itself.
	ErrEventMismatch = errors.New("event does not match its transfer")
)

// FraudService defines the interface for checking transfers against the fraud rules.
type FraudService interface {
	// Evaluate checks the transfer announced by a TransferRequested event.
	//
	//   - tx: the transaction to write in. The caller commits it.
	//
	// Errors that retrying cannot fix are marked with retry.Permanent.
	Evaluate(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error
}

type fraudService struct {
	repo   DecisionRepository
	limits entity.Limits
	now    func() time.Time
}

// NewFraudService creates a new instance of FraudService.
func NewFraudService(repo DecisionRepository, limits entity.Limits) FraudService {
	return &fraudService{repo: repo, limits: limits, now: now}
}

// Evaluate checks the transfer announced by a TransferRequested event.
//
//   - The source account is held while the transfer is checked, so two transfers of one account are
//     never checked against the same activity, even by two replicas.
//   - The rules are applied to what the account did around the moment the transfer was requested,
//     the occurred_at of the event, and not the moment it is checked. Transfers that wait while
//     this service is down are then judged as if it had not been.
//   - The decision, the total of the day it adds to, and the FraudApproved or FraudRejected event
//     are written in the transaction, through the outbox. The event names this one as its cause and
//     carries the correlation and saga ids on.
//   - A transfer that already has a decision keeps it, and nothing is published again.
//   - An event of another type is ignored: a topic carries more than the events of one consumer.
//   - Errors that retrying cannot fix are marked with retry.Permanent, for the retry handler to
//     dead-letter: an unsupported version, a body that does not match the schema, and a transfer
//     whose data is not valid.
//   - tx: the transaction to write in. The caller commits it, together with the record that the
//     event was handled, so the transfer is checked once however often it is delivered.
//
// It returns nil if the transfer was decided, already had been, or the event is not for this
// service.
func (s *fraudService) Evaluate(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	if envelope.Type != transferRequestedType {
		slog.DebugContext(ctx, "Event ignored: this service does not handle it", logger.EventTypeKey, envelope.Type)
		return nil
	}

	transfer, err := readTransfer(envelope)
	if err != nil {
		return retry.Permanent(err)
	}

	if err := s.repo.LockAccount(ctx, tx, transfer.AccountID); err != nil {
		return err
	}

	existing, err := s.repo.FindByTransferID(ctx, tx, transfer.ID)
	if err != nil {
		return err
	}

	if existing != nil {
		slog.InfoContext(ctx, "Event ignored: the transfer was already decided",
			logger.EventIDKey, envelope.EventID, logger.TransferIDKey, transfer.ID, "status", existing.Status)

		return nil
	}

	activity, err := s.activity(ctx, tx, transfer)
	if err != nil {
		return err
	}

	decision := s.limits.Decide(transfer, activity, s.now())

	if err := s.repo.Save(ctx, tx, decision); err != nil {
		return err
	}

	if err := announce(ctx, tx, envelope, decision); err != nil {
		return err
	}

	countDecision(ctx, decision)
	logDecision(ctx, decision)

	return nil
}

// logDecision writes the decision, once it is committed. The reason is the rule that was broken, and
// not what the account did: its totals say what a customer moves.
func logDecision(ctx context.Context, decision *entity.Decision) {
	outcome := logger.Success
	if !decision.Approved() {
		outcome = logger.Failure
	}

	logger.Decision(ctx, "fraud.decision", outcome, strings.ToLower(string(decision.Rule)),
		slog.String(logger.TransferIDKey, decision.TransferID),
		slog.String(logger.CurrencyKey, decision.Currency),
		slog.String(logger.AmountBandKey, logger.AmountBand(decision.Amount)))
}

// activity reads what the account of a transfer did, as far as the rules care.
func (s *fraudService) activity(ctx context.Context, tx pgx.Tx, transfer *entity.Transfer) (entity.Activity, error) {
	dailyTotal, err := s.repo.DailyTotal(ctx, tx, transfer.AccountID, transfer.Currency, transfer.Day())
	if err != nil {
		return entity.Activity{}, err
	}

	after, before := s.limits.VelocityRange(transfer.RequestedAt)

	recent, err := s.repo.CountApproved(ctx, tx, transfer.AccountID, after, before)
	if err != nil {
		return entity.Activity{}, err
	}

	return entity.Activity{DailyTotal: dailyTotal, RecentTransfers: recent}, nil
}

// readTransfer reads the transfer a TransferRequested event announces.
func readTransfer(envelope *events.Envelope) (*entity.Transfer, error) {
	if envelope.Version != transferRequestedVersion {
		return nil, fmt.Errorf("%w: %s v%d event %s, this service reads v%d",
			ErrUnsupportedEventVersion, envelope.Type, envelope.Version, envelope.EventID, transferRequestedVersion)
	}

	var requested transferv1.TransferRequested
	if err := envelope.DecodePayload(&requested); err != nil {
		return nil, fmt.Errorf("%s event %s: %w", envelope.Type, envelope.EventID, err)
	}

	// The envelope is what the message was keyed and routed by, so it must agree with the payload
	if requested.GetTransferId() == "" || requested.GetTransferId() != envelope.AggregateID {
		return nil, fmt.Errorf("%w: %s event %s is about transfer %q but its aggregate is %q",
			ErrEventMismatch, envelope.Type, envelope.EventID, requested.GetTransferId(), envelope.AggregateID)
	}

	transfer, err := entity.NewTransfer(requested.GetTransferId(), requested.GetSourceAccountId(),
		requested.GetAmount(), requested.GetCurrency(), envelope.OccurredAt)
	if err != nil {
		return nil, fmt.Errorf("%s event %s: %w", envelope.Type, envelope.EventID, err)
	}

	return transfer, nil
}

// announce stores the event that tells the rest of the saga what was decided.
func announce(ctx context.Context, tx pgx.Tx, cause *events.Envelope, decision *entity.Decision) error {
	var payload proto.Message = &fraudv1.FraudApproved{TransferId: decision.TransferID}
	if !decision.Approved() {
		payload = &fraudv1.FraudRejected{TransferId: decision.TransferID, Reason: decision.Reason}
	}

	envelope, err := events.New(cause.Next(decision.TransferID), payload)
	if err != nil {
		return fmt.Errorf("failed to build the event of the fraud decision: %w", err)
	}

	return outbox.Add(ctx, tx, AggregateType, envelope)
}

// now is the clock of the service. PostgreSQL keeps microseconds, so the time is cut to that:
// what the service holds in memory is then what the database stores. It is in UTC, like every
// time this service records or publishes.
func now() time.Time {
	return time.Now().UTC().Truncate(time.Microsecond)
}
