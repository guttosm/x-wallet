package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/guttosm/x-wallet/pkg/aftercommit"
	fraudv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/fraud/v1"
	ledgerv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/ledger/v1"
	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/sagametrics"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/live"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

// ConsumerName names this service as a consumer of the events of the saga. It is the consumer group,
// and the name under which the inbox remembers the events that were handled.
const ConsumerName = "transfer-service.saga-events"

// The only version of the schemas this service understands.
const supportedEventVersion = 1

// The events this service reacts to. The names come from the schemas, so they cannot drift from
// what the fraud-service and the ledger-service publish.
var (
	typeFraudApproved     = events.TypeOf(&fraudv1.FraudApproved{})
	typeFraudRejected     = events.TypeOf(&fraudv1.FraudRejected{})
	typeAccountDebited    = events.TypeOf(&ledgerv1.AccountDebited{})
	typeInsufficientFunds = events.TypeOf(&ledgerv1.InsufficientFunds{})
	typeAccountCredited   = events.TypeOf(&ledgerv1.AccountCredited{})
	typeCreditFailed      = events.TypeOf(&ledgerv1.CreditFailed{})
	typeDebitReversed     = events.TypeOf(&ledgerv1.DebitReversed{})
)

var (
	// ErrUnsupportedEventVersion is returned for a known event that comes in a version this service does not understand.
	ErrUnsupportedEventVersion = errors.New("unsupported event version")

	// ErrEventMismatch is returned for an event that is not consistent with itself.
	ErrEventMismatch = errors.New("event does not match its transfer")
)

// sagaEvent is what an event of the saga says about a transfer.
type sagaEvent struct {
	// transferID is the transfer the event is about.
	transferID string
	// target is the state the event puts the transfer in.
	target entity.TransferStatus
	// reason is why, for the events that reject or reverse a transfer.
	reason string
}

// Reasons used when an event that fails a transfer does not say why.
const (
	reasonFraudRejected     = "rejected by the fraud check"
	reasonInsufficientFunds = "insufficient funds"
	reasonCreditFailed      = "credit to the destination account failed"
)

// ApplyEvent updates a transfer with an event of the saga.
//
//   - FraudApproved, FraudRejected, AccountDebited, InsufficientFunds, AccountCredited,
//     CreditFailed and DebitReversed each put the transfer in the state they report, and the change
//     is added to its timeline.
//   - The transfer is locked while it changes, so events for the same transfer are applied one at a
//     time.
//   - An event that arrives before the ones that should precede it takes the transfer through them
//     (see entity.Transfer.Reach), and the late events find the transfer already past them and
//     change nothing.
//   - An event of a type this service does not handle is ignored: a topic carries more than the
//     events of one consumer.
//   - Errors that retrying cannot fix are marked with retry.Permanent, for the retry handler to
//     dead-letter: a body that does not match the schema, an unsupported version, an event for a
//     transfer that does not exist, and one that contradicts what the transfer already went
//     through.
//   - tx: the transaction to write in. The caller commits it, together with the record that the
//     event was handled, so the event is applied once however often it is delivered.
//
// It returns nil if the event was applied, was old news, or is not for this service.
func (s *transferService) ApplyEvent(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	event, handled, err := interpret(envelope)
	if err != nil {
		return retry.Permanent(err)
	}

	if !handled {
		slog.DebugContext(ctx, "Event ignored: this service does not handle it", logger.EventTypeKey, envelope.Type)
		return nil
	}

	transfer, err := s.repo.FindByIDForUpdate(ctx, tx, event.transferID)
	if err != nil {
		return err
	}

	if transfer == nil {
		return retry.Permanent(fmt.Errorf("%w: %s, in %s", ErrTransferNotFound, event.transferID, envelope.Type))
	}

	readVersion := transfer.Version

	changed, err := transfer.Reach(event.target, event.reason, s.now())
	if err != nil {
		// What the transfer already went through and what the event says cannot both be true
		return retry.Permanent(fmt.Errorf("%s event %s: %w", envelope.Type, envelope.EventID, err))
	}

	if !changed {
		slog.InfoContext(ctx, "Event ignored: the transfer is already past it",
			logger.EventTypeKey, envelope.Type, logger.EventIDKey, envelope.EventID,
			logger.TransferIDKey, transfer.ID, "status", transfer.Status)

		return nil
	}

	if err := s.repo.Update(ctx, tx, transfer, readVersion); err != nil {
		return err
	}

	// The open streams of the transfer are woken once this is committed
	if err := live.Notify(ctx, tx, transfer.ID); err != nil {
		return err
	}

	// A transfer has one transition for each version, so these are the ones this event caused
	logTransitions(ctx, transfer, transfer.Transitions[readVersion:])

	// The end of a saga is announced, for the notification of the customers
	if err := s.announceEnd(ctx, tx, envelope, transfer); err != nil {
		return err
	}

	if outcome, ended := sagaOutcome(transfer.Status); ended {
		reason, took := transfer.FailureReason, transfer.UpdatedAt.Sub(transfer.CreatedAt)

		// Counted once the move is committed: a redelivered event changes nothing and counts nothing
		aftercommit.Do(ctx, func(ctx context.Context) {
			sagametrics.Ended(ctx, sagametrics.Transfer, outcome, reason, took)
		})
	}

	return nil
}

// sagaOutcome says how the saga of a transfer in a state ended, if the state is a final one.
func sagaOutcome(status entity.TransferStatus) (sagametrics.Outcome, bool) {
	switch status {
	case entity.TransferCompleted:
		return sagametrics.Completed, true
	case entity.TransferReversed:
		return sagametrics.Compensated, true
	case entity.TransferRejected:
		return sagametrics.Failed, true
	case entity.TransferRequested, entity.TransferFraudApproved, entity.TransferDebited, entity.TransferCompensating:
		return "", false
	default:
		return "", false
	}
}

// interpret reads what an event says about a transfer.
//
// It returns false if the event is not one this service handles. It fails if the event is one it
// handles but is not valid.
func interpret(envelope *events.Envelope) (sagaEvent, bool, error) {
	var (
		message proto.Message
		build   func() sagaEvent
	)

	switch envelope.Type {
	case typeFraudApproved:
		m := &fraudv1.FraudApproved{}
		message, build = m, func() sagaEvent {
			return sagaEvent{transferID: m.GetTransferId(), target: entity.TransferFraudApproved}
		}
	case typeFraudRejected:
		m := &fraudv1.FraudRejected{}
		message, build = m, func() sagaEvent {
			return sagaEvent{transferID: m.GetTransferId(), target: entity.TransferRejected, reason: orDefault(m.GetReason(), reasonFraudRejected)}
		}
	case typeAccountDebited:
		m := &ledgerv1.AccountDebited{}
		message, build = m, func() sagaEvent {
			return sagaEvent{transferID: m.GetTransferId(), target: entity.TransferDebited}
		}
	case typeInsufficientFunds:
		m := &ledgerv1.InsufficientFunds{}
		message, build = m, func() sagaEvent {
			return sagaEvent{transferID: m.GetTransferId(), target: entity.TransferRejected, reason: reasonInsufficientFunds}
		}
	case typeAccountCredited:
		m := &ledgerv1.AccountCredited{}
		message, build = m, func() sagaEvent {
			return sagaEvent{transferID: m.GetTransferId(), target: entity.TransferCompleted}
		}
	case typeCreditFailed:
		m := &ledgerv1.CreditFailed{}
		message, build = m, func() sagaEvent {
			return sagaEvent{transferID: m.GetTransferId(), target: entity.TransferCompensating, reason: orDefault(m.GetReason(), reasonCreditFailed)}
		}
	case typeDebitReversed:
		m := &ledgerv1.DebitReversed{}
		message, build = m, func() sagaEvent {
			return sagaEvent{transferID: m.GetTransferId(), target: entity.TransferReversed}
		}
	default:
		return sagaEvent{}, false, nil
	}

	if envelope.Version != supportedEventVersion {
		return sagaEvent{}, true, fmt.Errorf("%w: %s v%d, this service reads v%d",
			ErrUnsupportedEventVersion, envelope.Type, envelope.Version, supportedEventVersion)
	}

	if err := envelope.DecodePayload(message); err != nil {
		return sagaEvent{}, true, fmt.Errorf("%s event %s: %w", envelope.Type, envelope.EventID, err)
	}

	event := build()

	// The envelope is what the message was keyed and routed by, so it must agree with the payload
	if event.transferID == "" || event.transferID != envelope.AggregateID {
		return sagaEvent{}, true, fmt.Errorf("%w: %s event %s is about transfer %q but its aggregate is %q",
			ErrEventMismatch, envelope.Type, envelope.EventID, event.transferID, envelope.AggregateID)
	}

	return event, true, nil
}

// orDefault returns the text, or the fallback if it is empty.
func orDefault(text, fallback string) string {
	if text == "" {
		return fallback
	}

	return text
}

// announceEnd writes TransferCompleted or TransferReversed when the transfer just reached
// COMPLETED or REVERSED, in the transaction that moved it, so the event exists exactly when the
// change does. A transfer that was rejected moved no money and is not announced.
func (s *transferService) announceEnd(ctx context.Context, tx pgx.Tx, cause *events.Envelope, transfer *entity.Transfer) error {
	var message proto.Message

	switch transfer.Status {
	case entity.TransferCompleted:
		message = &transferv1.TransferCompleted{
			TransferId: transfer.ID, SourceAccountId: transfer.SourceAccountID, DestinationAccountId: transfer.DestinationAccountID,
			Amount: transfer.Amount, Currency: transfer.Currency,
		}
	case entity.TransferReversed:
		message = &transferv1.TransferReversed{
			TransferId: transfer.ID, SourceAccountId: transfer.SourceAccountID, DestinationAccountId: transfer.DestinationAccountID,
			Amount: transfer.Amount, Currency: transfer.Currency, Reason: transfer.FailureReason,
		}
	case entity.TransferRequested, entity.TransferFraudApproved, entity.TransferDebited, entity.TransferCompensating, entity.TransferRejected:
		return nil
	default:
		return nil
	}

	envelope, err := events.New(cause.Next(transfer.ID), message)
	if err != nil {
		return retry.Permanent(fmt.Errorf("failed to build the end of transfer %s: %w", transfer.ID, err))
	}

	return outbox.Add(ctx, tx, AggregateType, envelope)
}
