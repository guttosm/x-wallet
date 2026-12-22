// Package service holds the business logic of the ledger-service.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	fraudv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/fraud/v1"
	ledgerv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/ledger/v1"
	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/outbox"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

// AggregateType is the kind of aggregate the events of this service are filed under, and so the
// name of their topic. The events themselves are about a transfer, and are keyed by it.
const AggregateType = events.AggregateLedger

// TransferConsumerName names this service as a consumer of the events of the transfer-service.
// It is the consumer group, and the name under which the inbox remembers the events handled.
//
// The ledger reads TransferRequested because FraudApproved carries only the transfer_id: the
// accounts and the amount must already be here when the saga asks for the debit. The group is
// separate from SagaConsumerName so a FraudApproved that outruns its TransferRequested can be
// retried without blocking the very event it is waiting for.
const TransferConsumerName = "ledger-service.transfer-events"

// SagaConsumerName names this service as a consumer of the steps of the transfer saga: the
// decisions of the fraud-service and the events this service itself publishes (ADR-0011).
const SagaConsumerName = "ledger-service.saga-events"

// The only version of the schemas this service understands.
const supportedEventVersion = 1

// The events this service reacts to. Other types on the same topics are ignored. The names come
// from the schemas, so they cannot drift from what the transfer-service, the fraud-service and
// this service publish.
var (
	transferRequestedType = events.TypeOf(&transferv1.TransferRequested{})
	fraudApprovedType     = events.TypeOf(&fraudv1.FraudApproved{})
	accountDebitedType    = events.TypeOf(&ledgerv1.AccountDebited{})
	creditFailedType      = events.TypeOf(&ledgerv1.CreditFailed{})
)

var (
	// ErrUnsupportedEventVersion is returned for a known event that comes in a version this service does not understand.
	ErrUnsupportedEventVersion = errors.New("unsupported event version")

	// ErrEventMismatch is returned for an event that is not consistent with itself or with its transfer.
	ErrEventMismatch = errors.New("event does not match its transfer")

	// ErrTransferUnknown is returned when a step is asked for before TransferRequested was read.
	// It is temporary: the transfer consumer records transfers independently, so a retry finds it.
	ErrTransferUnknown = errors.New("transfer is not known to the ledger yet")

	// ErrContradiction is returned for an event that cannot be true of what the books record,
	// such as a CreditFailed for a saga that has no debit. The books stay as they are.
	ErrContradiction = errors.New("event contradicts the books of this ledger")
)

// The reason CreditFailed gives for a destination that does not exist. The blocked and currency
// texts come from the account.
//
// InsufficientFunds carries no reason: whoever is probing accounts is not told why the debit failed,
// and the transfer-service shows the client its own generic text. Only the log has the code.
const reasonDestinationNotFound = "destination account not found"

// The decisions this service logs. See logger.Decision.
const (
	decisionPosted  = "ledger.posted"
	decisionRefused = "ledger.refused"
)

// stepKey is the field that names the step of the saga a line is about: debit, credit or reversal.
const stepKey = "step"

// LedgerService defines the interface for carrying out the ledger steps of the transfer saga.
type LedgerService interface {
	// RecordTransfer records the transfer a TransferRequested event announces.
	//
	//   - tx: the transaction to write in. The caller commits it.
	//
	// Errors that retrying cannot fix are marked with retry.Permanent.
	RecordTransfer(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error

	// ApplyEvent carries out the step of the saga an event asks for: FraudApproved debits the
	// source, AccountDebited credits the destination, CreditFailed reverses the debit.
	//
	//   - tx: the transaction to write in. The caller commits it.
	//
	// Errors that retrying cannot fix are marked with retry.Permanent.
	ApplyEvent(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error
}

type ledgerService struct {
	repo LedgerRepository
	now  func() time.Time
}

// NewLedgerService creates a new instance of LedgerService.
func NewLedgerService(repo LedgerRepository) LedgerService {
	return &ledgerService{repo: repo, now: now}
}

// RecordTransfer records the transfer a TransferRequested event announces.
//
//   - The accounts, the amount and the currency of the transfer are kept until the events of the
//     saga ask for them, since FraudApproved names only the transfer.
//   - A transfer that is already recorded is left exactly as it is, so a request replayed under
//     another event id records nothing twice. Redeliveries never get here: the inbox drops them.
//   - An event of another type is ignored: a topic carries more than the events of one consumer.
//   - Errors that retrying cannot fix are marked with retry.Permanent, for the retry handler to
//     dead-letter: an unsupported version, a body that does not match the schema, and a transfer
//     whose data is not valid.
//   - tx: the transaction to write in. The caller commits it, together with the record that the
//     event was handled.
//
// It returns nil if the transfer was recorded, already was, or the event is not for this consumer.
func (s *ledgerService) RecordTransfer(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	if envelope.Type != transferRequestedType {
		slog.DebugContext(ctx, "Event ignored: this service does not handle it", logger.EventTypeKey, envelope.Type)
		return nil
	}

	var requested transferv1.TransferRequested
	if err := readPayload(envelope, &requested); err != nil {
		return retry.Permanent(err)
	}

	transfer, err := entity.NewTransfer(requested.GetTransferId(), requested.GetSourceAccountId(),
		requested.GetDestinationAccountId(), requested.GetAmount(), requested.GetCurrency(), envelope.OccurredAt)
	if err != nil {
		return retry.Permanent(fmt.Errorf("%s event %s: %w", envelope.Type, envelope.EventID, err))
	}

	return s.repo.SaveTransfer(ctx, tx, transfer)
}

// ApplyEvent carries out the step of the saga an event asks for.
//
//   - FraudApproved debits the source account (the DEBIT step), AccountDebited credits the
//     destination (CREDIT), CreditFailed reverses the debit (REVERSAL). Consuming its own events is
//     the choreography: each step is caused by the event of the one before it.
//   - Every step starts by locking the transfer row, so the steps of one saga run one at a time,
//     and checks the journal under that lock: a step whose entry already exists writes and
//     publishes nothing, with UNIQUE (saga_id, step) as the backstop of the check.
//   - FraudRejected, InsufficientFunds, AccountCredited and DebitReversed ask for no step and are
//     ignored, as is any type this service does not know.
//   - Errors that retrying cannot fix are marked with retry.Permanent, for the retry handler to
//     dead-letter: an unsupported version, a body that does not match the schema, and an event that
//     contradicts the books, such as a CreditFailed for a saga that has no debit. A FraudApproved
//     for a transfer not recorded yet is temporary: its TransferRequested is arriving through
//     another consumer, so a retry finds it.
//   - tx: the transaction to write in. The caller commits it, together with the record that the
//     event was handled (the inbox), so a redelivered event changes nothing.
//
// It returns nil if the step was carried out, already had been, or the event asks for none.
func (s *ledgerService) ApplyEvent(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	switch envelope.Type {
	case fraudApprovedType:
		return s.debit(ctx, tx, envelope)
	case accountDebitedType:
		return s.credit(ctx, tx, envelope)
	case creditFailedType:
		return s.reverse(ctx, tx, envelope)
	default:
		slog.DebugContext(ctx, "Event ignored: it asks the ledger for no step", logger.EventTypeKey, envelope.Type)
		return nil
	}
}

// debit carries out the DEBIT step: the amount leaves the source account and waits in the
// transit account of its currency, or InsufficientFunds reports that nothing moved.
//
// The source row is locked, the transit account is created if this is the first transfer in its
// currency, and the balance is read under the lock, so two debits of one account are never
// checked against the same balance. A source that is missing, blocked, in another currency or
// short of funds refuses the debit: the saga ends with InsufficientFunds, no entry is written,
// and the books stay untouched. System accounts may go negative, so only customer accounts have
// their balance checked (ADR-0012).
func (s *ledgerService) debit(ctx context.Context, tx pgx.Tx, cause *events.Envelope) error {
	var approved fraudv1.FraudApproved
	if err := readPayload(cause, &approved); err != nil {
		return retry.Permanent(err)
	}

	transfer, err := s.repo.FindTransferForUpdate(ctx, tx, approved.GetTransferId())
	if err != nil {
		return err
	}

	if transfer == nil {
		// Not permanent: the transfer consumer is reading TransferRequested independently
		return fmt.Errorf("%w: transfer %s, in %s event %s",
			ErrTransferUnknown, approved.GetTransferId(), cause.Type, cause.EventID)
	}

	if done, err := s.stepDone(ctx, tx, transfer.ID, entity.StepDebit); done || err != nil {
		return err
	}

	// The only account row this step locks, after its transfer. A transaction that holds one
	// account never waits for another, so transfers in opposite directions cannot deadlock. A
	// step that comes to need two must lock them in ascending account id order (ADR-0012).
	source, err := s.repo.FindAccountForUpdate(ctx, tx, transfer.SourceAccountID)
	if err != nil {
		return err
	}

	refusal, err := s.debitRefusal(ctx, tx, transfer, source)
	if err != nil {
		return err
	}

	if refusal != "" {
		logStep(ctx, decisionRefused, refusal, entity.StepDebit, transfer.ID, transfer.Currency, transfer.Amount)

		return s.announce(ctx, tx, cause, transfer.ID, &ledgerv1.InsufficientFunds{
			TransferId: transfer.ID,
			AccountId:  transfer.SourceAccountID,
			Amount:     transfer.Amount,
			Currency:   transfer.Currency,
		})
	}

	entry, err := transfer.DebitEntry(s.now())
	if err != nil {
		return retry.Permanent(fmt.Errorf("%s event %s: %w", cause.Type, cause.EventID, err))
	}

	if err := s.repo.SaveEntry(ctx, tx, entry); err != nil {
		return err
	}

	logStep(ctx, decisionPosted, "", entity.StepDebit, transfer.ID, transfer.Currency, transfer.Amount)

	return s.announce(ctx, tx, cause, transfer.ID, &ledgerv1.AccountDebited{
		TransferId: transfer.ID,
		AccountId:  transfer.SourceAccountID,
		Amount:     transfer.Amount,
		Currency:   transfer.Currency,
	})
}

// debitRefusal says why the debit of a transfer is refused, or nothing when it may go ahead.
// On the way it makes sure the transit account of the currency exists, in this transaction, so
// the entry written next has both of its sides (ADR-0012).
func (s *ledgerService) debitRefusal(ctx context.Context, tx pgx.Tx, transfer *entity.Transfer, source *entity.Account) (entity.Refusal, error) {
	if source == nil {
		return entity.RefusalAccountNotFound, nil
	}

	if refusal := source.Refusal(transfer.Currency); refusal != "" {
		return refusal, nil
	}

	transit, err := entity.NewTransitAccount(transfer.Currency, s.now())
	if err != nil {
		return "", err
	}

	if _, err := s.repo.EnsureAccount(ctx, tx, transit); err != nil {
		return "", err
	}

	if source.MayGoNegative() {
		return "", nil
	}

	balance, err := s.repo.Balance(ctx, tx, source.ID)
	if err != nil {
		return "", err
	}

	if balance < transfer.Amount {
		return entity.RefusalInsufficientFunds, nil
	}

	return "", nil
}

// credit carries out the CREDIT step: the amount leaves the transit account and reaches the
// destination, or CreditFailed reports why it cannot, so the saga compensates the debit.
//
// The destination must exist, be ACTIVE and hold the currency of the transfer; otherwise no
// entry is written and CreditFailed carries the reason. The event comes from this service, so a
// transfer it never recorded, or a saga with no DEBIT entry, contradicts the books. A saga that
// was already compensated is not credited: the money went back to the source.
func (s *ledgerService) credit(ctx context.Context, tx pgx.Tx, cause *events.Envelope) error {
	var debited ledgerv1.AccountDebited
	if err := readPayload(cause, &debited); err != nil {
		return retry.Permanent(err)
	}

	transfer, err := s.repo.FindTransferForUpdate(ctx, tx, debited.GetTransferId())
	if err != nil {
		return err
	}

	if transfer == nil {
		return retry.Permanent(fmt.Errorf("%w: %s event %s is about transfer %s, which this ledger never recorded",
			ErrContradiction, cause.Type, cause.EventID, debited.GetTransferId()))
	}

	if debited.GetAccountId() != transfer.SourceAccountID ||
		debited.GetAmount() != transfer.Amount || debited.GetCurrency() != transfer.Currency {
		return retry.Permanent(fmt.Errorf("%w: %s event %s does not say what transfer %s asked",
			ErrEventMismatch, cause.Type, cause.EventID, transfer.ID))
	}

	if done, err := s.stepDone(ctx, tx, transfer.ID, entity.StepCredit, entity.StepReversal); done || err != nil {
		return err
	}

	// The cause is an event of this service, so the entry it reports must be in these books
	debit, err := s.repo.FindEntryBySagaStep(ctx, tx, transfer.ID, entity.StepDebit)
	if err != nil {
		return err
	}

	if debit == nil {
		return retry.Permanent(fmt.Errorf("%w: %s event %s, but transfer %s has no %s entry",
			ErrContradiction, cause.Type, cause.EventID, transfer.ID, entity.StepDebit))
	}

	// The only account row this step locks, after its transfer: the source was locked by the
	// debit, in a transaction that already ended. See the lock of the source in debit.
	destination, err := s.repo.FindAccountForUpdate(ctx, tx, transfer.DestinationAccountID)
	if err != nil {
		return err
	}

	refusal, reason := entity.RefusalAccountNotFound, reasonDestinationNotFound
	if destination != nil {
		refusal, reason = destination.Refusal(transfer.Currency), destination.CreditRefusal(transfer.Currency)
	}

	if refusal != "" {
		logStep(ctx, decisionRefused, refusal, entity.StepCredit, transfer.ID, transfer.Currency, transfer.Amount)

		return s.announce(ctx, tx, cause, transfer.ID, &ledgerv1.CreditFailed{
			TransferId: transfer.ID,
			AccountId:  transfer.DestinationAccountID,
			Reason:     reason,
		})
	}

	entry, err := transfer.CreditEntry(s.now())
	if err != nil {
		return retry.Permanent(fmt.Errorf("%s event %s: %w", cause.Type, cause.EventID, err))
	}

	if err := s.repo.SaveEntry(ctx, tx, entry); err != nil {
		return err
	}

	logStep(ctx, decisionPosted, "", entity.StepCredit, transfer.ID, transfer.Currency, transfer.Amount)

	return s.announce(ctx, tx, cause, transfer.ID, &ledgerv1.AccountCredited{
		TransferId: transfer.ID,
		AccountId:  transfer.DestinationAccountID,
		Amount:     transfer.Amount,
		Currency:   transfer.Currency,
	})
}

// reverse carries out the REVERSAL step: a new entry mirrors the DEBIT entry, so the source
// gets its money back and the history shows both the debit and what was done about it.
//
// The entry is never updated or deleted (ADR-0012): the reversal is an append, named in
// reverses_entry_id. A CreditFailed for a saga with no DEBIT entry is causally impossible, and
// one for a saga whose credit went through contradicts it; both leave the books untouched and
// are dead-lettered for someone to look at.
func (s *ledgerService) reverse(ctx context.Context, tx pgx.Tx, cause *events.Envelope) error {
	var failed ledgerv1.CreditFailed
	if err := readPayload(cause, &failed); err != nil {
		return retry.Permanent(err)
	}

	transfer, err := s.repo.FindTransferForUpdate(ctx, tx, failed.GetTransferId())
	if err != nil {
		return err
	}

	if transfer == nil {
		return retry.Permanent(fmt.Errorf("%w: %s event %s is about transfer %s, which this ledger never recorded",
			ErrContradiction, cause.Type, cause.EventID, failed.GetTransferId()))
	}

	if done, err := s.stepDone(ctx, tx, transfer.ID, entity.StepReversal); done || err != nil {
		return err
	}

	credit, err := s.repo.FindEntryBySagaStep(ctx, tx, transfer.ID, entity.StepCredit)
	if err != nil {
		return err
	}

	if credit != nil {
		// The credit went through: the money reached the destination, so there is nothing to give back
		return retry.Permanent(fmt.Errorf("%w: %s event %s, but the credit of transfer %s went through",
			ErrContradiction, cause.Type, cause.EventID, transfer.ID))
	}

	debit, err := s.repo.FindEntryBySagaStep(ctx, tx, transfer.ID, entity.StepDebit)
	if err != nil {
		return err
	}

	if debit == nil {
		return retry.Permanent(fmt.Errorf("%w: %s event %s, but transfer %s has no debit to reverse",
			ErrContradiction, cause.Type, cause.EventID, transfer.ID))
	}

	reversal, err := debit.Reversal(s.now())
	if err != nil {
		return retry.Permanent(fmt.Errorf("%s event %s: %w", cause.Type, cause.EventID, err))
	}

	if err := s.repo.SaveEntry(ctx, tx, reversal); err != nil {
		return err
	}

	// The reversal gives back what the debit took, as the books recorded it
	taken, ok := debit.PostingOn(entity.Debit)
	if !ok {
		return retry.Permanent(fmt.Errorf("%w: the debit entry of transfer %s has no debit posting",
			ErrContradiction, transfer.ID))
	}

	logStep(ctx, decisionPosted, "", entity.StepReversal, transfer.ID, taken.Currency, taken.Amount)

	return s.announce(ctx, tx, cause, transfer.ID, &ledgerv1.DebitReversed{
		TransferId: transfer.ID,
		AccountId:  taken.AccountID,
		Amount:     taken.Amount,
		Currency:   taken.Currency,
	})
}

// stepDone reports whether any of the given steps of a saga already wrote its entry. A step
// that did is old news: the entry stands and the event of the step was already published, so
// the caller writes and publishes nothing new. UNIQUE (saga_id, step) backs the check up when
// two replicas pass it at the same time: the second insert fails, nothing of it commits, and
// the retry finds the entry.
func (s *ledgerService) stepDone(ctx context.Context, tx pgx.Tx, sagaID string, steps ...string) (bool, error) {
	for _, step := range steps {
		entry, err := s.repo.FindEntryBySagaStep(ctx, tx, sagaID, step)
		if err != nil {
			return false, err
		}

		if entry != nil {
			slog.InfoContext(ctx, "Event ignored: the step already wrote its entry",
				logger.TransferIDKey, sagaID, stepKey, strings.ToLower(step))

			return true, nil
		}
	}

	return false, nil
}

// logStep writes what the ledger did with a step of a saga, once it is committed: posted it, or
// refused it for a reason.
//
//   - refusal: why it was refused. Empty for a step that was posted.
//   - amount: in minor units. Only its band is written.
func logStep(ctx context.Context, name string, refusal entity.Refusal, step, transferID, currency string, amount int64) {
	outcome := logger.Success
	if refusal != "" {
		outcome = logger.Failure
	}

	logger.Decision(ctx, name, outcome, string(refusal),
		slog.String(stepKey, strings.ToLower(step)),
		slog.String(logger.TransferIDKey, transferID),
		slog.String(logger.CurrencyKey, currency),
		slog.String(logger.AmountBandKey, logger.AmountBand(amount)))
}

// announce stores an event of this service in the outbox, in the transaction of the step.
// The relay publishes it to wallet.ledger.events after the commit, keyed by the transfer, with
// the event that asked for the step as its cause and the same correlation and saga ids.
func (s *ledgerService) announce(ctx context.Context, tx pgx.Tx, cause *events.Envelope, transferID string, payload proto.Message) error {
	envelope, err := events.New(cause.Next(transferID), payload)
	if err != nil {
		return fmt.Errorf("failed to build the event of the ledger step: %w", err)
	}

	return outbox.Add(ctx, tx, AggregateType, envelope)
}

// transferEvent is what every payload of the saga has: the transfer it is about.
type transferEvent interface {
	proto.Message
	GetTransferId() string
}

// readPayload decodes the payload of an event into its message, after the checks every event of
// the saga must pass: a version this service reads, a body that matches the schema, and a
// payload about the same transfer the message was keyed and routed by.
func readPayload(envelope *events.Envelope, message transferEvent) error {
	if envelope.Version != supportedEventVersion {
		return fmt.Errorf("%w: %s v%d event %s, this service reads v%d",
			ErrUnsupportedEventVersion, envelope.Type, envelope.Version, envelope.EventID, supportedEventVersion)
	}

	if err := envelope.DecodePayload(message); err != nil {
		return fmt.Errorf("%s event %s: %w", envelope.Type, envelope.EventID, err)
	}

	if message.GetTransferId() == "" || message.GetTransferId() != envelope.AggregateID {
		return fmt.Errorf("%w: %s event %s is about transfer %q but its aggregate is %q",
			ErrEventMismatch, envelope.Type, envelope.EventID, message.GetTransferId(), envelope.AggregateID)
	}

	return nil
}

// now is the clock of the service. PostgreSQL keeps microseconds, so the time is cut to that:
// what the service holds in memory is then what the database stores.
func now() time.Time {
	return time.Now().UTC().Truncate(time.Microsecond)
}
