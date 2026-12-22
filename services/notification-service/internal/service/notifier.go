// Package service turns the events of the wallet into e-mails and sends each one once.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/aftercommit"
	onboardingv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/services/notification-service/internal/entity"
	"github.com/guttosm/x-wallet/services/notification-service/internal/mail"
	"github.com/guttosm/x-wallet/services/notification-service/internal/templates"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ConsumerName is the consumer group, and the name in the inbox, of the events the service reads.
const ConsumerName = "notification-service.events"

const (
	// sendBatch is how many e-mails one pass of the sender claims.
	sendBatch = 20

	// maxAttempts is how many times an e-mail the server refused is tried before it is FAILED.
	maxAttempts = 5
)

// templateKey is the field with the kind of an e-mail, e.g. welcome. Never who it is for.
const templateKey = "template"

// The reasons an e-mail is given up on.
const (
	reasonAttemptsExhausted = "attempts_exhausted"
	reasonInvalidRecipient  = "invalid_recipient"
)

// recipient is who to write to about an account.
type recipient struct {
	Name  string
	Email string
}

// Mailer sends one e-mail. mail.SMTP implements it.
type Mailer interface {
	Send(ctx context.Context, message mail.Message) error
}

// Notifier queues the e-mails the events ask for, and sends them.
type Notifier struct {
	pool   *pgxpool.Pool
	mailer Mailer
	now    func() time.Time
}

// NewNotifier creates a new instance of Notifier.
func NewNotifier(pool *pgxpool.Pool, mailer Mailer) *Notifier {
	return &Notifier{pool: pool, mailer: mailer, now: func() time.Time { return time.Now().UTC() }}
}

// Handle queues the e-mails of an event, in the transaction of the inbox.
//
//   - OnboardingCompleted records the customer as the recipient of their account and welcomes them.
//   - TransferCompleted tells the sender and the receiver; TransferReversed tells the sender why.
//   - An account with no known recipient, such as one opened by hand in the ledger, gets no e-mail.
//   - Nothing is sent here: the e-mail is queued, unique by event and recipient, so an event
//     delivered again queues nothing more. Other events are ignored.
func (n *Notifier) Handle(ctx context.Context, tx pgx.Tx, envelope *events.Envelope) error {
	switch envelope.Type {
	case events.TypeOf(&onboardingv1.OnboardingCompleted{}):
		var completed onboardingv1.OnboardingCompleted
		if err := envelope.DecodePayload(&completed); err != nil {
			return retry.Permanent(err)
		}

		if completed.GetAccountId() == "" || completed.GetEmail() == "" {
			return retry.Permanent(fmt.Errorf("OnboardingCompleted %s names no account or e-mail", envelope.EventID))
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO recipients (account_id, name, email, updated_at) VALUES ($1, $2, $3, $4)
			ON CONFLICT (account_id) DO UPDATE SET name = EXCLUDED.name, email = EXCLUDED.email, updated_at = EXCLUDED.updated_at`,
			completed.GetAccountId(), completed.GetName(), completed.GetEmail(), n.now()); err != nil {
			return fmt.Errorf("failed to record the recipient of an account: %w", err)
		}

		return n.queue(ctx, tx, envelope.EventID, templates.Welcome, recipient{Name: completed.GetName(), Email: completed.GetEmail()},
			templates.Data{Name: completed.GetName(), AccountID: completed.GetAccountId(), Reference: completed.GetOnboardingId()})

	case events.TypeOf(&transferv1.TransferCompleted{}):
		var completed transferv1.TransferCompleted
		if err := envelope.DecodePayload(&completed); err != nil {
			return retry.Permanent(err)
		}

		amount := entity.FormatAmount(completed.GetCurrency(), completed.GetAmount())

		if err := n.queueFor(ctx, tx, envelope.EventID, templates.TransferSent, completed.GetSourceAccountId(),
			templates.Data{Amount: amount, Counterparty: completed.GetDestinationAccountId(), Reference: completed.GetTransferId()}); err != nil {
			return err
		}

		return n.queueFor(ctx, tx, envelope.EventID, templates.TransferReceived, completed.GetDestinationAccountId(),
			templates.Data{Amount: amount, Counterparty: completed.GetSourceAccountId(), Reference: completed.GetTransferId()})

	case events.TypeOf(&transferv1.TransferReversed{}):
		var reversed transferv1.TransferReversed
		if err := envelope.DecodePayload(&reversed); err != nil {
			return retry.Permanent(err)
		}

		return n.queueFor(ctx, tx, envelope.EventID, templates.TransferReversed, reversed.GetSourceAccountId(),
			templates.Data{
				Amount: entity.FormatAmount(reversed.GetCurrency(), reversed.GetAmount()), Counterparty: reversed.GetDestinationAccountId(),
				Reason: reversed.GetReason(), Reference: reversed.GetTransferId(),
			})

	default:
		return nil
	}
}

// queueFor queues a message to the recipient of an account, if it has one.
func (n *Notifier) queueFor(ctx context.Context, tx pgx.Tx, eventID, kind, accountID string, data templates.Data) error {
	var to recipient

	err := tx.QueryRow(ctx, "SELECT name, email FROM recipients WHERE account_id = $1", accountID).Scan(&to.Name, &to.Email)
	if errors.Is(err, pgx.ErrNoRows) {
		aftercommit.Do(ctx, func(context.Context) {
			slog.InfoContext(ctx, "No recipient for the account: no e-mail", templateKey, kind)
		})

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to find the recipient of an account: %w", err)
	}

	data.Name, data.AccountID = to.Name, accountID

	return n.queue(ctx, tx, eventID, kind, to, data)
}

// queue renders a message and stores it PENDING, once per event and recipient.
func (n *Notifier) queue(ctx context.Context, tx pgx.Tx, eventID, kind string, to recipient, data templates.Data) error {
	subject, html, err := templates.Render(kind, data)
	if err != nil {
		return retry.Permanent(err)
	}

	id := uuid.NewString()

	result, err := tx.Exec(ctx, `
		INSERT INTO emails (id, event_id, kind, recipient, subject, html, status, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, 'PENDING', $7)
		ON CONFLICT (event_id, recipient) DO NOTHING`,
		id, eventID, kind, strings.ToLower(to.Email), subject, html, n.now())
	if err != nil {
		return fmt.Errorf("failed to queue the e-mail: %w", err)
	}

	if result.RowsAffected() > 0 {
		// The e-mail is sent later, outside of the event: this line ties its id to the saga
		aftercommit.Do(ctx, func(context.Context) {
			slog.InfoContext(ctx, "E-mail queued", mail.NotificationIDKey, id, templateKey, kind, logger.EventIDKey, eventID)
		})
	}

	return nil
}

// claimed is an e-mail the sender took.
type claimed struct {
	ID       string
	To       string
	Subject  string
	HTML     string
	Attempts int
	// The kind of e-mail, which names its template
	Kind string
}

// SendPending sends the queued e-mails, each at most once.
//
//   - A batch is claimed, SENDING, and that is committed before anything is sent: a crash during
//     the send leaves the e-mail SENDING, and no pass takes it again. An e-mail is lost rather than
//     sent twice, and a SENDING one that stays is visible in the database for a person.
//   - Sent is SENT. Refused by the server, it goes back to PENDING for the next pass, until
//     maxAttempts, then FAILED: a refusal means the server did not take it, so trying again cannot
//     make a copy.
//   - Replicas share the queue: the claim skips rows another one holds.
func (n *Notifier) SendPending(ctx context.Context) (int, error) {
	rows, err := n.pool.Query(ctx, `
		UPDATE emails SET status = 'SENDING', attempts = attempts + 1
		WHERE id IN (
			SELECT id FROM emails WHERE status = 'PENDING' ORDER BY created_at LIMIT $1 FOR UPDATE SKIP LOCKED
		)
		RETURNING id::TEXT, recipient, subject, html, attempts, kind`, sendBatch)
	if err != nil {
		return 0, fmt.Errorf("failed to claim e-mails: %w", err)
	}

	batch, err := pgx.CollectRows(rows, pgx.RowToStructByPos[claimed])
	if err != nil {
		return 0, fmt.Errorf("failed to read the claimed e-mails: %w", err)
	}

	sent := 0

	for _, email := range batch {
		sendErr := n.mailer.Send(ctx, mail.Message{To: email.To, Subject: email.Subject, HTML: email.HTML, ID: email.ID})

		status, lastError := "SENT", ""
		if sendErr != nil {
			status, lastError = "PENDING", sendErr.Error()
			if email.Attempts >= maxAttempts {
				status = "FAILED"
			}
		} else {
			sent++
		}

		if _, err := n.pool.Exec(context.WithoutCancel(ctx), `
			UPDATE emails SET status = $2, last_error = $3, sent_at = CASE WHEN $2 = 'SENT' THEN $4 ELSE sent_at END
			WHERE id = $1`, email.ID, status, lastError, n.now()); err != nil {
			return sent, fmt.Errorf("failed to record the outcome of e-mail %s: %w", email.ID, err)
		}

		logOutcome(ctx, email, status, sendErr)
	}

	return sent, nil
}

// logOutcome writes the notification.sent line of an e-mail that is over: sent, or given up on. One
// that is tried again has only the line of the call that failed, which the mailer writes.
func logOutcome(ctx context.Context, email claimed, status string, sendErr error) {
	attrs := []slog.Attr{slog.String(mail.NotificationIDKey, email.ID), slog.String(templateKey, email.Kind)}

	switch {
	case status == "SENT":
		logger.Decision(ctx, "notification.sent", logger.Success, "", attrs...)
	case status == "FAILED" && errors.Is(sendErr, mail.ErrInvalidRecipient):
		logger.Decision(ctx, "notification.sent", logger.Failure, reasonInvalidRecipient, attrs...)
	case status == "FAILED":
		logger.Decision(ctx, "notification.sent", logger.Failure, reasonAttemptsExhausted, attrs...)
	}
}
