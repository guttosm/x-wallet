package service

import (
	"context"
	"log/slog"
	"strings"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
)

// The decisions this service logs. See logger.Decision.
const (
	decisionRequested = "transfer.requested"
	decisionRejected  = "transfer.rejected"
	decisionCompleted = "transfer.completed"
	decisionReversed  = "transfer.reversed"
	// decisionStep is a move of the saga that neither starts nor ends it.
	decisionStep = "saga.step"
)

// stepKey is the field that names the state a saga.step took the transfer to, in lower case.
const stepKey = "step"

// The reasons of a transfer that failed for one this service has no code for.
const (
	codeFraudRejected = "fraud_rejected"
	codeCreditFailed  = "credit_failed"
)

// currencyMismatchPrefix starts the reason of a credit to an account in another currency. The
// currency follows it.
const currencyMismatchPrefix = "destination account does not hold "

// failureCodes gives the code of each reason the events of the saga carry. The texts are the ones
// the fraud-service and the ledger-service publish, and the codes the ones they log.
var failureCodes = map[string]string{
	"transfer limit exceeded":              "transfer_limit",
	"daily limit exceeded":                 "daily_limit",
	"too many transfers in a short period": "velocity",
	reasonInsufficientFunds:                "insufficient_funds",
	"destination account is blocked":       "account_blocked",
	"destination account not found":        "account_not_found",
}

// failureCode returns the code of the reason a transfer failed for.
//
//   - status: the state the reason took the transfer to. It gives the code of a text that is not
//     known, which is never logged itself: it comes from another service, and can say anything.
func failureCode(status entity.TransferStatus, reason string) string {
	if code, known := failureCodes[reason]; known {
		return code
	}

	if strings.HasPrefix(reason, currencyMismatchPrefix) {
		return "currency_mismatch"
	}

	if status == entity.TransferRejected {
		return codeFraudRejected
	}

	return codeCreditFailed
}

// logTransitions writes a decision line for each state a transfer entered, once that is committed.
//
// An event that arrives before the ones that precede it takes the transfer through several states,
// and each has its line. The reason of a credit that failed is repeated when the transfer ends
// REVERSED, so the line that ends the saga explains it alone.
func logTransitions(ctx context.Context, transfer *entity.Transfer, transitions []entity.Transition) {
	for _, transition := range transitions {
		switch transition.To {
		case entity.TransferFraudApproved, entity.TransferDebited:
			logDecision(ctx, transfer, decisionStep, logger.Success, "", stepAttr(transition.To))
		case entity.TransferCompensating:
			logDecision(ctx, transfer, decisionStep, logger.Failure, failureCode(transition.To, transition.Reason), stepAttr(transition.To))
		case entity.TransferCompleted:
			logDecision(ctx, transfer, decisionCompleted, logger.Success, "")
		case entity.TransferRejected:
			logDecision(ctx, transfer, decisionRejected, logger.Failure, failureCode(transition.To, transition.Reason))
		case entity.TransferReversed:
			logDecision(ctx, transfer, decisionReversed, logger.Failure, failureCode(transition.To, transfer.FailureReason))
		case entity.TransferRequested:
			// The start of a transfer is logged by Request: no event takes a transfer there
		}
	}
}

// logDecision writes a decision about a transfer, with the ids and the shape of the money it moves.
func logDecision(ctx context.Context, transfer *entity.Transfer, name string, outcome logger.Outcome, reason string, attrs ...slog.Attr) {
	attrs = append(attrs,
		slog.String(logger.TransferIDKey, transfer.ID),
		slog.String(logger.CurrencyKey, transfer.Currency),
		slog.String(logger.AmountBandKey, logger.AmountBand(transfer.Amount)),
	)

	logger.Decision(ctx, name, outcome, reason, attrs...)
}

// stepAttr names the state a move of the saga ended in, as in "debited".
func stepAttr(status entity.TransferStatus) slog.Attr {
	return slog.String(stepKey, strings.ToLower(string(status)))
}
