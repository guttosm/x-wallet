package stack

import (
	"context"
	"fmt"
	"strconv"
)

// unlimited is a limit no suite gets near: a quadrillion in minor units, or that many transfers.
const unlimited = 1_000_000_000_000_000

// NoFraudLimits returns the settings that start the fraud-service with limits no suite reaches.
//
//   - The fraud rules count what an account did before, and the seeded accounts are the same on
//     every run. Suites that send many transfers from them, such as the chaos and load tests, would
//     be refused after the fifth one with the default limits. Pass this to Up for them.
//   - The fraud-service still checks every transfer and answers FraudApproved: only the limits
//     change.
//   - Up with nil puts the default limits back.
func NoFraudLimits() map[string]string {
	return map[string]string{
		"FRAUD_MAX_TRANSFER_AMOUNT":    strconv.FormatInt(unlimited, 10),
		"FRAUD_DAILY_LIMIT":            strconv.FormatInt(unlimited, 10),
		"FRAUD_VELOCITY_MAX_TRANSFERS": strconv.FormatInt(unlimited, 10),
		"FRAUD_VELOCITY_WINDOW":        "1s",
	}
}

// PendingEventsOf counts the events about some transfers that a service stored in its outbox and
// did not publish yet.
//
//   - transferIDs: the transfers. Their events carry the transfer id as the aggregate id.
func PendingEventsOf(ctx context.Context, service Service, transferIDs ...string) (int64, error) {
	conn, err := connect(ctx, service)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()

	var pending int64

	err = conn.QueryRow(ctx,
		"SELECT count(*) FROM outbox WHERE published_at IS NULL AND aggregate_id = ANY($1)", transferIDs).Scan(&pending)
	if err != nil {
		return 0, fmt.Errorf("failed to count the pending events of the %s: %w", service, err)
	}

	return pending, nil
}
