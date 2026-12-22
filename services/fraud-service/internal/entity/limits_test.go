package entity_test

import (
	"math"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/fraud-service/internal/entity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testLimits are R$ 100,00 a transfer, R$ 250,00 a day, and 3 transfers in 10 minutes.
func testLimits(t *testing.T) entity.Limits {
	t.Helper()

	limits, err := entity.NewLimits(10_000, 25_000, 3, 10*time.Minute)
	require.NoError(t, err)

	return limits
}

func transferOf(t *testing.T, amount int64) *entity.Transfer {
	t.Helper()

	transfer, err := entity.NewTransfer(transferID, "acc-001", amount, "BRL", time.Date(2026, 12, 3, 14, 7, 31, 0, time.UTC))
	require.NoError(t, err)

	return transfer
}

func TestNewLimits(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		transferAmount int64
		dailyAmount    int64
		velocityCount  int
		velocityWindow time.Duration
	}{
		{"the thresholds of these tests", 10_000, 25_000, 3, 10 * time.Minute},
		{"the smallest thresholds", 1, 1, 1, time.Nanosecond},
		{"the largest thresholds", math.MaxInt64, math.MaxInt64, math.MaxInt, math.MaxInt64},
		// Nothing ties one threshold to another: here the day allows less than one transfer may move
		{"a daily limit below the limit of a transfer", 10_000, 5_000, 3, 10 * time.Minute},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limits, err := entity.NewLimits(tt.transferAmount, tt.dailyAmount, tt.velocityCount, tt.velocityWindow)

			require.NoError(t, err)
			assert.Equal(t, entity.Limits{
				TransferAmount: tt.transferAmount,
				DailyAmount:    tt.dailyAmount,
				VelocityCount:  tt.velocityCount,
				VelocityWindow: tt.velocityWindow,
			}, limits)
		})
	}
}

// A limit of zero would reject every transfer, so it is refused rather than obeyed.
func TestNewLimits_InvalidThresholds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		transferAmount int64
		dailyAmount    int64
		velocityCount  int
		velocityWindow time.Duration
		wantMessage    string
	}{
		{"no transfer limit", 0, 25_000, 3, time.Minute, "the limit of a transfer"},
		{"negative transfer limit", -1, 25_000, 3, time.Minute, "the limit of a transfer"},
		{"no daily limit", 10_000, 0, 3, time.Minute, "the daily limit"},
		{"negative daily limit", 10_000, -1, 3, time.Minute, "the daily limit"},
		{"no velocity count", 10_000, 25_000, 0, time.Minute, "the number of transfers of the velocity rule"},
		{"negative velocity count", 10_000, 25_000, -1, time.Minute, "the number of transfers of the velocity rule"},
		{"no velocity window", 10_000, 25_000, 3, 0, "the period of the velocity rule"},
		{"negative velocity window", 10_000, 25_000, 3, -time.Minute, "the period of the velocity rule"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limits, err := entity.NewLimits(tt.transferAmount, tt.dailyAmount, tt.velocityCount, tt.velocityWindow)

			require.ErrorIs(t, err, entity.ErrInvalidLimits)
			assert.Contains(t, err.Error(), tt.wantMessage)
			assert.Zero(t, limits)
		})
	}
}

func TestDecide(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		amount     int64
		activity   entity.Activity
		wantStatus entity.DecisionStatus
		wantRule   entity.Rule
		wantReason string
	}{
		{
			name:       "first transfer of the account",
			amount:     1_500,
			wantStatus: entity.DecisionApproved,
		},
		{
			name:       "transfer of exactly the limit",
			amount:     10_000,
			wantStatus: entity.DecisionApproved,
		},
		{
			name:       "one cent over the limit of a transfer",
			amount:     10_001,
			wantStatus: entity.DecisionRejected,
			wantRule:   entity.RuleTransferLimit,
			wantReason: "transfer limit exceeded",
		},
		{
			name:       "reaches the daily limit exactly",
			amount:     5_000,
			activity:   entity.Activity{DailyTotal: 20_000},
			wantStatus: entity.DecisionApproved,
		},
		{
			name:       "one cent over the daily limit",
			amount:     5_001,
			activity:   entity.Activity{DailyTotal: 20_000},
			wantStatus: entity.DecisionRejected,
			wantRule:   entity.RuleDailyLimit,
			wantReason: "daily limit exceeded",
		},
		{
			name:       "the day is already used up",
			amount:     1,
			activity:   entity.Activity{DailyTotal: 25_000},
			wantStatus: entity.DecisionRejected,
			wantRule:   entity.RuleDailyLimit,
			wantReason: "daily limit exceeded",
		},
		{
			// A total above the limit can only come from a limit that was lowered after transfers were approved
			name:       "the total of the day is already above the limit",
			amount:     1,
			activity:   entity.Activity{DailyTotal: 40_000},
			wantStatus: entity.DecisionRejected,
			wantRule:   entity.RuleDailyLimit,
			wantReason: "daily limit exceeded",
		},
		{
			name:       "one transfer short of the velocity limit",
			amount:     1_500,
			activity:   entity.Activity{RecentTransfers: 2},
			wantStatus: entity.DecisionApproved,
		},
		{
			name:       "the velocity limit was already reached",
			amount:     1_500,
			activity:   entity.Activity{RecentTransfers: 3},
			wantStatus: entity.DecisionRejected,
			wantRule:   entity.RuleVelocity,
			wantReason: "too many transfers in a short period",
		},
		{
			name:       "more recent transfers than the limit",
			amount:     1_500,
			activity:   entity.Activity{RecentTransfers: 7},
			wantStatus: entity.DecisionRejected,
			wantRule:   entity.RuleVelocity,
			wantReason: "too many transfers in a short period",
		},
		{
			name:       "breaks every rule: the limit of a transfer comes first",
			amount:     10_001,
			activity:   entity.Activity{DailyTotal: 25_000, RecentTransfers: 3},
			wantStatus: entity.DecisionRejected,
			wantRule:   entity.RuleTransferLimit,
			wantReason: "transfer limit exceeded",
		},
		{
			name:       "breaks the daily and the velocity rule: the daily limit comes first",
			amount:     5_001,
			activity:   entity.Activity{DailyTotal: 20_000, RecentTransfers: 3},
			wantStatus: entity.DecisionRejected,
			wantRule:   entity.RuleDailyLimit,
			wantReason: "daily limit exceeded",
		},
	}

	decidedAt := time.Date(2026, 12, 3, 14, 7, 32, 0, time.UTC)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer := transferOf(t, tt.amount)

			decision := testLimits(t).Decide(transfer, tt.activity, decidedAt)

			assert.Equal(t, &entity.Decision{
				TransferID:  transfer.ID,
				AccountID:   transfer.AccountID,
				Amount:      transfer.Amount,
				Currency:    transfer.Currency,
				RequestedAt: transfer.RequestedAt,
				Status:      tt.wantStatus,
				Rule:        tt.wantRule,
				Reason:      tt.wantReason,
				DecidedAt:   decidedAt,
			}, decision)
			assert.Equal(t, tt.wantStatus == entity.DecisionApproved, decision.Approved())
		})
	}
}

// Amounts close to the largest number an int64 holds must not wrap around into an approval.
func TestDecide_HugeAmountsDoNotOverflow(t *testing.T) {
	t.Parallel()

	limits, err := entity.NewLimits(math.MaxInt64, math.MaxInt64, 3, time.Minute)
	require.NoError(t, err)

	tests := []struct {
		name       string
		amount     int64
		dailyTotal int64
		wantStatus entity.DecisionStatus
	}{
		{"the largest transfer on an empty day", math.MaxInt64, 0, entity.DecisionApproved},
		{"the largest transfer on a day with one cent", math.MaxInt64, 1, entity.DecisionRejected},
		{"one cent on a day that is one cent short of full", 1, math.MaxInt64 - 1, entity.DecisionApproved},
		{"two cents on a day that is one cent short of full", 2, math.MaxInt64 - 1, entity.DecisionRejected},
		{"one cent on a full day", 1, math.MaxInt64, entity.DecisionRejected},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			decision := limits.Decide(transferOf(t, tt.amount), entity.Activity{DailyTotal: tt.dailyTotal}, time.Now())

			assert.Equal(t, tt.wantStatus, decision.Status)
		})
	}
}

// The edges of each rule again, with thresholds other than the ones of TestDecide: the smallest
// ones there are, and a day that allows less than one transfer may move.
func TestDecide_OtherThresholds(t *testing.T) {
	t.Parallel()

	smallest, err := entity.NewLimits(1, 1, 1, time.Nanosecond)
	require.NoError(t, err)

	shortDay, err := entity.NewLimits(10_000, 5_000, 3, 10*time.Minute)
	require.NoError(t, err)

	tests := []struct {
		name       string
		limits     entity.Limits
		amount     int64
		activity   entity.Activity
		wantStatus entity.DecisionStatus
		wantRule   entity.Rule
	}{
		{
			name:   "smallest thresholds: the first cent of the day",
			limits: smallest, amount: 1,
			wantStatus: entity.DecisionApproved,
		},
		{
			name:   "smallest thresholds: two cents at once",
			limits: smallest, amount: 2,
			wantStatus: entity.DecisionRejected, wantRule: entity.RuleTransferLimit,
		},
		{
			name:   "smallest thresholds: a cent after the cent of the day, outside the velocity period",
			limits: smallest, amount: 1, activity: entity.Activity{DailyTotal: 1},
			wantStatus: entity.DecisionRejected, wantRule: entity.RuleDailyLimit,
		},
		{
			name:   "smallest thresholds: a second transfer within the velocity period",
			limits: smallest, amount: 1, activity: entity.Activity{RecentTransfers: 1},
			wantStatus: entity.DecisionRejected, wantRule: entity.RuleVelocity,
		},
		{
			name:   "short day: a transfer of exactly the daily limit",
			limits: shortDay, amount: 5_000,
			wantStatus: entity.DecisionApproved,
		},
		{
			name:   "short day: one cent over the daily limit, well within the limit of a transfer",
			limits: shortDay, amount: 5_001,
			wantStatus: entity.DecisionRejected, wantRule: entity.RuleDailyLimit,
		},
		{
			name:   "short day: over both limits, the limit of a transfer comes first",
			limits: shortDay, amount: 10_001,
			wantStatus: entity.DecisionRejected, wantRule: entity.RuleTransferLimit,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			decision := tt.limits.Decide(transferOf(t, tt.amount), tt.activity, time.Now())

			assert.Equal(t, tt.wantStatus, decision.Status)
			assert.Equal(t, tt.wantRule, decision.Rule)
			assert.Equal(t, tt.wantRule.Reason(), decision.Reason)
		})
	}
}

// Limits are meant to come from NewLimits. Thresholds that skipped it, zero or negative, do not
// become a way through: the rule with the threshold that cannot be used rejects even the first
// cent of an account with no activity.
func TestDecide_UnusableThresholdsApproveNothing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		limits   entity.Limits
		wantRule entity.Rule
	}{
		{
			name:     "no thresholds at all",
			limits:   entity.Limits{},
			wantRule: entity.RuleTransferLimit,
		},
		{
			name:     "a limit of a transfer of zero",
			limits:   entity.Limits{TransferAmount: 0, DailyAmount: 25_000, VelocityCount: 3, VelocityWindow: time.Minute},
			wantRule: entity.RuleTransferLimit,
		},
		{
			name:     "a negative limit of a transfer",
			limits:   entity.Limits{TransferAmount: -1, DailyAmount: 25_000, VelocityCount: 3, VelocityWindow: time.Minute},
			wantRule: entity.RuleTransferLimit,
		},
		{
			name:     "a daily limit of zero",
			limits:   entity.Limits{TransferAmount: 10_000, DailyAmount: 0, VelocityCount: 3, VelocityWindow: time.Minute},
			wantRule: entity.RuleDailyLimit,
		},
		{
			name:     "a negative daily limit",
			limits:   entity.Limits{TransferAmount: 10_000, DailyAmount: -1, VelocityCount: 3, VelocityWindow: time.Minute},
			wantRule: entity.RuleDailyLimit,
		},
		{
			name:     "a velocity count of zero",
			limits:   entity.Limits{TransferAmount: 10_000, DailyAmount: 25_000, VelocityCount: 0, VelocityWindow: time.Minute},
			wantRule: entity.RuleVelocity,
		},
		{
			name:     "a negative velocity count",
			limits:   entity.Limits{TransferAmount: 10_000, DailyAmount: 25_000, VelocityCount: -1, VelocityWindow: time.Minute},
			wantRule: entity.RuleVelocity,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			decision := tt.limits.Decide(transferOf(t, 1), entity.Activity{}, time.Now())

			assert.Equal(t, entity.DecisionRejected, decision.Status)
			assert.Equal(t, tt.wantRule, decision.Rule)
			assert.False(t, decision.Approved())
		})
	}
}

func TestVelocityRange(t *testing.T) {
	t.Parallel()

	requestedAt := time.Date(2026, 12, 3, 14, 7, 31, 0, time.UTC)

	after, before := testLimits(t).VelocityRange(requestedAt)

	assert.Equal(t, time.Date(2026, 12, 3, 13, 57, 31, 0, time.UTC), after)
	assert.Equal(t, time.Date(2026, 12, 3, 14, 17, 31, 0, time.UTC), before)
}

func TestRule_Reason(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		rule entity.Rule
		want string
	}{
		{"the limit of a transfer", entity.RuleTransferLimit, "transfer limit exceeded"},
		{"the daily limit", entity.RuleDailyLimit, "daily limit exceeded"},
		{"the velocity rule", entity.RuleVelocity, "too many transfers in a short period"},
		{"a rule that does not exist", entity.Rule("SOMETHING_ELSE"), ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.rule.Reason())
		})
	}
}

func TestDecision_Day(t *testing.T) {
	t.Parallel()

	decision := testLimits(t).Decide(transferOf(t, 1_500), entity.Activity{}, time.Date(2026, 12, 4, 0, 0, 5, 0, time.UTC))

	// The day of the request, not the day of the decision
	assert.Equal(t, time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC), decision.Day())
}

// Only APPROVED lets a transfer go ahead: a decision that was not taken, or that says anything
// else, does not.
func TestDecision_Approved(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		status entity.DecisionStatus
		want   bool
	}{
		{"an approval", entity.DecisionApproved, true},
		{"a rejection", entity.DecisionRejected, false},
		{"a decision that was not taken", "", false},
		{"a status that does not exist", "PENDING", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			decision := entity.Decision{Status: tt.status}

			assert.Equal(t, tt.want, decision.Approved())
		})
	}
}
