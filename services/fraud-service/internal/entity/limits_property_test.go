package entity_test

import (
	"math"
	"math/big"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/fraud-service/internal/entity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The property below is checked against generated transfers instead of hand-picked ones. The
// seed is fixed, so every run generates the same transfers, and a failure names its round.
const (
	propertySeed   = 20261204
	propertyRounds = 3000
)

// generatedAmount is an amount of any size: a few cents, a common amount, or one close to the
// largest an int64 holds, where a sum that wraps around would show.
func generatedAmount(random *rand.Rand) int64 {
	switch random.IntN(4) {
	case 0:
		return 1 + random.Int64N(10)
	case 1:
		return math.MaxInt64 - random.Int64N(10)
	case 2:
		return math.MaxInt64/2 + random.Int64N(10)
	default:
		return 1 + random.Int64N(100_000)
	}
}

// around is a value one below a threshold, on it, or one above it, kept within lowest and the
// largest amount: the three places where a rule changes its answer.
func around(random *rand.Rand, threshold, lowest int64) int64 {
	switch random.IntN(3) {
	case 0:
		if threshold > lowest {
			return threshold - 1
		}
	case 1:
		if threshold < math.MaxInt64 {
			return threshold + 1
		}
	}

	return max(threshold, lowest)
}

// brokenRule restates the rules in numbers that cannot overflow: what the day already has is
// added to the transfer and compared with the limit, which Decide avoids doing in an int64.
func brokenRule(limits entity.Limits, amount int64, activity entity.Activity) entity.Rule {
	day := new(big.Int).Add(big.NewInt(activity.DailyTotal), big.NewInt(amount))

	switch {
	case amount > limits.TransferAmount:
		return entity.RuleTransferLimit
	case day.Cmp(big.NewInt(limits.DailyAmount)) > 0:
		return entity.RuleDailyLimit
	case activity.RecentTransfers >= limits.VelocityCount:
		return entity.RuleVelocity
	}

	return ""
}

// Whatever the thresholds, the transfer and the activity of its account, Decide rejects by the
// first rule that is broken and approves when none is, at any size of amount.
func TestDecide_Property_RejectsByTheFirstRuleBroken(t *testing.T) {
	t.Parallel()

	random := rand.New(rand.NewPCG(propertySeed, 1))
	t.Logf("seed %d, %d rounds", propertySeed, propertyRounds)

	decided := map[entity.Rule]int{}

	for round := range propertyRounds {
		limits, err := entity.NewLimits(generatedAmount(random), generatedAmount(random), 1+random.IntN(4), time.Minute)
		require.NoError(t, err, "round %d", round)

		// Half of the transfers are right at the limit of a transfer, the others anywhere
		amount := generatedAmount(random)
		if random.IntN(2) == 0 {
			amount = around(random, limits.TransferAmount, 1)
		}

		// Likewise for the day: half of the totals leave room for about this transfer
		activity := entity.Activity{DailyTotal: generatedAmount(random) - 1, RecentTransfers: random.IntN(6)}
		if random.IntN(2) == 0 && limits.DailyAmount >= amount {
			activity.DailyTotal = around(random, limits.DailyAmount-amount, 0)
		}

		want := brokenRule(limits, amount, activity)

		decision := limits.Decide(transferOf(t, amount), activity, time.Now())

		require.Equal(t, want, decision.Rule, "round %d: %d with %+v under %+v", round, amount, activity, limits)
		require.Equal(t, want.Reason(), decision.Reason, "round %d", round)
		require.Equal(t, want == "", decision.Approved(), "round %d: %d with %+v under %+v", round, amount, activity, limits)

		decided[decision.Rule]++
	}

	// Every answer must have been given often, or the property was checked against little
	for _, rule := range []entity.Rule{"", entity.RuleTransferLimit, entity.RuleDailyLimit, entity.RuleVelocity} {
		assert.Greater(t, decided[rule], propertyRounds/20, "Transfers decided by %q", rule)
	}
}
