package entity_test

import (
	"math"
	"math/big"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The properties below are checked against generated entries instead of hand-picked ones. The
// seed is fixed, so every run generates the same entries, and a failure names its round.
const (
	propertySeed   = 20261204
	propertyRounds = 2000
)

var (
	generatedCurrencies = []string{"BRL", "USD", "EUR"}
	generatedAccounts   = []string{"acc-a", "acc-b", "acc-c", "transit:BRL", strings.Repeat("a", 64)}
)

// sideTotals are the debits and the credits of one currency, in numbers that cannot wrap around.
type sideTotals struct{ debits, credits *big.Int }

// holding is what one account has in one currency.
type holding struct{ accountID, currency string }

// totalsByCurrency adds up each side of each currency, apart from the code under test.
func totalsByCurrency(postings []entity.Posting) map[string]sideTotals {
	totals := map[string]sideTotals{}

	for _, posting := range postings {
		total, ok := totals[posting.Currency]
		if !ok {
			total = sideTotals{debits: new(big.Int), credits: new(big.Int)}
			totals[posting.Currency] = total
		}

		side := total.debits
		if posting.Side == entity.Credit {
			side = total.credits
		}

		side.Add(side, big.NewInt(posting.Amount))
	}

	return totals
}

// netByHolding is what the entries, together, put into each account: its credits minus its debits.
func netByHolding(entries ...*entity.JournalEntry) map[holding]*big.Int {
	net := map[holding]*big.Int{}

	for _, entry := range entries {
		for _, posting := range entry.Postings {
			key := holding{accountID: posting.AccountID, currency: posting.Currency}
			if net[key] == nil {
				net[key] = new(big.Int)
			}

			amount := big.NewInt(posting.Amount)
			if posting.Side == entity.Debit {
				amount.Neg(amount)
			}

			net[key].Add(net[key], amount)
		}
	}

	return net
}

// makesAnEntry restates the rules of a journal entry (ADR-0012), to tell which generated
// postings must be accepted: two sides or more, every posting well formed, and in each currency
// debits equal to credits, neither past what an amount can hold.
func makesAnEntry(postings []entity.Posting) bool {
	if len(postings) < 2 {
		return false
	}

	for _, posting := range postings {
		switch {
		case posting.AccountID == "" || len(posting.AccountID) > 64:
			return false
		case !slices.Contains(generatedCurrencies, posting.Currency):
			return false
		case posting.Side != entity.Debit && posting.Side != entity.Credit:
			return false
		case posting.Amount <= 0:
			return false
		}
	}

	for _, total := range totalsByCurrency(postings) {
		if total.debits.Cmp(total.credits) != 0 || !total.debits.IsInt64() {
			return false
		}
	}

	return true
}

// generatedTotal is what one side of a currency moves: usually a common amount, now and then
// the largest one or close to it, where a sum that wraps around would show.
func generatedTotal(random *rand.Rand) int64 {
	switch random.IntN(8) {
	case 0:
		return math.MaxInt64
	case 1:
		return math.MaxInt64 - random.Int64N(1000)
	default:
		return 8 + random.Int64N(1_000_000)
	}
}

// splitAmount divides a total into parts, each of one cent or more.
func splitAmount(random *rand.Rand, total int64, parts int) []int64 {
	amounts := make([]int64, 0, parts)
	left := total

	for toCome := parts - 1; toCome > 0; toCome-- {
		// Every part still to come keeps one cent for itself
		amount := 1 + random.Int64N(left-int64(toCome))

		amounts = append(amounts, amount)
		left -= amount
	}

	return append(amounts, left)
}

// balancedPostings generates the postings of a valid entry: one to three currencies, each with
// one to four debits and one to four credits of the same total, in no particular order.
func balancedPostings(random *rand.Rand) []entity.Posting {
	var postings []entity.Posting

	account := func() string { return generatedAccounts[random.IntN(len(generatedAccounts))] }
	currencies := 1 + random.IntN(len(generatedCurrencies))

	for _, index := range random.Perm(len(generatedCurrencies))[:currencies] {
		currency := generatedCurrencies[index]
		total := generatedTotal(random)

		for _, amount := range splitAmount(random, total, 1+random.IntN(4)) {
			postings = append(postings, entity.DebitOf(account(), currency, amount))
		}

		for _, amount := range splitAmount(random, total, 1+random.IntN(4)) {
			postings = append(postings, entity.CreditOf(account(), currency, amount))
		}
	}

	random.Shuffle(len(postings), func(i, j int) { postings[i], postings[j] = postings[j], postings[i] })

	return postings
}

// brokenPostings takes the postings of a valid entry and breaks one rule in them. Where it can,
// what it adds sums to zero by itself, so the rule that is broken is the only reason to refuse.
func brokenPostings(random *rand.Rand, postings []entity.Posting) []entity.Posting {
	target := &postings[random.IntN(len(postings))]
	currency := target.Currency

	// pair adds a debit and a credit of the same amount: balanced, whatever else is wrong with them
	pair := func(accountID, code string, amount int64) []entity.Posting {
		return append(postings, entity.DebitOf(accountID, code, amount), entity.CreditOf(accountID, code, amount))
	}

	switch random.IntN(11) {
	case 0:
		target.Amount--
	case 1:
		// The same amount, on the other side of the entry
		if target.Side == entity.Debit {
			target.Side = entity.Credit
		} else {
			target.Side = entity.Debit
		}
	case 2:
		// Another currency, so the amount is missing from one and unmatched in the other
		target.Currency = generatedCurrencies[(slices.Index(generatedCurrencies, currency)+1)%len(generatedCurrencies)]
	case 3:
		return postings[:len(postings)-1]
	case 4:
		return pair("acc-a", currency, 0)
	case 5:
		return pair("acc-a", currency, -1-random.Int64N(1000))
	case 6:
		return append(postings,
			entity.Posting{AccountID: "acc-a", Currency: currency, Side: "HOLD", Amount: 100},
			entity.CreditOf("acc-b", currency, 100))
	case 7:
		return pair("acc-a", strings.ToLower(currency), 100)
	case 8:
		return pair("", currency, 100)
	case 9:
		return pair(strings.Repeat("a", 65), currency, 100)
	default:
		// Both sides grow by the same amount, past what an amount can hold: equal, and still refused
		return pair("acc-a", currency, math.MaxInt64)
	}

	return postings
}

// generatedPostings generates the postings of a valid entry two times out of three, and of an
// entry with something wrong in it otherwise.
func generatedPostings(random *rand.Rand) []entity.Posting {
	postings := balancedPostings(random)

	if random.IntN(3) == 0 {
		return brokenPostings(random, postings)
	}

	return postings
}

// Money is moved and never created or destroyed: whatever postings NewJournalEntry is given, an
// entry it accepts sums to zero in each currency (ADR-0012).
func TestNewJournalEntry_Property_AcceptedEntriesBalanceInEveryCurrency(t *testing.T) {
	t.Parallel()

	random := rand.New(rand.NewPCG(propertySeed, 1))
	t.Logf("seed %d, %d rounds", propertySeed, propertyRounds)

	accepted := 0

	for round := range propertyRounds {
		postings := generatedPostings(random)
		given := slices.Clone(postings)

		entry, err := entity.NewJournalEntry(sagaID, entity.StepDebit, "generated", postings, noon)
		if err != nil {
			require.ErrorIs(t, err, entity.ErrInvalidEntry, "round %d: %+v", round, given)
			require.Nil(t, entry, "round %d", round)
			require.False(t, makesAnEntry(given), "round %d refused postings that follow every rule: %v: %+v", round, err, given)

			continue
		}

		accepted++

		require.Equal(t, given, entry.Postings, "round %d: the entry holds the postings it was given", round)

		for currency, total := range totalsByCurrency(entry.Postings) {
			require.Zero(t, total.debits.Cmp(total.credits),
				"round %d: %s has debits of %s and credits of %s: %+v", round, currency, total.debits, total.credits, given)
			require.True(t, total.debits.IsInt64(),
				"round %d: a side of %s totals %s, more than an amount can hold: %+v", round, currency, total.debits, given)
		}

		require.True(t, makesAnEntry(given), "round %d accepted postings that break a rule: %+v", round, given)
	}

	// Both answers must have been given often, or the property was checked against nothing
	assert.Greater(t, accepted, propertyRounds/2, "Entries accepted")
	assert.Greater(t, propertyRounds-accepted, propertyRounds/10, "Entries refused")
}

// The compensation of an entry undoes it exactly: the two together leave every account where it
// was, and what was undone once is not undone again (ADR-0012).
func TestJournalEntry_Property_ReversalNetsToZeroWithTheOriginal(t *testing.T) {
	t.Parallel()

	random := rand.New(rand.NewPCG(propertySeed, 2))
	t.Logf("seed %d, %d rounds", propertySeed, propertyRounds)

	for round := range propertyRounds {
		postings := balancedPostings(random)

		entry, err := entity.NewJournalEntry(sagaID, entity.StepDebit, "generated", postings, noon)
		require.NoError(t, err, "round %d: %+v", round, postings)

		reversal, err := entry.Reversal(noon.Add(time.Minute))
		require.NoError(t, err, "round %d: %+v", round, postings)

		require.Equal(t, entry.ID, reversal.ReversesEntryID, "round %d", round)
		require.Equal(t, postings, entry.Postings, "round %d: the original entry is untouched", round)
		require.Len(t, reversal.Postings, len(entry.Postings), "round %d", round)

		for i, posting := range entry.Postings {
			mirror := reversal.Postings[i]

			require.NotEqual(t, posting.Side, mirror.Side, "round %d, posting %d moves the opposite way", round, i)

			mirror.Side = posting.Side
			require.Equal(t, posting, mirror, "round %d, posting %d differs only in its side", round, i)
		}

		for account, net := range netByHolding(entry, reversal) {
			require.Zero(t, net.Sign(), "round %d: %s is left with %s %s: %+v", round, account.accountID, net, account.currency, postings)
		}

		_, err = reversal.Reversal(noon.Add(time.Hour))
		require.ErrorIs(t, err, entity.ErrInvalidEntry, "round %d: a reversal is not reversed", round)
	}
}
