package entity_test

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const sagaID = "01937b2a-8c1e-7000-8000-000000000001"

func TestNewJournalEntry(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		sagaID   string
		step     string
		postings []entity.Posting
	}{
		{
			name:   "a debit against the transit account",
			sagaID: sagaID,
			step:   "DEBIT",
			postings: []entity.Posting{
				entity.DebitOf("acc-source", "BRL", 1500),
				entity.CreditOf("transit", "BRL", 1500),
			},
		},
		{
			name: "an entry outside a saga, like a seed deposit",
			postings: []entity.Posting{
				entity.DebitOf("cash", "BRL", 100_000),
				entity.CreditOf("acc-new", "BRL", 100_000),
			},
		},
		{
			name: "one side split between two accounts",
			postings: []entity.Posting{
				entity.DebitOf("acc-source", "BRL", 1500),
				entity.CreditOf("acc-fee", "BRL", 100),
				entity.CreditOf("acc-destination", "BRL", 1400),
			},
		},
		{
			name: "two currencies, each summing to zero on its own",
			postings: []entity.Posting{
				entity.DebitOf("acc-brl", "BRL", 5000),
				entity.CreditOf("exchange-brl", "BRL", 5000),
				entity.DebitOf("exchange-usd", "USD", 1000),
				entity.CreditOf("acc-usd", "USD", 1000),
			},
		},
		{
			// The limit is on the total of a side, and the largest amount is still within it
			name: "sides that total the largest amount",
			postings: []entity.Posting{
				entity.DebitOf("acc-source", "BRL", math.MaxInt64),
				entity.CreditOf("acc-fee", "BRL", 1),
				entity.CreditOf("acc-destination", "BRL", math.MaxInt64-1),
			},
		},
		{
			name: "the smallest amount",
			postings: []entity.Posting{
				entity.DebitOf("acc-source", "BRL", 1),
				entity.CreditOf("transit", "BRL", 1),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			entry, err := entity.NewJournalEntry(tt.sagaID, tt.step, "a movement", tt.postings, noon)
			require.NoError(t, err)

			id, err := uuid.Parse(entry.ID)
			require.NoError(t, err)
			assert.Equal(t, uuid.Version(7), id.Version())

			assert.Equal(t, tt.sagaID, entry.SagaID)
			assert.Equal(t, tt.step, entry.Step)
			assert.Equal(t, "a movement", entry.Description)
			assert.Empty(t, entry.ReversesEntryID)
			assert.Equal(t, tt.postings, entry.Postings)
			assert.True(t, entry.CreatedAt.Equal(noon))
			assert.Equal(t, time.UTC, entry.CreatedAt.Location())
		})
	}
}

func TestNewJournalEntry_KeepsItsOwnPostings(t *testing.T) {
	t.Parallel()

	postings := []entity.Posting{
		entity.DebitOf("acc-source", "BRL", 1500),
		entity.CreditOf("transit", "BRL", 1500),
	}

	entry, err := entity.NewJournalEntry("", "", "", postings, noon)
	require.NoError(t, err)

	postings[0].Amount = 9999

	assert.EqualValues(t, 1500, entry.Postings[0].Amount, "The entry is not changed through the slice it was given")
}

// Each refusal is checked by what it says, so a case cannot pass for a rule other than its own.
func TestNewJournalEntry_Invalid(t *testing.T) {
	t.Parallel()

	const (
		needsSagaAndStep = "needs both the saga and the step"
		needsTwoSides    = "at least two sides"
		needsAnAmount    = "posting amount must be greater than zero"
		debitsPastLimit  = "the DEBIT postings in BRL add up to more than an amount can hold"
		creditsPastLimit = "the CREDIT postings in BRL add up to more than an amount can hold"
	)

	pair := []entity.Posting{
		entity.DebitOf("acc-source", "BRL", 1500),
		entity.CreditOf("transit", "BRL", 1500),
	}

	tests := []struct {
		name        string
		sagaID      string
		step        string
		postings    []entity.Posting
		wantMessage string
	}{
		{name: "a saga without a step", sagaID: sagaID, postings: pair, wantMessage: needsSagaAndStep},
		{name: "a step without a saga", step: "DEBIT", postings: pair, wantMessage: needsSagaAndStep},
		{name: "a saga id that is not a UUID", sagaID: "saga-1", step: "DEBIT", postings: pair, wantMessage: "saga id must be a UUID"},
		{name: "no postings", wantMessage: needsTwoSides},
		{name: "one posting only", postings: pair[:1], wantMessage: needsTwoSides},
		{
			name: "postings that do not balance",
			postings: []entity.Posting{
				entity.DebitOf("acc-source", "BRL", 1500),
				entity.CreditOf("transit", "BRL", 1400),
			},
			wantMessage: "postings do not sum to zero in BRL",
		},
		{
			name: "one cent between the sides",
			postings: []entity.Posting{
				entity.DebitOf("acc-source", "BRL", 1500),
				entity.CreditOf("transit", "BRL", 1501),
			},
			wantMessage: "postings do not sum to zero in BRL",
		},
		{
			name: "two debits and no credit",
			postings: []entity.Posting{
				entity.DebitOf("acc-source", "BRL", 1500),
				entity.DebitOf("transit", "BRL", 1500),
			},
			wantMessage: "postings do not sum to zero in BRL",
		},
		{
			name: "one currency balances and the other does not",
			postings: []entity.Posting{
				entity.DebitOf("acc-brl", "BRL", 5000),
				entity.CreditOf("exchange-brl", "BRL", 5000),
				entity.CreditOf("acc-usd", "USD", 1000),
			},
			wantMessage: "postings do not sum to zero in USD",
		},
		{
			// The amounts are equal, but a debit in one currency is not paid by a credit in another
			name: "a debit and a credit of the same amount in different currencies",
			postings: []entity.Posting{
				entity.DebitOf("acc-brl", "BRL", 1000),
				entity.CreditOf("acc-usd", "USD", 1000),
			},
			wantMessage: "postings do not sum to zero in",
		},
		{
			name: "an amount of zero",
			postings: []entity.Posting{
				entity.DebitOf("acc-source", "BRL", 0),
				entity.CreditOf("transit", "BRL", 0),
			},
			wantMessage: needsAnAmount,
		},
		{
			name: "a negative amount",
			postings: []entity.Posting{
				entity.DebitOf("acc-source", "BRL", -1500),
				entity.CreditOf("transit", "BRL", -1500),
			},
			wantMessage: needsAnAmount,
		},
		{
			// It would balance, if a negative amount were a way to move money the other way
			name: "a negative amount among postings that sum to zero",
			postings: []entity.Posting{
				entity.DebitOf("acc-source", "BRL", 1500),
				entity.DebitOf("acc-fee", "BRL", -100),
				entity.CreditOf("transit", "BRL", 1400),
			},
			wantMessage: needsAnAmount,
		},
		{
			name: "a side that does not exist",
			postings: []entity.Posting{
				{AccountID: "acc-source", Currency: "BRL", Side: "HOLD", Amount: 1500},
				entity.CreditOf("transit", "BRL", 1500),
			},
			wantMessage: "posting side must be DEBIT or CREDIT",
		},
		{
			name: "a posting without an account",
			postings: []entity.Posting{
				entity.DebitOf("", "BRL", 1500),
				entity.CreditOf("transit", "BRL", 1500),
			},
			wantMessage: "account id must have 1 to 64 characters",
		},
		{
			name: "an account id past the limit",
			postings: []entity.Posting{
				entity.DebitOf(strings.Repeat("a", 65), "BRL", 1500),
				entity.CreditOf("transit", "BRL", 1500),
			},
			wantMessage: "account id must have 1 to 64 characters",
		},
		{
			name: "a currency that is not a code",
			postings: []entity.Posting{
				entity.DebitOf("acc-source", "real", 1500),
				entity.CreditOf("transit", "real", 1500),
			},
			wantMessage: "currency must be an ISO 4217 code",
		},
		{
			// 2^64 in all: an int64 sum of them wraps around to exactly zero
			name: "debits that wrap around to zero, against no credit",
			postings: []entity.Posting{
				entity.DebitOf("acc-source", "BRL", math.MaxInt64),
				entity.DebitOf("acc-source", "BRL", math.MaxInt64),
				entity.DebitOf("acc-source", "BRL", 2),
			},
			wantMessage: debitsPastLimit,
		},
		{
			name: "credits that wrap around to zero, against no debit",
			postings: []entity.Posting{
				entity.CreditOf("acc-destination", "BRL", math.MaxInt64),
				entity.CreditOf("acc-destination", "BRL", math.MaxInt64),
				entity.CreditOf("acc-destination", "BRL", 2),
			},
			wantMessage: creditsPastLimit,
		},
		{
			// 2^64 + 1500 in credits: wrapped around, it is the 1500 of the debit
			name: "credits that wrap around to the amount of the debit",
			postings: []entity.Posting{
				entity.DebitOf("acc-source", "BRL", 1500),
				entity.CreditOf("acc-destination", "BRL", math.MaxInt64),
				entity.CreditOf("acc-destination", "BRL", math.MaxInt64),
				entity.CreditOf("acc-destination", "BRL", 1502),
			},
			wantMessage: creditsPastLimit,
		},
		{
			// Each side wraps around to the same -2, so their difference is zero
			name: "two debits of the largest amount against credits that wrap to the same sum",
			postings: []entity.Posting{
				entity.DebitOf("acc-source", "BRL", math.MaxInt64),
				entity.DebitOf("acc-source", "BRL", math.MaxInt64),
				entity.CreditOf("acc-destination", "BRL", math.MaxInt64),
				entity.CreditOf("acc-destination", "BRL", math.MaxInt64),
			},
			wantMessage: debitsPastLimit,
		},
		{
			name: "sides that are equal, one past the largest amount",
			postings: []entity.Posting{
				entity.DebitOf("acc-source", "BRL", math.MaxInt64),
				entity.DebitOf("acc-source", "BRL", 1),
				entity.CreditOf("acc-destination", "BRL", math.MaxInt64),
				entity.CreditOf("acc-destination", "BRL", 1),
			},
			wantMessage: debitsPastLimit,
		},
		{
			// The other currency is fine: each one is checked on its own
			name: "one currency balances and the other wraps around",
			postings: []entity.Posting{
				entity.DebitOf("acc-brl", "BRL", 5000),
				entity.CreditOf("exchange-brl", "BRL", 5000),
				entity.DebitOf("exchange-usd", "USD", math.MaxInt64),
				entity.DebitOf("exchange-usd", "USD", math.MaxInt64),
				entity.DebitOf("exchange-usd", "USD", 2),
			},
			wantMessage: "the DEBIT postings in USD add up to more than an amount can hold",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			entry, err := entity.NewJournalEntry(tt.sagaID, tt.step, "", tt.postings, noon)

			require.ErrorIs(t, err, entity.ErrInvalidEntry)
			assert.Contains(t, err.Error(), tt.wantMessage)
			assert.Nil(t, entry)
		})
	}
}

func TestJournalEntry_PostingOn(t *testing.T) {
	t.Parallel()

	entry, err := entity.NewJournalEntry(sagaID, "DEBIT", "a movement", []entity.Posting{
		entity.DebitOf("acc-source", "BRL", 1500),
		entity.CreditOf("transit:BRL", "BRL", 1500),
	}, noon)
	require.NoError(t, err)

	debit, ok := entry.PostingOn(entity.Debit)
	require.True(t, ok)
	assert.Equal(t, entity.DebitOf("acc-source", "BRL", 1500), debit)

	credit, ok := entry.PostingOn(entity.Credit)
	require.True(t, ok)
	assert.Equal(t, entity.CreditOf("transit:BRL", "BRL", 1500), credit)

	_, ok = (&entity.JournalEntry{}).PostingOn(entity.Debit)
	assert.False(t, ok, "An entry with no postings has no side to read")
}

// The compensation of a step is an append: a new entry that mirrors the old one and names it,
// never an UPDATE or a DELETE (ADR-0012).
func TestJournalEntry_Reversal(t *testing.T) {
	t.Parallel()

	debit, err := entity.NewJournalEntry(sagaID, "DEBIT", "transfer debit", []entity.Posting{
		entity.DebitOf("acc-source", "BRL", 1500),
		entity.CreditOf("transit:BRL", "BRL", 1500),
	}, noon)
	require.NoError(t, err)

	reversal, err := debit.Reversal(noon.Add(time.Minute).In(time.FixedZone("BRT", -3*60*60)))
	require.NoError(t, err)

	assert.NotEqual(t, debit.ID, reversal.ID, "The reversal is an entry of its own")
	assert.Equal(t, debit.SagaID, reversal.SagaID, "In the same saga")
	assert.Equal(t, entity.StepReversal, reversal.Step)
	assert.Equal(t, debit.ID, reversal.ReversesEntryID, "And it names what it undoes")
	assert.Equal(t, "reversal of entry "+debit.ID, reversal.Description)
	assert.True(t, reversal.CreatedAt.Equal(noon.Add(time.Minute)), "It is written when the step is undone")
	assert.Equal(t, time.UTC, reversal.CreatedAt.Location())

	assert.Equal(t, []entity.Posting{
		entity.CreditOf("acc-source", "BRL", 1500),
		entity.DebitOf("transit:BRL", "BRL", 1500),
	}, reversal.Postings, "Each posting moves the same amount the opposite way")

	assert.Equal(t, debit.Postings, []entity.Posting{
		entity.DebitOf("acc-source", "BRL", 1500),
		entity.CreditOf("transit:BRL", "BRL", 1500),
	}, "The original entry is untouched")
}

func TestJournalEntry_Reversal_Invalid(t *testing.T) {
	t.Parallel()

	postings := []entity.Posting{
		entity.DebitOf("acc-source", "BRL", 1500),
		entity.CreditOf("transit:BRL", "BRL", 1500),
	}

	deposit, err := entity.NewJournalEntry("", "", "a deposit", postings, noon)
	require.NoError(t, err)

	debit, err := entity.NewJournalEntry(sagaID, "DEBIT", "transfer debit", postings, noon)
	require.NoError(t, err)

	reversal, err := debit.Reversal(noon)
	require.NoError(t, err)

	// An entry read back from the books is not built by NewJournalEntry, so nothing has checked it
	readBack := func(sides ...entity.Posting) *entity.JournalEntry {
		return &entity.JournalEntry{ID: debit.ID, SagaID: sagaID, Step: entity.StepDebit, CreatedAt: noon, Postings: sides}
	}

	tests := []struct {
		name        string
		entry       *entity.JournalEntry
		wantMessage string
	}{
		{
			name:        "an entry outside a saga is not reversed by a saga",
			entry:       deposit,
			wantMessage: "only the entry of a saga step is reversed by a saga",
		},
		{
			// Undoing the undo would be the original entry again
			name:        "a reversal is not reversed",
			entry:       reversal,
			wantMessage: "a reversal is not reversed",
		},
		{
			name:        "an entry with no postings has nothing to mirror",
			entry:       readBack(),
			wantMessage: "at least two sides",
		},
		{
			name:        "an entry with one side only has no balanced mirror",
			entry:       readBack(postings[0]),
			wantMessage: "at least two sides",
		},
		{
			name:        "an entry that does not balance has no balanced mirror",
			entry:       readBack(entity.DebitOf("acc-source", "BRL", 1500), entity.CreditOf("transit:BRL", "BRL", 1400)),
			wantMessage: "postings do not sum to zero in BRL",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mirror, err := tt.entry.Reversal(noon.Add(time.Minute))

			require.ErrorIs(t, err, entity.ErrInvalidEntry)
			assert.Contains(t, err.Error(), tt.wantMessage)
			assert.Nil(t, mirror)
		})
	}
}
