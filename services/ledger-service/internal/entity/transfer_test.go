package entity_test

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewTransfer(t *testing.T) {
	t.Parallel()

	transfer, err := entity.NewTransfer(sagaID, "acc-001", "acc-002", 1500, "BRL",
		noon.In(time.FixedZone("BRT", -3*60*60)).Add(123*time.Nanosecond))
	require.NoError(t, err)

	assert.Equal(t, sagaID, transfer.ID)
	assert.Equal(t, "acc-001", transfer.SourceAccountID)
	assert.Equal(t, "acc-002", transfer.DestinationAccountID)
	assert.EqualValues(t, 1500, transfer.Amount)
	assert.Equal(t, "BRL", transfer.Currency)
	assert.Equal(t, time.UTC, transfer.RequestedAt.Location(), "Times are kept in UTC")
	assert.True(t, transfer.RequestedAt.Equal(noon), "And cut to microseconds, as PostgreSQL stores them")
}

func TestNewTransfer_Invalid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		id          string
		source      string
		destination string
		amount      int64
		currency    string
		requestedAt time.Time
		wantMessage string
	}{
		{"an id that is not a UUID", "transfer-1", "acc-001", "acc-002", 1500, "BRL", noon, "id must be a UUID"},
		{"no id", "", "acc-001", "acc-002", 1500, "BRL", noon, "id must be a UUID"},
		{"no source account", sagaID, "", "acc-002", 1500, "BRL", noon, "source account id must have"},
		{"a source account past the limit", sagaID, strings.Repeat("a", 65), "acc-002", 1500, "BRL", noon, "source account id must have"},
		{"no destination account", sagaID, "acc-001", "", 1500, "BRL", noon, "destination account id must have"},
		{"a destination account past the limit", sagaID, "acc-001", strings.Repeat("a", 65), 1500, "BRL", noon, "destination account id must have"},
		{"the same account on both sides", sagaID, "acc-001", "acc-001", 1500, "BRL", noon, "two different accounts"},
		{"an amount of zero", sagaID, "acc-001", "acc-002", 0, "BRL", noon, "amount must be greater than zero"},
		{"a negative amount", sagaID, "acc-001", "acc-002", -1, "BRL", noon, "amount must be greater than zero"},
		{"a currency in lowercase", sagaID, "acc-001", "acc-002", 1500, "brl", noon, "currency must be an ISO 4217 code"},
		{"no currency", sagaID, "acc-001", "acc-002", 1500, "", noon, "currency must be an ISO 4217 code"},
		{"no time of the request", sagaID, "acc-001", "acc-002", 1500, "BRL", time.Time{}, "the time of the request is required"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer, err := entity.NewTransfer(tt.id, tt.source, tt.destination, tt.amount, tt.currency, tt.requestedAt)

			require.ErrorIs(t, err, entity.ErrInvalidTransfer)
			assert.Contains(t, err.Error(), tt.wantMessage)
			assert.Nil(t, transfer)
		})
	}
}

// A transfer at the edge of what is valid still makes the entries of its steps: the amount of a
// step is the total of each side of its entry, and the largest amount is within that limit.
func TestNewTransfer_AcceptsTheLimits(t *testing.T) {
	t.Parallel()

	longest := strings.Repeat("a", 64)

	tests := []struct {
		name        string
		source      string
		destination string
		amount      int64
	}{
		{"the smallest amount", "acc-001", "acc-002", 1},
		{"the largest amount", "acc-001", "acc-002", math.MaxInt64},
		{"the longest source account id", longest, "acc-002", 1500},
		{"the longest destination account id", "acc-001", longest, 1500},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer, err := entity.NewTransfer(sagaID, tt.source, tt.destination, tt.amount, "BRL", noon)
			require.NoError(t, err)

			debit, err := transfer.DebitEntry(noon)
			require.NoError(t, err)
			assert.Equal(t, entity.DebitOf(tt.source, "BRL", tt.amount), debit.Postings[0])

			credit, err := transfer.CreditEntry(noon)
			require.NoError(t, err)
			assert.Equal(t, entity.CreditOf(tt.destination, "BRL", tt.amount), credit.Postings[1])

			_, err = debit.Reversal(noon)
			assert.NoError(t, err)
		})
	}
}

// The two steps of a transfer are balanced entries of their own, both through the transit
// account of the currency, so the transit reads zero once both are posted (ADR-0012).
func TestTransfer_StepEntries(t *testing.T) {
	t.Parallel()

	transfer, err := entity.NewTransfer(sagaID, "acc-001", "acc-002", 1500, "BRL", noon)
	require.NoError(t, err)

	assert.Equal(t, "transit:BRL", transfer.TransitAccountID())

	tests := []struct {
		name  string
		build func(now time.Time) (*entity.JournalEntry, error)
		step  string
		want  []entity.Posting
	}{
		{
			name:  "the debit holds the amount in transit",
			build: transfer.DebitEntry,
			step:  entity.StepDebit,
			want: []entity.Posting{
				entity.DebitOf("acc-001", "BRL", 1500),
				entity.CreditOf("transit:BRL", "BRL", 1500),
			},
		},
		{
			name:  "the credit hands the amount to the destination",
			build: transfer.CreditEntry,
			step:  entity.StepCredit,
			want: []entity.Posting{
				entity.DebitOf("transit:BRL", "BRL", 1500),
				entity.CreditOf("acc-002", "BRL", 1500),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			entry, err := tt.build(noon)
			require.NoError(t, err)

			assert.Equal(t, sagaID, entry.SagaID, "The transfer is the saga of its entries")
			assert.Equal(t, tt.step, entry.Step)
			assert.Equal(t, tt.want, entry.Postings)
			assert.Empty(t, entry.ReversesEntryID, "A step forward reverses nothing")
		})
	}
}

// The entries of a saga, together, move the amount once or not at all. The transit account
// holds it only between the debit and the step that ends the saga, and the ledger sums to zero
// at every point on the way (ADR-0012).
func TestTransfer_EntriesOfASaga(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		steps []string
		want  map[string]int64 // what each account is left with: its credits minus its debits
	}{
		{
			name:  "debited, and waiting for the credit",
			steps: []string{entity.StepDebit},
			want:  map[string]int64{"acc-001": -1500, "transit:BRL": 1500},
		},
		{
			name:  "debited and credited",
			steps: []string{entity.StepDebit, entity.StepCredit},
			want:  map[string]int64{"acc-001": -1500, "transit:BRL": 0, "acc-002": 1500},
		},
		{
			name:  "debited and reversed, after a credit that failed",
			steps: []string{entity.StepDebit, entity.StepReversal},
			want:  map[string]int64{"acc-001": 0, "transit:BRL": 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer, err := entity.NewTransfer(sagaID, "acc-001", "acc-002", 1500, "BRL", noon)
			require.NoError(t, err)

			var (
				debit    *entity.JournalEntry
				balances = map[string]int64{}
				ledger   int64
			)

			for _, step := range tt.steps {
				var entry *entity.JournalEntry

				switch step {
				case entity.StepDebit:
					entry, err = transfer.DebitEntry(noon)
					debit = entry
				case entity.StepCredit:
					entry, err = transfer.CreditEntry(noon)
				case entity.StepReversal:
					entry, err = debit.Reversal(noon)
				}

				require.NoError(t, err)
				assert.Equal(t, step, entry.Step, "One entry per step, named after it")
				assert.Equal(t, transfer.ID, entry.SagaID)

				for _, posting := range entry.Postings {
					amount := posting.Amount
					if posting.Side == entity.Debit {
						amount = -amount
					}

					balances[posting.AccountID] += amount
					ledger += amount
				}

				assert.Zero(t, ledger, "The ledger sums to zero after the %s step", step)
			}

			assert.Equal(t, tt.want, balances)
		})
	}
}
