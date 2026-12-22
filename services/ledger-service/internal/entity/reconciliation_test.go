package entity_test

import (
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/stretchr/testify/assert"
)

func TestCurrencyBooks_Findings(t *testing.T) {
	t.Parallel()

	oldest := noon.Add(-10 * time.Minute)

	tests := []struct {
		name  string
		books entity.CurrencyBooks
		want  []entity.Finding
	}{
		{
			name:  "books with no movement are sound",
			books: entity.CurrencyBooks{Currency: "BRL"},
		},
		{
			name: "a transit account that holds exactly the sagas in flight is sound",
			books: entity.CurrencyBooks{
				Currency: "BRL", TransitBalance: 4500, InFlightAmount: 4500, InFlightSagas: 2,
			},
		},
		{
			name:  "postings that sum above zero created money",
			books: entity.CurrencyBooks{Currency: "BRL", PostingsSum: 500},
			want: []entity.Finding{
				{Kind: entity.FindingGlobalSum, Currency: "BRL", Expected: 0, Actual: 500},
			},
		},
		{
			name:  "postings that sum below zero destroyed money",
			books: entity.CurrencyBooks{Currency: "USD", PostingsSum: -1},
			want: []entity.Finding{
				{Kind: entity.FindingGlobalSum, Currency: "USD", Expected: 0, Actual: -1},
			},
		},
		{
			name:  "a transit balance with no saga in flight is not explained",
			books: entity.CurrencyBooks{Currency: "BRL", TransitBalance: 1500},
			want: []entity.Finding{
				{Kind: entity.FindingTransitBalance, Currency: "BRL", Expected: 0, Actual: 1500},
			},
		},
		{
			name: "a transit balance above the sagas in flight is not explained",
			books: entity.CurrencyBooks{
				Currency: "BRL", TransitBalance: 2000, InFlightAmount: 1500, InFlightSagas: 1,
			},
			want: []entity.Finding{
				{Kind: entity.FindingTransitBalance, Currency: "BRL", Expected: 1500, Actual: 2000, Sagas: 1},
			},
		},
		{
			name: "a transit balance below the sagas in flight is not explained",
			books: entity.CurrencyBooks{
				Currency: "BRL", TransitBalance: 0, InFlightAmount: 1500, InFlightSagas: 1,
			},
			want: []entity.Finding{
				{Kind: entity.FindingTransitBalance, Currency: "BRL", Expected: 1500, Actual: 0, Sagas: 1},
			},
		},
		{
			name:  "a negative transit balance is not explained",
			books: entity.CurrencyBooks{Currency: "BRL", TransitBalance: -1500},
			want: []entity.Finding{
				{Kind: entity.FindingTransitBalance, Currency: "BRL", Expected: 0, Actual: -1500},
			},
		},
		{
			name:  "customer balances that are not the sum of their postings",
			books: entity.CurrencyBooks{Currency: "BRL", CachedBalanceDrift: 250, DriftedAccounts: 2},
			want: []entity.Finding{
				{Kind: entity.FindingCachedBalance, Currency: "BRL", Expected: 0, Actual: 250, Accounts: 2},
			},
		},
		{
			name: "stuck sagas are reported and their money is explained",
			books: entity.CurrencyBooks{
				Currency: "BRL", TransitBalance: 4500, InFlightAmount: 4500, InFlightSagas: 3,
				StuckAmount: 3000, StuckSagas: 2, StuckSagaIDs: []string{"saga-1", "saga-2"}, OldestStuckAt: oldest,
			},
			want: []entity.Finding{
				{
					Kind: entity.FindingStuckSagas, Currency: "BRL", Expected: 0, Actual: 3000,
					Sagas: 2, SagaIDs: []string{"saga-1", "saga-2"}, OldestAt: oldest,
				},
			},
		},
		{
			name: "everything wrong at once is reported check by check",
			books: entity.CurrencyBooks{
				Currency: "BRL", PostingsSum: 700, TransitBalance: 2200, InFlightAmount: 1500, InFlightSagas: 1,
				StuckAmount: 1500, StuckSagas: 1, StuckSagaIDs: []string{"saga-1"}, OldestStuckAt: oldest,
			},
			want: []entity.Finding{
				{Kind: entity.FindingGlobalSum, Currency: "BRL", Expected: 0, Actual: 700},
				{Kind: entity.FindingTransitBalance, Currency: "BRL", Expected: 1500, Actual: 2200, Sagas: 1},
				{
					Kind: entity.FindingStuckSagas, Currency: "BRL", Expected: 0, Actual: 1500,
					Sagas: 1, SagaIDs: []string{"saga-1"}, OldestAt: oldest,
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.books.Findings())
		})
	}
}

func TestCurrencyBooks_UnexplainedTransit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		transit  int64
		inFlight int64
		want     int64
	}{
		{"nothing in transit, nothing in flight", 0, 0, 0},
		{"the transit holds what is in flight", 1500, 1500, 0},
		{"the transit holds more than is in flight", 2000, 1500, 500},
		{"the transit holds less than is in flight", 1000, 1500, -500},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			books := entity.CurrencyBooks{TransitBalance: tt.transit, InFlightAmount: tt.inFlight}

			assert.Equal(t, tt.want, books.UnexplainedTransit())
		})
	}
}

func TestFinding_DifferenceAndSeverity(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		finding        entity.Finding
		wantDifference int64
		wantDivergence bool
	}{
		{
			name:           "money created is a divergence, positive",
			finding:        entity.Finding{Kind: entity.FindingGlobalSum, Actual: 500},
			wantDifference: 500,
			wantDivergence: true,
		},
		{
			name:           "money destroyed is a divergence, negative",
			finding:        entity.Finding{Kind: entity.FindingGlobalSum, Actual: -500},
			wantDifference: -500,
			wantDivergence: true,
		},
		{
			name:           "a transit account short of its sagas is a divergence, negative",
			finding:        entity.Finding{Kind: entity.FindingTransitBalance, Expected: 1500, Actual: 1000},
			wantDifference: -500,
			wantDivergence: true,
		},
		{
			name:           "stuck sagas are a warning, for the amount that waits",
			finding:        entity.Finding{Kind: entity.FindingStuckSagas, Actual: 3000, Sagas: 2},
			wantDifference: 3000,
			wantDivergence: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantDifference, tt.finding.Difference())
			assert.Equal(t, tt.wantDivergence, tt.finding.IsDivergence())
		})
	}
}

func TestReconciliationReport(t *testing.T) {
	t.Parallel()

	sound := entity.CurrencyBooks{Currency: "BRL", TransitBalance: 1500, InFlightAmount: 1500, InFlightSagas: 1}
	stuck := entity.CurrencyBooks{
		Currency: "EUR", TransitBalance: 900, InFlightAmount: 900, InFlightSagas: 1,
		StuckAmount: 900, StuckSagas: 1, StuckSagaIDs: []string{"saga-1"}, OldestStuckAt: noon,
	}
	unbalanced := entity.CurrencyBooks{Currency: "USD", PostingsSum: 250}
	leaking := entity.CurrencyBooks{Currency: "GBP", TransitBalance: 40}

	tests := []struct {
		name         string
		books        []entity.CurrencyBooks
		wantKinds    []entity.FindingKind
		wantCurrency []string
		wantDiverged bool
	}{
		{
			name: "a ledger with no postings is sound",
		},
		{
			name:  "sound books in every currency",
			books: []entity.CurrencyBooks{sound, {Currency: "USD"}},
		},
		{
			name:         "stuck sagas alone do not diverge",
			books:        []entity.CurrencyBooks{sound, stuck},
			wantKinds:    []entity.FindingKind{entity.FindingStuckSagas},
			wantCurrency: []string{"EUR"},
		},
		{
			name:         "a divergence in one currency does not flag the others",
			books:        []entity.CurrencyBooks{sound, unbalanced},
			wantKinds:    []entity.FindingKind{entity.FindingGlobalSum},
			wantCurrency: []string{"USD"},
			wantDiverged: true,
		},
		{
			name:         "the findings follow the currencies",
			books:        []entity.CurrencyBooks{stuck, leaking, sound, unbalanced},
			wantKinds:    []entity.FindingKind{entity.FindingStuckSagas, entity.FindingTransitBalance, entity.FindingGlobalSum},
			wantCurrency: []string{"EUR", "GBP", "USD"},
			wantDiverged: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			report := entity.ReconciliationReport{CheckedAt: noon, Books: tt.books}

			var (
				kinds      []entity.FindingKind
				currencies []string
			)

			for _, finding := range report.Findings() {
				kinds = append(kinds, finding.Kind)
				currencies = append(currencies, finding.Currency)
			}

			assert.Equal(t, tt.wantKinds, kinds)
			assert.Equal(t, tt.wantCurrency, currencies)
			assert.Equal(t, tt.wantDiverged, report.Diverged())
		})
	}
}
