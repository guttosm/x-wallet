package reconciliation_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/reconciliation"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

const (
	// tick is the interval of the loops under test: short, so a test sees several passes.
	tick = 5 * time.Millisecond

	// never is the interval of a loop that must not get to its second pass during a test.
	never = time.Hour

	// grace is how long the sagas of these tests may stay in flight.
	grace = 5 * time.Minute

	// patience is how long a test waits for the loop to do what it must.
	patience = 10 * time.Second
)

var errDatabaseDown = errors.New("database down")

// The books the fake repository answers with.
var (
	soundBooks = []entity.CurrencyBooks{
		{Currency: "BRL", TransitBalance: 1500, InFlightAmount: 1500, InFlightSagas: 1},
		{Currency: "USD"},
	}

	divergedBooks = []entity.CurrencyBooks{
		{Currency: "BRL", PostingsSum: 500, TransitBalance: 2000, InFlightAmount: 1500, InFlightSagas: 1},
		{Currency: "USD"},
	}

	stuckBooks = []entity.CurrencyBooks{
		{
			Currency: "BRL", TransitBalance: 1500, InFlightAmount: 1500, InFlightSagas: 1,
			StuckAmount: 1500, StuckSagas: 1, StuckSagaIDs: []string{"0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17"},
			OldestStuckAt: time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC),
		},
	}
)

// answer is what the fake repository returns on one pass.
type answer struct {
	books []entity.CurrencyBooks
	err   error

	// block makes the pass wait until its context is cancelled, as a database that stopped answering.
	block bool
}

// fakeRepository answers each pass with the next of its answers, and repeats the last one.
type fakeRepository struct {
	mu          sync.Mutex
	answers     []answer
	calls       int
	stuckBefore []time.Time

	// released is closed when a pass that was blocked is let go by its context.
	released     chan struct{}
	releasedOnce sync.Once
}

func newFakeRepository(answers ...answer) *fakeRepository {
	return &fakeRepository{answers: answers, released: make(chan struct{})}
}

func (f *fakeRepository) ReadBooks(ctx context.Context, stuckBefore time.Time) ([]entity.CurrencyBooks, error) {
	f.mu.Lock()
	next := f.answers[min(f.calls, len(f.answers)-1)]
	f.calls++
	f.stuckBefore = append(f.stuckBefore, stuckBefore)
	f.mu.Unlock()

	if next.block {
		<-ctx.Done()
		f.releasedOnce.Do(func() { close(f.released) })

		return nil, ctx.Err()
	}

	return next.books, next.err
}

func (f *fakeRepository) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.calls
}

func (f *fakeRepository) lastStuckBefore() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.stuckBefore[len(f.stuckBefore)-1]
}

// recordingAlerter keeps what the reconciler reported.
type recordingAlerter struct {
	mu       sync.Mutex
	findings []entity.Finding
	failures []error
}

func (a *recordingAlerter) Alert(_ context.Context, finding entity.Finding) {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.findings = append(a.findings, finding)
}

func (a *recordingAlerter) Failed(_ context.Context, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.failures = append(a.failures, err)
}

func (a *recordingAlerter) alerted() []entity.Finding {
	a.mu.Lock()
	defer a.mu.Unlock()

	return append([]entity.Finding(nil), a.findings...)
}

func (a *recordingAlerter) failed() []error {
	a.mu.Lock()
	defer a.mu.Unlock()

	return append([]error(nil), a.failures...)
}

// kindsOf lists what the findings are, in order.
func kindsOf(findings []entity.Finding) []entity.FindingKind {
	var kinds []entity.FindingKind

	for _, finding := range findings {
		kinds = append(kinds, finding.Kind)
	}

	return kinds
}

// waitFor fails the test unless the channel is closed in time.
func waitFor(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()

	select {
	case <-done:
	case <-time.After(patience):
		require.FailNow(t, what)
	}
}

func TestReconciler_Run_AlertsWhatTheBooksSay(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		books        []entity.CurrencyBooks
		wantKinds    []entity.FindingKind
		wantDiverged bool
	}{
		{
			name:  "sound books raise nothing",
			books: soundBooks,
		},
		{
			name: "a ledger with no postings raises nothing",
		},
		{
			name:         "each divergence is alerted",
			books:        divergedBooks,
			wantKinds:    []entity.FindingKind{entity.FindingGlobalSum, entity.FindingTransitBalance},
			wantDiverged: true,
		},
		{
			name:      "stuck sagas are alerted and are no divergence",
			books:     stuckBooks,
			wantKinds: []entity.FindingKind{entity.FindingStuckSagas},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			repo := newFakeRepository(answer{books: tt.books})
			alerter := &recordingAlerter{}
			before := time.Now().UTC().Truncate(time.Microsecond)

			report, err := reconciliation.NewReconciler(repo, alerter, never, grace).Run(context.Background())
			require.NoError(t, err)

			assert.Equal(t, tt.books, report.Books)
			assert.False(t, report.CheckedAt.Before(before), "The report says when the books were read")
			assert.Equal(t, tt.wantDiverged, report.Diverged())

			assert.Equal(t, report.Findings(), alerter.alerted(), "Every finding of the report is alerted, in order")
			assert.Equal(t, tt.wantKinds, kindsOf(alerter.alerted()))
			assert.Empty(t, alerter.failed())
		})
	}
}

func TestReconciler_Run_GracePeriod(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		stuckAfter time.Duration
	}{
		{"a saga is stuck once its debit is older than the grace period", grace},
		{"a short grace period", time.Second},
		{"no grace period reports no saga as stuck", 0},
		{"a negative grace period reports no saga as stuck", -time.Minute},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			repo := newFakeRepository(answer{books: soundBooks})

			report, err := reconciliation.NewReconciler(repo, &recordingAlerter{}, never, tt.stuckAfter).Run(context.Background())
			require.NoError(t, err)

			if tt.stuckAfter <= 0 {
				assert.True(t, repo.lastStuckBefore().IsZero(), "No debit is older than the zero time")
				return
			}

			assert.Equal(t, report.CheckedAt.Add(-tt.stuckAfter), repo.lastStuckBefore())
		})
	}
}

func TestReconciler_Run_BooksThatCannotBeRead(t *testing.T) {
	t.Parallel()

	repo := newFakeRepository(answer{err: errDatabaseDown})
	alerter := &recordingAlerter{}

	report, err := reconciliation.NewReconciler(repo, alerter, never, grace).Run(context.Background())

	require.ErrorIs(t, err, errDatabaseDown)
	assert.Equal(t, entity.ReconciliationReport{}, report)
	assert.Empty(t, alerter.alerted(), "Nothing is known about the books, so nothing is alerted about them")
	assert.Empty(t, alerter.failed(), "The caller has the error; only the loop reports a failed pass")
}

func TestReconciler_Start_ReconcilesOnEveryTick(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string

		// answers is what each pass reads. The last one repeats for as long as the loop runs.
		answers []answer

		// wantKinds is what every pass that read the books alerts.
		wantKinds []entity.FindingKind

		// wantFailures is how many of the answers are failures.
		wantFailures int
	}{
		{
			name:    "sound books are read pass after pass and raise nothing",
			answers: []answer{{books: soundBooks}},
		},
		{
			name:      "a divergence is alerted on every pass, for as long as it lasts",
			answers:   []answer{{books: divergedBooks}},
			wantKinds: []entity.FindingKind{entity.FindingGlobalSum, entity.FindingTransitBalance},
		},
		{
			name:      "stuck sagas are warned about on every pass",
			answers:   []answer{{books: stuckBooks}},
			wantKinds: []entity.FindingKind{entity.FindingStuckSagas},
		},
		{
			name:         "a failing pass is reported and the next ones still run",
			answers:      []answer{{err: errDatabaseDown}, {err: errDatabaseDown}, {books: divergedBooks}},
			wantKinds:    []entity.FindingKind{entity.FindingGlobalSum, entity.FindingTransitBalance},
			wantFailures: 2,
		},
		{
			name:         "a pass that fails between two that read the books changes nothing for them",
			answers:      []answer{{books: stuckBooks}, {err: errDatabaseDown}, {books: stuckBooks}},
			wantKinds:    []entity.FindingKind{entity.FindingStuckSagas},
			wantFailures: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			repo := newFakeRepository(tt.answers...)
			alerter := &recordingAlerter{}

			stop := reconciliation.NewReconciler(repo, alerter, tick, grace).Start(context.Background())

			// Every answer was read, and the last one at least three times
			require.Eventually(t, func() bool { return repo.callCount() >= len(tt.answers)+2 },
				patience, tick)

			stop()

			// The loop has ended, so the counts no longer move
			passes := repo.callCount()

			failures := alerter.failed()
			require.Len(t, failures, tt.wantFailures)

			for _, failure := range failures {
				assert.ErrorIs(t, failure, errDatabaseDown)
			}

			var want []entity.FindingKind
			for range passes - tt.wantFailures {
				want = append(want, tt.wantKinds...)
			}

			assert.Equal(t, want, kindsOf(alerter.alerted()), "Each pass that read the books alerted what it found")
		})
	}
}

func TestReconciler_Start_KeepsTryingWhileTheDatabaseIsDown(t *testing.T) {
	t.Parallel()

	repo := newFakeRepository(answer{err: errDatabaseDown})
	alerter := &recordingAlerter{}

	stop := reconciliation.NewReconciler(repo, alerter, tick, grace).Start(context.Background())

	require.Eventually(t, func() bool { return len(alerter.failed()) >= 3 }, patience, tick)

	stop()

	assert.Empty(t, alerter.alerted())

	for _, failure := range alerter.failed() {
		assert.ErrorIs(t, failure, errDatabaseDown)
	}
}

func TestReconciler_Start_ReconcilesRightAway(t *testing.T) {
	t.Parallel()

	repo := newFakeRepository(answer{books: divergedBooks})
	alerter := &recordingAlerter{}

	// The first tick is an hour away
	stop := reconciliation.NewReconciler(repo, alerter, never, grace).Start(context.Background())

	require.Eventually(t, func() bool { return len(alerter.alerted()) == 2 }, patience, tick)

	stopped := make(chan struct{})

	go func() {
		defer close(stopped)
		stop()
	}()

	waitFor(t, stopped, "Stop did not return while the loop waited for its next tick")
	assert.Equal(t, 1, repo.callCount())
}

func TestReconciler_Start_Disabled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		interval time.Duration
	}{
		{"an interval of zero starts nothing", 0},
		{"a negative interval starts nothing", -time.Minute},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			repo := newFakeRepository(answer{books: divergedBooks})
			alerter := &recordingAlerter{}

			stop := reconciliation.NewReconciler(repo, alerter, tt.interval, grace).Start(context.Background())
			stop()

			assert.Zero(t, repo.callCount())
			assert.Empty(t, alerter.alerted())
			assert.Empty(t, alerter.failed())
		})
	}
}

func TestReconciler_Loop_StopsWhenTheContextIsCancelled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string

		// answers is what each pass reads. The last one repeats.
		answers []answer

		// interval is how long the loop waits between two passes.
		interval time.Duration

		// wantPasses is how many passes had started when the loop was stopped. Zero is any number.
		wantPasses int
	}{
		{
			name:       "while it waits for the next tick",
			answers:    []answer{{books: soundBooks}},
			interval:   never,
			wantPasses: 1,
		},
		{
			name:       "in the middle of a pass, which is not reported as a failure",
			answers:    []answer{{block: true}},
			interval:   never,
			wantPasses: 1,
		},
		{
			name:     "while it is ticking",
			answers:  []answer{{books: soundBooks}},
			interval: tick,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			repo := newFakeRepository(tt.answers...)
			alerter := &recordingAlerter{}
			reconciler := reconciliation.NewReconciler(repo, alerter, tt.interval, grace)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			returned := make(chan struct{})

			go func() {
				defer close(returned)
				reconciler.Loop(ctx)
			}()

			require.Eventually(t, func() bool { return repo.callCount() >= 1 }, patience, tick)

			cancel()

			waitFor(t, returned, "The loop kept running after its context was cancelled")

			if tt.wantPasses > 0 {
				assert.Equal(t, tt.wantPasses, repo.callCount())
			}

			assert.Empty(t, alerter.failed(), "A pass cut short by the shutdown says nothing about the books")
		})
	}
}

func TestReconciler_Start_StopsWithTheContextItWasGiven(t *testing.T) {
	t.Parallel()

	// The first pass waits for the database until someone gives up on it
	repo := newFakeRepository(answer{block: true})
	alerter := &recordingAlerter{}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stop := reconciliation.NewReconciler(repo, alerter, never, grace).Start(ctx)

	require.Eventually(t, func() bool { return repo.callCount() == 1 }, patience, tick)

	// Nobody called stop: it is the context given to Start that reaches the pass
	cancel()
	waitFor(t, repo.released, "The pass kept waiting after the context given to Start was cancelled")

	stopped := make(chan struct{})

	go func() {
		defer close(stopped)
		stop()
	}()

	waitFor(t, stopped, "Stop did not return after the loop had ended")
	assert.Equal(t, 1, repo.callCount())
	assert.Empty(t, alerter.failed())
}

// collected reads the metrics the way an exporter would, as value per currency or outcome.
func collected(t *testing.T, reader sdkmetric.Reader) map[string]map[string]int64 {
	t.Helper()

	var resource metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &resource))

	metrics := map[string]map[string]int64{}

	for _, scope := range resource.ScopeMetrics {
		for _, m := range scope.Metrics {
			values := map[string]int64{}

			switch data := m.Data.(type) {
			case metricdata.Gauge[int64]:
				for _, point := range data.DataPoints {
					currency, _ := point.Attributes.Value("currency")
					values[currency.AsString()] = point.Value
				}
			case metricdata.Sum[int64]:
				for _, point := range data.DataPoints {
					outcome, _ := point.Attributes.Value("outcome")
					values[outcome.AsString()] = point.Value
				}
			}

			metrics[m.Name] = values
		}
	}

	return metrics
}

//nolint:paralleltest // replaces the meter provider of the process, which the reconcilers of the tests share
func TestReconciler_Start_ReportsMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })

	// One pass fails, one finds the books sound, and from then on they diverge
	repo := newFakeRepository(
		answer{err: errDatabaseDown},
		answer{books: soundBooks},
		answer{books: []entity.CurrencyBooks{
			{
				Currency: "BRL", PostingsSum: 500, TransitBalance: 2000, InFlightAmount: 1500, InFlightSagas: 3,
				StuckAmount: 1000, StuckSagas: 2,
			},
			{Currency: "USD"},
		}},
	)

	stop := reconciliation.NewReconciler(repo, &recordingAlerter{}, tick, grace).Start(context.Background())
	defer stop()

	var metrics map[string]map[string]int64

	require.Eventually(t, func() bool {
		metrics = collected(t, reader)

		// The gauges are read before the counter, and a pass can end in between: wait until both saw it
		return metrics["ledger.reconciliation.runs"]["diverged"] >= 1 &&
			metrics["ledger.reconciliation.postings_sum"]["BRL"] != 0
	}, patience, tick)

	assert.Equal(t, map[string]int64{"BRL": 500, "USD": 0}, metrics["ledger.reconciliation.postings_sum"])
	assert.Equal(t, map[string]int64{"BRL": 500, "USD": 0}, metrics["ledger.reconciliation.transit_unexplained"])
	assert.Equal(t, map[string]int64{"BRL": 3, "USD": 0}, metrics["ledger.reconciliation.in_flight_sagas"])
	assert.Equal(t, map[string]int64{"BRL": 2, "USD": 0}, metrics["ledger.reconciliation.stuck_sagas"])

	runs := metrics["ledger.reconciliation.runs"]
	assert.EqualValues(t, 1, runs["failed"])
	assert.EqualValues(t, 1, runs["ok"])
}
