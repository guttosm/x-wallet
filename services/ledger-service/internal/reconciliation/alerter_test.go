package reconciliation_test

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/reconciliation"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// logged returns the only record written to the log, without the time it was written at and the build
// that wrote it.
func logged(t *testing.T, output *bytes.Buffer) string {
	t.Helper()

	var record map[string]any
	require.NoError(t, json.Unmarshal(output.Bytes(), &record), "Expected exactly one record, got: %s", output.String())

	for _, field := range []string{"time", logger.EnvKey, logger.VersionKey} {
		delete(record, field)
	}

	line, err := json.Marshal(record)
	require.NoError(t, err)

	return string(line)
}

func TestLogAlerter_Alert(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		finding entity.Finding
		want    string
	}{
		{
			name:    "postings that do not sum to zero are an error",
			finding: entity.Finding{Kind: entity.FindingGlobalSum, Currency: "BRL", Expected: 0, Actual: 700},
			want: `{"level":"ERROR","msg":"Ledger reconciliation diverged","service":"ledger-service",
				"check":"GLOBAL_SUM","currency":"BRL","expected":0,"actual":700,"difference":700}`,
		},
		{
			name: "a transit balance the sagas in flight do not explain is an error",
			finding: entity.Finding{
				Kind: entity.FindingTransitBalance, Currency: "USD", Expected: 1500, Actual: 1000, Sagas: 1,
			},
			want: `{"level":"ERROR","msg":"Ledger reconciliation diverged","service":"ledger-service",
				"check":"TRANSIT_BALANCE","currency":"USD","expected":1500,"actual":1000,"difference":-500,"sagas":1}`,
		},
		{
			name: "customer balances that do not follow their postings are an error",
			finding: entity.Finding{
				Kind: entity.FindingCachedBalance, Currency: "BRL", Expected: 0, Actual: 250, Accounts: 2,
			},
			want: `{"level":"ERROR","msg":"Ledger reconciliation diverged","service":"ledger-service",
				"check":"CACHED_BALANCE","currency":"BRL","expected":0,"actual":250,"difference":250,"accounts":2}`,
		},
		{
			name: "stuck sagas are a warning",
			finding: entity.Finding{
				Kind: entity.FindingStuckSagas, Currency: "BRL", Expected: 0, Actual: 3000, Sagas: 2,
				SagaIDs:  []string{"0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17", "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e18"},
				OldestAt: time.Date(2026, 12, 4, 11, 50, 0, 0, time.UTC),
			},
			want: `{"level":"WARN","msg":"Ledger reconciliation found stuck sagas","service":"ledger-service",
				"check":"STUCK_SAGAS","currency":"BRL","expected":0,"actual":3000,"difference":3000,"sagas":2,
				"oldest_debit_at":"2026-12-04T11:50:00Z",
				"saga_ids":["0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17","0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e18"]}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var output bytes.Buffer

			reconciliation.NewLogAlerter(logger.New(&output, "ledger-service")).Alert(context.Background(), tt.finding)

			assert.JSONEq(t, tt.want, logged(t, &output))
		})
	}
}

func TestLogAlerter_Failed(t *testing.T) {
	t.Parallel()

	var output bytes.Buffer

	reconciliation.NewLogAlerter(logger.New(&output, "ledger-service")).Failed(context.Background(), errDatabaseDown)

	assert.JSONEq(t,
		`{"level":"ERROR","msg":"Ledger reconciliation failed","service":"ledger-service","error":"database down"}`,
		logged(t, &output))
}
