package httpapi_test

import (
	"bytes"
	"log/slog"
	"net/http"
	"testing"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/stretchr/testify/assert"
)

//nolint:paralleltest // captures the default logger of the process
func TestAPI_LogsNoAccountAndNoAmount(t *testing.T) {
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	var logs bytes.Buffer
	slog.SetDefault(logger.New(&logs, "test-service", logger.WithLevel(slog.LevelDebug)))

	a := newAPI(t)
	customer, cash := a.openPair(t, "marker")
	a.post(t, "", "", "deposit", entity.DebitOf(cash, "BRL", 918273645546), entity.CreditOf(customer, "BRL", 918273645546))

	get := func(target string, want int) {
		t.Helper()
		assert.Equal(t, want, a.get(target).Code, target)
	}

	get("/accounts/"+customer+"/balance", http.StatusOK)
	get("/accounts/"+customer+"/statement?limit=5", http.StatusOK)
	get("/accounts/acc-marker-unknown/balance", http.StatusNotFound)
	get("/accounts/"+customer+"/statement?limit=acc-marker", http.StatusBadRequest)
	get("/accounts/"+customer+"/statement?cursor=acc-marker", http.StatusBadRequest)

	// The errors of a database that is gone name what failed, and not the account
	a.pool.Close()
	get("/accounts/"+customer+"/balance", http.StatusInternalServerError)
	get("/accounts/"+customer+"/statement", http.StatusInternalServerError)

	assert.Contains(t, logs.String(), `"error.kind":"dependency"`)
	assert.Contains(t, logs.String(), "failed to query the balance of the account")
	assert.NotContains(t, logs.String(), "marker")
	assert.NotContains(t, logs.String(), "9182736455")
}
