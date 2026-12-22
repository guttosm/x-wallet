package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/idempotency"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
	"github.com/guttosm/x-wallet/services/transfer-service/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// api is the transfer API wired as the service wires it, over a real database:
// the idempotency middleware, the service, the repository and the outbox.
// It belongs to one test: the database is its own, so the tables can be counted.
type api struct {
	t      *testing.T
	pool   *pgxpool.Pool
	router *gin.Engine
}

func newAPI(t *testing.T) *api {
	t.Helper()

	pool := testutil.NewMigratedPostgresPool(t, migrations.FS)
	transfers := service.NewTransferService(postgres.NewTransferRepository(pool))

	router := httpapi.NewRouter(
		health.NewHandler(),
		httpapi.NewHandler(transfers),
		httpapi.Idempotent(pool),
	)

	return &api{t: t, pool: pool, router: router}
}

func (a *api) do(method, target, key, body string) *httptest.ResponseRecorder {
	a.t.Helper()

	request := httptest.NewRequest(method, target, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")

	if key != "" {
		request.Header.Set(idempotency.KeyHeader, key)
	}

	recorder := httptest.NewRecorder()
	a.router.ServeHTTP(recorder, request)

	return recorder
}

func (a *api) count(table string) int {
	a.t.Helper()

	var n int
	require.NoError(a.t, a.pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n))

	return n
}

func transferIDOf(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()

	var response struct {
		TransferID string `json:"transfer_id"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	require.NotEmpty(t, response.TransferID)

	return response.TransferID
}

func TestAPI_CreateThenGet(t *testing.T) {
	t.Parallel()

	a := newAPI(t)

	created := a.do(http.MethodPost, "/transfers", "key-1", validBody)

	require.Equal(t, http.StatusAccepted, created.Code)
	id := transferIDOf(t, created)
	assert.Equal(t, "/transfers/"+id, created.Header().Get("Location"))

	fetched := a.do(http.MethodGet, created.Header().Get("Location"), "", "")

	require.Equal(t, http.StatusOK, fetched.Code)

	var transfer struct {
		ID       string `json:"id"`
		From     string `json:"from"`
		To       string `json:"to"`
		Amount   int64  `json:"amount"`
		Currency string `json:"currency"`
		Status   string `json:"status"`
		Timeline []struct {
			From string `json:"from"`
			To   string `json:"to"`
		} `json:"timeline"`
	}
	require.NoError(t, json.Unmarshal(fetched.Body.Bytes(), &transfer))

	assert.Equal(t, id, transfer.ID)
	assert.Equal(t, "acc-source", transfer.From)
	assert.Equal(t, "acc-destination", transfer.To)
	assert.EqualValues(t, 1500, transfer.Amount)
	assert.Equal(t, "BRL", transfer.Currency)
	assert.Equal(t, "REQUESTED", transfer.Status)
	require.Len(t, transfer.Timeline, 1)
	assert.Equal(t, "REQUESTED", transfer.Timeline[0].To)
	assert.Empty(t, transfer.Timeline[0].From)

	assert.Equal(t, 1, a.count("outbox"), "The TransferRequested event is waiting to be published")
}

func TestAPI_SameKeyAndRequestReturnsTheSameTransfer(t *testing.T) {
	t.Parallel()

	a := newAPI(t)

	first := a.do(http.MethodPost, "/transfers", "key-1", validBody)
	second := a.do(http.MethodPost, "/transfers", "key-1", validBody)
	third := a.do(http.MethodPost, "/transfers", "key-1", validBody)

	require.Equal(t, http.StatusAccepted, first.Code)
	assert.Equal(t, first.Body.String(), second.Body.String())
	assert.Equal(t, first.Body.String(), third.Body.String())
	assert.Equal(t, first.Header().Get("Location"), second.Header().Get("Location"))
	assert.Equal(t, "true", second.Header().Get(idempotency.ReplayedHeader))

	// However many times the client retried, the money moves once
	assert.Equal(t, 1, a.count("transfers"))
	assert.Equal(t, 1, a.count("outbox"))
}

func TestAPI_ConcurrentRetriesCreateOneTransfer(t *testing.T) {
	t.Parallel()

	a := newAPI(t)

	const retries = 6

	recorders := make([]*httptest.ResponseRecorder, retries)

	var wg sync.WaitGroup
	for i := range retries {
		wg.Add(1)
		go func() {
			defer wg.Done()
			recorders[i] = a.do(http.MethodPost, "/transfers", "key-1", validBody)
		}()
	}
	wg.Wait()

	for _, recorder := range recorders {
		assert.Equal(t, http.StatusAccepted, recorder.Code)
		assert.Equal(t, recorders[0].Body.String(), recorder.Body.String())
	}

	assert.Equal(t, 1, a.count("transfers"))
	assert.Equal(t, 1, a.count("outbox"))
}

func TestAPI_SameKeyWithAnotherAmountIsAConflict(t *testing.T) {
	t.Parallel()

	a := newAPI(t)

	require.Equal(t, http.StatusAccepted, a.do(http.MethodPost, "/transfers", "key-1", validBody).Code)

	other := strings.Replace(validBody, "1500", "99900", 1)
	recorder := a.do(http.MethodPost, "/transfers", "key-1", other)

	assert.Equal(t, http.StatusConflict, recorder.Code)
	assert.Equal(t, 1, a.count("transfers"))
}

func TestAPI_DifferentKeysAreDifferentTransfers(t *testing.T) {
	t.Parallel()

	a := newAPI(t)

	first := a.do(http.MethodPost, "/transfers", "key-1", validBody)
	second := a.do(http.MethodPost, "/transfers", "key-2", validBody)

	assert.NotEqual(t, transferIDOf(t, first), transferIDOf(t, second))
	assert.Equal(t, 2, a.count("transfers"))
	assert.Equal(t, 2, a.count("outbox"))
}

func TestAPI_RequiresTheIdempotencyKey(t *testing.T) {
	t.Parallel()

	a := newAPI(t)

	recorder := a.do(http.MethodPost, "/transfers", "", validBody)

	assert.Equal(t, http.StatusBadRequest, recorder.Code)
	assert.Contains(t, recorder.Body.String(), "Idempotency-Key")
	assert.Zero(t, a.count("transfers"))
}

func TestAPI_RejectedRequestsLeaveNothingAndDoNotUseUpTheKey(t *testing.T) {
	t.Parallel()

	a := newAPI(t)

	sameAccount := `{"from":"acc-1","to":"acc-1","amount":1500,"currency":"BRL"}`
	badAmount := `{"from":"acc-1","to":"acc-2","amount":0,"currency":"BRL"}`

	assert.Equal(t, http.StatusUnprocessableEntity, a.do(http.MethodPost, "/transfers", "key-1", sameAccount).Code)
	assert.Equal(t, http.StatusBadRequest, a.do(http.MethodPost, "/transfers", "key-1", badAmount).Code)

	assert.Zero(t, a.count("transfers"))
	assert.Zero(t, a.count("outbox"))
	assert.Zero(t, a.count("idempotency_keys"))

	// The client fixes the request and sends it again with the same key
	assert.Equal(t, http.StatusAccepted, a.do(http.MethodPost, "/transfers", "key-1", validBody).Code)
	assert.Equal(t, 1, a.count("transfers"))
}

func TestAPI_GetUnknownTransfer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		id   string
	}{
		{name: "transfer that does not exist", id: "0194f3a2-7c1e-7d4b-9a57-3f2b8c6d1e90"},
		{name: "id that is not a UUID", id: "not-a-uuid"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			a := newAPI(t)

			recorder := a.do(http.MethodGet, "/transfers/"+tt.id, "", "")

			assert.Equal(t, http.StatusNotFound, recorder.Code)
		})
	}
}
