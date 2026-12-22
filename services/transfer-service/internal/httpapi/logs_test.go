package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/postgres"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// captureLogs replaces the default logger by one that writes to a buffer for the duration of the test.
// The default logger belongs to the process, so a test that captures it cannot run in parallel.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()

	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	var buffer bytes.Buffer
	slog.SetDefault(logger.New(&buffer, "test-service", logger.WithLevel(slog.LevelDebug)))

	return &buffer
}

// decisionsIn returns the fields of each decision line, without the ones every line has.
func decisionsIn(t *testing.T, logs string) []map[string]any {
	t.Helper()

	var found []map[string]any

	for line := range strings.Lines(logs) {
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record))

		if _, decision := record[logger.EventNameKey]; !decision {
			continue
		}

		for _, field := range []string{"time", "level", "service", "env", "version", "correlation_id"} {
			delete(record, field)
		}

		found = append(found, record)
	}

	return found
}

// What must never be in a log. The amount is long enough not to be found by chance in an id or a time.
const (
	markerSource      = "acc-marker-source"
	markerDestination = "acc-marker-destination"
	markerAmount      = "918273645546"
)

// assertNoMarkers checks that the logs of a full handling carry no account id and no amount.
func assertNoMarkers(t *testing.T, logs string) {
	t.Helper()

	require.NotEmpty(t, logs)

	// Not "acc-" alone: a group of a UUID can end with it
	for _, marker := range []string{"marker", markerAmount, markerAmount[:len(markerAmount)-2]} {
		assert.NotContains(t, logs, marker)
	}
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestAPI_LogsATransferThatIsStoredOnce(t *testing.T) {
	a := newAPI(t)
	logs := captureLogs(t)

	first := a.do(http.MethodPost, "/transfers", "key-1", validBody)
	require.Equal(t, http.StatusAccepted, first.Code)

	id := transferIDOf(t, first)
	lines := decisionsIn(t, logs.String())
	require.Len(t, lines, 1)

	for _, field := range []string{"trace_id", "span_id", "dd.trace_id", "dd.span_id"} {
		delete(lines[0], field)
	}

	assert.Equal(t, map[string]any{
		"msg": "transfer.requested success", "evt.name": "transfer.requested", "evt.outcome": "success",
		"transfer_id": id, "saga_id": id, "currency": "BRL", "amount_band": "under_100",
	}, lines[0])

	logs.Reset()
	assertReplaysOf(t, first, sendInOrder(a, "key-1", validBody, 2))
	assert.Empty(t, decisionsIn(t, logs.String()), "A replay stores nothing")

	refused := a.do(http.MethodPost, "/transfers", "key-2", `{"from":"acc-source","to":"acc-source","amount":1500,"currency":"BRL"}`)
	require.Equal(t, http.StatusUnprocessableEntity, refused.Code)
	assert.Empty(t, decisionsIn(t, logs.String()), "A transfer that is not valid was never requested")
}

// failingAfter stores the transfer and then fails, so the request is rolled back.
type failingAfter struct{ service.TransferService }

func (f failingAfter) Request(ctx context.Context, tx pgx.Tx, cmd service.RequestTransfer) (*entity.Transfer, error) {
	if _, err := f.TransferService.Request(ctx, tx, cmd); err != nil {
		return nil, err
	}

	return nil, errors.New("connection reset by peer")
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestAPI_LogsNoTransferThatWasRolledBack(t *testing.T) {
	a := newAPI(t)
	transfers := service.NewTransferService(postgres.NewTransferRepository(a.pool))
	a.router = httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(failingAfter{transfers}),
		httpapi.Idempotent(a.pool))

	logs := captureLogs(t)

	require.Equal(t, http.StatusInternalServerError, a.do(http.MethodPost, "/transfers", "key-1", validBody).Code)
	require.Zero(t, a.count("transfers"))
	assert.Empty(t, decisionsIn(t, logs.String()))
	assert.Contains(t, logs.String(), `"error.kind":"dependency"`)
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestAPI_LogsNoAccountAndNoAmount(t *testing.T) {
	a := newAPI(t)
	logs := captureLogs(t)

	body := func(from, to, amount string) string {
		return `{"from":"` + from + `","to":"` + to + `","amount":` + amount + `,"currency":"BRL"}`
	}

	created := a.do(http.MethodPost, "/transfers", "key-marker", body(markerSource, markerDestination, markerAmount))
	require.Equal(t, http.StatusAccepted, created.Code)

	location := created.Header().Get("Location")

	requests := []struct {
		method, target, key, body string
		want                      int
	}{
		{http.MethodPost, "/transfers", "key-marker", body(markerSource, markerDestination, markerAmount), http.StatusAccepted},
		{http.MethodPost, "/transfers", "key-marker", body(markerDestination, markerSource, markerAmount), http.StatusConflict},
		{http.MethodPost, "/transfers", "key-2", body(markerSource, markerSource, markerAmount), http.StatusUnprocessableEntity},
		{http.MethodPost, "/transfers", "key-3", body(markerSource, markerDestination, `"`+markerAmount+`"`), http.StatusBadRequest},
		{http.MethodGet, location, "", "", http.StatusOK},
		{http.MethodGet, "/transfers/" + markerSource, "", "", http.StatusNotFound},
		{http.MethodGet, "/transfers/" + markerSource + "/events", "", "", http.StatusNotFound},
	}
	for _, r := range requests {
		assert.Equal(t, r.want, a.do(r.method, r.target, r.key, r.body).Code, "%s %s", r.method, r.target)
	}

	// The errors of a database that is gone
	a.pool.Close()
	assert.Equal(t, http.StatusInternalServerError, a.do(http.MethodGet, location, "", "").Code)
	assert.Equal(t, http.StatusInternalServerError,
		a.do(http.MethodPost, "/transfers", "key-4", body(markerSource, markerDestination, markerAmount)).Code)

	assertNoMarkers(t, logs.String())
}

// losingService finds the transfer once, and then loses its database.
type losingService struct {
	steppingService

	reads int
	lost  context.CancelFunc
}

func (s *losingService) Get(ctx context.Context, id string) (*entity.Transfer, error) {
	s.reads++

	switch s.reads {
	case 1:
		return s.steppingService.Get(ctx, id)
	case 2:
		return nil, context.DeadlineExceeded
	default:
		// The client leaves while the transfer is being read
		s.lost()
		return nil, ctx.Err()
	}
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestStreamTransfer_LogsAReadThatFailed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	transfers := &losingService{steppingService: steppingService{transfer: *newTransfer()}, lost: cancel}
	wakes := make(chan struct{}, 2)
	wakes <- struct{}{}
	wakes <- struct{}{}

	router := httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(transfers).WithUpdates(fixedUpdates(wakes)), withTx(nil))
	logs := captureLogs(t)

	request := httptest.NewRequest(http.MethodGet, "/transfers/"+transferID+"/events", nil).WithContext(ctx)
	router.ServeHTTP(httptest.NewRecorder(), request)

	require.Equal(t, 3, transfers.reads)
	assert.Equal(t, 1, strings.Count(logs.String(), `"msg":"database find_transfer timeout"`), "A client that leaves is not a failure")
	assert.Contains(t, logs.String(), `"transfer_id":"`+transferID+`"`)
}

// fixedUpdates gives every stream the same wakes.
type fixedUpdates chan struct{}

func (u fixedUpdates) Subscribe(string) (<-chan struct{}, func()) { return u, func() {} }
