package httpapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/pkg/idempotency"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const transferID = "0194f3a2-7c1e-7d4b-9a57-3f2b8c6d1e90"

const validBody = `{"from":"acc-source","to":"acc-destination","amount":1500,"currency":"BRL"}`

// --- Mock for the business logic, so the handler is tested on its own ---

type mockTransferService struct {
	requested []service.RequestTransfer
	gotTx     pgx.Tx

	transfer *entity.Transfer
	err      error
}

func (m *mockTransferService) Request(_ context.Context, tx pgx.Tx, cmd service.RequestTransfer) (*entity.Transfer, error) {
	m.requested = append(m.requested, cmd)
	m.gotTx = tx

	return m.transfer, m.err
}

func (m *mockTransferService) Get(_ context.Context, _ string) (*entity.Transfer, error) {
	return m.transfer, m.err
}

// fakeTx stands in for the transaction of the idempotency middleware. The mock service never uses it.
type fakeTx struct {
	pgx.Tx
}

// withTx plays the part of the idempotency middleware: it gives the handler a transaction.
func withTx(tx pgx.Tx) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Request = c.Request.WithContext(idempotency.WithTx(c.Request.Context(), tx))
		c.Next()
	}
}

func newTransfer() *entity.Transfer {
	at := time.Date(2026, 12, 3, 14, 7, 31, 0, time.UTC)

	return &entity.Transfer{
		ID:                   transferID,
		SourceAccountID:      "acc-source",
		DestinationAccountID: "acc-destination",
		Amount:               1500,
		Currency:             "BRL",
		Status:               entity.TransferRequested,
		Version:              1,
		CreatedAt:            at,
		UpdatedAt:            at,
		Transitions:          []entity.Transition{{To: entity.TransferRequested, At: at}},
	}
}

func newTransferRouter(handler *httpapi.Handler, idempotent gin.HandlerFunc) *gin.Engine {
	return httpapi.NewRouter(health.NewHandler(), handler, idempotent)
}

func newHandlerRouter(svc service.TransferService, idempotent gin.HandlerFunc) *gin.Engine {
	return newTransferRouter(httpapi.NewHandler(svc), idempotent)
}

func post(router *gin.Engine, body string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPost, "/transfers", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")

	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)

	return recorder
}

func get(router *gin.Engine, target string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, target, nil))

	return recorder
}

func errorMessage(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()

	var response struct {
		Message string `json:"message"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))

	return response.Message
}

func TestCreateTransfer_Accepted(t *testing.T) {
	t.Parallel()

	svc := &mockTransferService{transfer: newTransfer()}
	tx := &fakeTx{}
	router := newHandlerRouter(svc, withTx(tx))

	recorder := post(router, validBody)

	assert.Equal(t, http.StatusAccepted, recorder.Code)
	assert.Equal(t, "/transfers/"+transferID, recorder.Header().Get("Location"))
	assert.JSONEq(t, `{"transfer_id":"`+transferID+`","status":"REQUESTED"}`, recorder.Body.String())

	require.Len(t, svc.requested, 1)
	assert.Equal(t, service.RequestTransfer{
		SourceAccountID:      "acc-source",
		DestinationAccountID: "acc-destination",
		Amount:               1500,
		Currency:             "BRL",
	}, svc.requested[0])
	assert.Same(t, tx, svc.gotTx, "The service writes in the transaction of the middleware")
}

func TestCreateTransfer_InvalidPayload(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
		want string // what the client is told
	}{
		{name: "empty body", body: ``, want: "body: required"},
		{name: "not JSON", body: `from=a&to=b`, want: "body: not valid JSON"},
		{name: "missing from", body: `{"to":"b","amount":1500,"currency":"BRL"}`, want: "from: required"},
		{name: "missing to", body: `{"from":"a","amount":1500,"currency":"BRL"}`, want: "to: required"},
		{name: "missing amount", body: `{"from":"a","to":"b","currency":"BRL"}`, want: "amount: required"},
		{name: "zero amount", body: `{"from":"a","to":"b","amount":0,"currency":"BRL"}`, want: "amount: required"},
		{name: "negative amount", body: `{"from":"a","to":"b","amount":-1,"currency":"BRL"}`, want: "amount: gt"},
		{name: "amount with decimals", body: `{"from":"a","to":"b","amount":15.5,"currency":"BRL"}`, want: "amount: wrong type"},
		{name: "amount as text", body: `{"from":"a","to":"b","amount":"1500","currency":"BRL"}`, want: "amount: wrong type"},
		{name: "amount beyond int64", body: `{"from":"a","to":"b","amount":9223372036854775808,"currency":"BRL"}`, want: "amount: wrong type"},
		{name: "missing currency", body: `{"from":"a","to":"b","amount":1500}`, want: "currency: required"},
		{name: "lowercase currency", body: `{"from":"a","to":"b","amount":1500,"currency":"brl"}`, want: "currency: uppercase"},
		{name: "currency too short", body: `{"from":"a","to":"b","amount":1500,"currency":"BR"}`, want: "currency: len"},
		{name: "account too long", body: `{"from":"` + strings.Repeat("a", 65) + `","to":"b","amount":1500,"currency":"BRL"}`, want: "from: max"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := &mockTransferService{transfer: newTransfer()}
			router := newHandlerRouter(svc, withTx(&fakeTx{}))

			recorder := post(router, tt.body)

			assert.Equal(t, http.StatusBadRequest, recorder.Code)
			assert.Equal(t, "Invalid request: "+tt.want, errorMessage(t, recorder))
			assert.Contains(t, recorder.Body.String(), `"code":"invalid_request"`)
			assert.Empty(t, svc.requested, "An invalid request must not reach the service")
		})
	}
}

func TestCreateTransfer_ServiceError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		err         error
		wantStatus  int
		wantMessage string
		wantHidden  string // the part of the error that stays in the log, if any
	}{
		{
			name:        "transfer that makes no sense",
			err:         errors.Join(entity.ErrInvalidTransfer, errors.New("source and destination accounts must be different")),
			wantStatus:  http.StatusUnprocessableEntity,
			wantMessage: "Invalid transfer: source and destination accounts must be different",
		},
		{
			name:        "failure does not leak details",
			err:         errors.New(`pq: connection to "10.0.0.5:5432" refused`),
			wantStatus:  http.StatusInternalServerError,
			wantMessage: "Failed to create transfer",
			wantHidden:  "10.0.0.5",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := &mockTransferService{err: tt.err}
			router := newHandlerRouter(svc, withTx(&fakeTx{}))

			recorder := post(router, validBody)

			assert.Equal(t, tt.wantStatus, recorder.Code)
			assert.Equal(t, tt.wantMessage, errorMessage(t, recorder))

			if tt.wantHidden != "" {
				assert.NotContains(t, recorder.Body.String(), tt.wantHidden)
			}
		})
	}
}

func TestCreateTransfer_RefusesToRunWithoutTheIdempotencyMiddleware(t *testing.T) {
	t.Parallel()

	svc := &mockTransferService{transfer: newTransfer()}
	router := newHandlerRouter(svc, func(c *gin.Context) { c.Next() })

	recorder := post(router, validBody)

	assert.Equal(t, http.StatusInternalServerError, recorder.Code)
	assert.Empty(t, svc.requested, "Without the middleware nothing would stop a retry from moving the money twice")
}

func TestGetTransfer_Found(t *testing.T) {
	t.Parallel()

	transfer := newTransfer()
	require.NoError(t, transfer.TransitionTo(entity.TransferRejected, "daily limit exceeded", transfer.CreatedAt.Add(time.Second)))
	router := newHandlerRouter(&mockTransferService{transfer: transfer}, withTx(&fakeTx{}))

	recorder := get(router, "/transfers/"+transferID)

	require.Equal(t, http.StatusOK, recorder.Code)
	assert.JSONEq(t, `{
		"id": "`+transferID+`",
		"from": "acc-source",
		"to": "acc-destination",
		"amount": 1500,
		"currency": "BRL",
		"status": "REJECTED",
		"failure_reason": "daily limit exceeded",
		"created_at": "2026-12-03T14:07:31Z",
		"updated_at": "2026-12-03T14:07:32Z",
		"timeline": [
			{"to": "REQUESTED", "at": "2026-12-03T14:07:31Z"},
			{"from": "REQUESTED", "to": "REJECTED", "reason": "daily limit exceeded", "at": "2026-12-03T14:07:32Z"}
		]
	}`, recorder.Body.String())
}

func TestGetTransfer_OmitsTheReasonWhenThereIsNone(t *testing.T) {
	t.Parallel()

	router := newHandlerRouter(&mockTransferService{transfer: newTransfer()}, withTx(&fakeTx{}))

	recorder := get(router, "/transfers/"+transferID)

	require.Equal(t, http.StatusOK, recorder.Code)
	assert.NotContains(t, recorder.Body.String(), "failure_reason")
	assert.NotContains(t, recorder.Body.String(), `"reason"`)
}

func TestGetTransfer_ServiceError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		err         error
		wantStatus  int
		wantMessage string
		wantHidden  string // the part of the error that stays in the log, if any
	}{
		{
			name:        "not found",
			err:         service.ErrTransferNotFound,
			wantStatus:  http.StatusNotFound,
			wantMessage: "Transfer not found",
		},
		{
			name:        "failure does not leak details",
			err:         errors.New("connection refused"),
			wantStatus:  http.StatusInternalServerError,
			wantMessage: "Failed to get transfer",
			wantHidden:  "connection refused",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			router := newHandlerRouter(&mockTransferService{err: tt.err}, withTx(&fakeTx{}))

			recorder := get(router, "/transfers/"+transferID)

			assert.Equal(t, tt.wantStatus, recorder.Code)
			assert.Equal(t, tt.wantMessage, errorMessage(t, recorder))

			if tt.wantHidden != "" {
				assert.NotContains(t, recorder.Body.String(), tt.wantHidden)
			}
		})
	}
}

func TestRouter_TransferRoutesAreRegistered(t *testing.T) {
	t.Parallel()

	router := newHandlerRouter(&mockTransferService{transfer: newTransfer()}, withTx(&fakeTx{}))

	routes := map[string]string{}
	for _, route := range router.Routes() {
		routes[route.Method+" "+route.Path] = route.Handler
	}

	assert.Contains(t, routes, "POST /transfers")
	assert.Contains(t, routes, "GET /transfers/:id")
}

func TestRouter_PostTransfersGoesThroughTheIdempotencyMiddleware(t *testing.T) {
	t.Parallel()

	called := false
	router := newHandlerRouter(&mockTransferService{transfer: newTransfer()}, func(c *gin.Context) {
		called = true
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"message": "stopped by the middleware"})
	})

	recorder := post(router, validBody)

	assert.True(t, called)
	assert.Equal(t, http.StatusConflict, recorder.Code)

	// Reading a transfer needs no key
	called = false
	assert.Equal(t, http.StatusOK, get(router, "/transfers/"+transferID).Code)
	assert.False(t, called)
}

func (m *mockTransferService) ApplyEvent(_ context.Context, _ pgx.Tx, _ *events.Envelope) error {
	return m.err
}
