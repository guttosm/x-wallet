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
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/entity"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/ledger-service/internal/service"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	accountID = "acc-001"
	sagaID    = "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17"
)

// --- Mock for the read side of the ledger, so the handler is tested on its own ---

type mockAccountQueryService struct {
	balance *entity.AccountBalance
	page    *entity.StatementPage
	err     error

	gotAccountID string
	gotAfter     int64
	gotLimit     int
	calls        int
}

func (m *mockAccountQueryService) Balance(_ context.Context, id string) (*entity.AccountBalance, error) {
	m.gotAccountID = id
	m.calls++

	return m.balance, m.err
}

func (m *mockAccountQueryService) Statement(_ context.Context, id string, after int64, limit int) (*entity.StatementPage, error) {
	m.gotAccountID, m.gotAfter, m.gotLimit = id, after, limit
	m.calls++

	return m.page, m.err
}

func newHandlerRouter(svc service.AccountQueryService) *gin.Engine {
	return httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(svc))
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

// newPage is a page of two postings: the debit of a transfer, and before it a deposit outside any saga.
func newPage() *entity.StatementPage {
	at := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

	return &entity.StatementPage{
		Lines: []entity.StatementLine{
			{
				PostingID: 42, EntryID: "0194f3a2-9d10-7a31-b6c2-5e8f0a1b2c3d", Side: entity.Debit, Amount: 1500, Currency: "BRL",
				Description: "debit of transfer " + sagaID, SagaID: sagaID, Step: entity.StepDebit,
				CreatedAt: at.Add(90 * time.Second),
			},
			{
				PostingID: 17, EntryID: "0194f3a2-8a00-7c12-a4d5-6b7c8d9e0f1a", Side: entity.Credit, Amount: 10_000, Currency: "BRL",
				Description: "seed deposit",
				CreatedAt:   at,
			},
		},
	}
}

func TestGetBalance_Found(t *testing.T) {
	t.Parallel()

	svc := &mockAccountQueryService{balance: &entity.AccountBalance{AccountID: accountID, Currency: "BRL", Balance: 8500}}

	recorder := get(newHandlerRouter(svc), "/accounts/"+accountID+"/balance")

	require.Equal(t, http.StatusOK, recorder.Code)
	assert.JSONEq(t, `{"account_id": "acc-001", "currency": "BRL", "balance": 8500}`, recorder.Body.String())
	assert.Equal(t, accountID, svc.gotAccountID)
}

func TestGetBalance_Amounts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		balance int64
		want    string // the balance as it must be written in the JSON
	}{
		{name: "an account with no postings", balance: 0, want: `"balance":0`},
		{name: "a system account below zero", balance: -8500, want: `"balance":-8500`},
		{name: "an amount beyond what a float holds exactly", balance: 9_007_199_254_740_993, want: `"balance":9007199254740993`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := &mockAccountQueryService{balance: &entity.AccountBalance{AccountID: accountID, Currency: "BRL", Balance: tt.balance}}

			recorder := get(newHandlerRouter(svc), "/accounts/"+accountID+"/balance")

			require.Equal(t, http.StatusOK, recorder.Code)
			assert.Contains(t, recorder.Body.String(), tt.want, "The balance is an integer of minor units, never a float")
		})
	}
}

func TestGetStatement_Found(t *testing.T) {
	t.Parallel()

	page := newPage()
	page.Next = 17
	svc := &mockAccountQueryService{page: page}

	recorder := get(newHandlerRouter(svc), "/accounts/"+accountID+"/statement")

	require.Equal(t, http.StatusOK, recorder.Code)
	assert.JSONEq(t, `{
		"items": [
			{
				"entry_id": "0194f3a2-9d10-7a31-b6c2-5e8f0a1b2c3d",
				"side": "DEBIT",
				"amount": 1500,
				"currency": "BRL",
				"description": "debit of transfer `+sagaID+`",
				"saga_id": "`+sagaID+`",
				"step": "DEBIT",
				"created_at": "2026-12-04T12:01:30Z"
			},
			{
				"entry_id": "0194f3a2-8a00-7c12-a4d5-6b7c8d9e0f1a",
				"side": "CREDIT",
				"amount": 10000,
				"currency": "BRL",
				"description": "seed deposit",
				"created_at": "2026-12-04T12:00:00Z"
			}
		],
		"next_cursor": "`+httpapi.EncodeCursor(17)+`"
	}`, recorder.Body.String())
}

func TestGetStatement_LastPageHasNoCursor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		page *entity.StatementPage
		want string // the items as they must be written in the JSON, when it matters
	}{
		{name: "a last page with postings", page: newPage()},
		{name: "an account with no postings is an empty list, not null", page: &entity.StatementPage{}, want: `"items":[]`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := get(newHandlerRouter(&mockAccountQueryService{page: tt.page}), "/accounts/"+accountID+"/statement")

			require.Equal(t, http.StatusOK, recorder.Code)
			assert.NotContains(t, recorder.Body.String(), "next_cursor")
			assert.Contains(t, recorder.Body.String(), tt.want)
		})
	}
}

func TestGetStatement_TimesAreUTC(t *testing.T) {
	t.Parallel()

	page := newPage()
	page.Lines[0].CreatedAt = time.Date(2026, 12, 4, 9, 1, 30, 0, time.FixedZone("BRT", -3*60*60))

	recorder := get(newHandlerRouter(&mockAccountQueryService{page: page}), "/accounts/"+accountID+"/statement")

	require.Equal(t, http.StatusOK, recorder.Code)
	assert.Contains(t, recorder.Body.String(), `"created_at":"2026-12-04T12:01:30Z"`)
}

func TestGetStatement_PageAskedFor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		query     string
		wantAfter int64
		wantLimit int
	}{
		{name: "no query is the first page of the default size", query: "", wantAfter: 0, wantLimit: 20},
		{name: "an empty limit and cursor are the same as none", query: "?limit=&cursor=", wantAfter: 0, wantLimit: 20},
		{name: "the smallest limit", query: "?limit=1", wantAfter: 0, wantLimit: 1},
		{name: "the largest limit", query: "?limit=100", wantAfter: 0, wantLimit: 100},
		{name: "a cursor continues after its posting", query: "?cursor=" + httpapi.EncodeCursor(42), wantAfter: 42, wantLimit: 20},
		{name: "a limit and a cursor", query: "?limit=5&cursor=" + httpapi.EncodeCursor(9_000_000_000), wantAfter: 9_000_000_000, wantLimit: 5},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := &mockAccountQueryService{page: newPage()}

			recorder := get(newHandlerRouter(svc), "/accounts/"+accountID+"/statement"+tt.query)

			require.Equal(t, http.StatusOK, recorder.Code)
			assert.Equal(t, accountID, svc.gotAccountID)
			assert.Equal(t, tt.wantAfter, svc.gotAfter)
			assert.Equal(t, tt.wantLimit, svc.gotLimit)
		})
	}
}

func TestGetStatement_InvalidQuery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		query       string
		wantDetails string // what the client is told is wrong
	}{
		{name: "limit of zero", query: "?limit=0", wantDetails: "limit must be an integer from 1 to 100"},
		{name: "negative limit", query: "?limit=-1", wantDetails: "limit must be"},
		{name: "limit above the maximum", query: "?limit=101", wantDetails: "limit must be"},
		{name: "limit that is not a number", query: "?limit=ten", wantDetails: "limit must be"},
		{name: "limit with decimals", query: "?limit=1.5", wantDetails: "limit must be"},
		{name: "limit beyond an integer", query: "?limit=99999999999999999999", wantDetails: "limit must be"},
		{name: "cursor that is not base64url", query: "?cursor=***", wantDetails: "cursor is not valid"},
		{name: "cursor that is a bare posting id", query: "?cursor=42", wantDetails: "cursor is not valid"},
		{name: "cursor that does not hold a number", query: "?cursor=bm90LWEtbnVtYmVy", wantDetails: "cursor is not valid"},
		{name: "cursor of posting zero", query: "?cursor=MA", wantDetails: "cursor is not valid"},
		{name: "cursor of a negative posting", query: "?cursor=LTE", wantDetails: "cursor is not valid"},
		{name: "valid limit with an invalid cursor", query: "?limit=5&cursor=***", wantDetails: "cursor is not valid"},
		{name: "valid cursor with an invalid limit", query: "?limit=0&cursor=" + httpapi.EncodeCursor(42), wantDetails: "limit must be"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := &mockAccountQueryService{page: newPage()}

			recorder := get(newHandlerRouter(svc), "/accounts/"+accountID+"/statement"+tt.query)

			assert.Equal(t, http.StatusBadRequest, recorder.Code)
			assert.True(t, strings.HasPrefix(errorMessage(t, recorder), "Invalid request: "))
			assert.Contains(t, errorMessage(t, recorder), tt.wantDetails, "The client is told what is wrong")
			assert.Zero(t, svc.calls, "An invalid request must not reach the service")
		})
	}
}

func TestAccountAPI_ServiceError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		target      string
		err         error
		wantStatus  int
		wantMessage string
		wantHidden  string // the part of the error that stays in the log, if any
	}{
		{
			name:        "balance of an account that does not exist",
			target:      "/balance",
			err:         service.ErrAccountNotFound,
			wantStatus:  http.StatusNotFound,
			wantMessage: "Account not found",
		},
		{
			name:        "balance failure does not leak details",
			target:      "/balance",
			err:         errors.New(`pq: connection to "10.0.0.5:5432" refused`),
			wantStatus:  http.StatusInternalServerError,
			wantMessage: "Failed to get balance",
			wantHidden:  "10.0.0.5",
		},
		{
			name:        "statement of an account that does not exist",
			target:      "/statement",
			err:         service.ErrAccountNotFound,
			wantStatus:  http.StatusNotFound,
			wantMessage: "Account not found",
		},
		{
			name:        "statement page the service refuses",
			target:      "/statement",
			err:         errors.Join(service.ErrInvalidStatementQuery, errors.New("limit must be from 1 to 100")),
			wantStatus:  http.StatusBadRequest,
			wantMessage: "Invalid request: limit must be from 1 to 100",
		},
		{
			name:        "statement failure does not leak details",
			target:      "/statement",
			err:         errors.New(`pq: connection to "10.0.0.5:5432" refused`),
			wantStatus:  http.StatusInternalServerError,
			wantMessage: "Failed to get statement",
			wantHidden:  "10.0.0.5",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := get(newHandlerRouter(&mockAccountQueryService{err: tt.err}), "/accounts/"+accountID+tt.target)

			assert.Equal(t, tt.wantStatus, recorder.Code)
			assert.Equal(t, tt.wantMessage, errorMessage(t, recorder))

			if tt.wantHidden != "" {
				assert.NotContains(t, recorder.Body.String(), tt.wantHidden)
			}
		})
	}
}

func TestRouter_AccountRoutesAreRegistered(t *testing.T) {
	t.Parallel()

	router := newHandlerRouter(&mockAccountQueryService{})

	routes := map[string]string{}
	for _, route := range router.Routes() {
		routes[route.Method+" "+route.Path] = route.Handler
	}

	assert.Contains(t, routes, "GET /accounts/:id/balance")
	assert.Contains(t, routes, "GET /accounts/:id/statement")
}
