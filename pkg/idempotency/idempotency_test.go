package idempotency_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/idempotency"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// idempotencyMigration is the migration the transfer-service applies, so the tests run against the real schema.
const idempotencyMigration = "../../services/transfer-service/migrations/00003_create_idempotency_keys.sql"

const body = `{"from":"acc-1","to":"acc-2","amount":1500,"currency":"BRL"}`

// env is a database and a router with the middleware in front of POST /transfers.
type env struct {
	t      *testing.T
	pool   *pgxpool.Pool
	router *gin.Engine

	// calls counts how many times the handler of the route ran
	calls atomic.Int32

	// handle is what the route does. Tests replace it.
	handle gin.HandlerFunc
}

func newEnv(t *testing.T, config idempotency.Config) *env {
	t.Helper()

	pool := testutil.NewPostgresPool(t)
	testutil.ApplyMigrations(t, pool, idempotencyMigration)

	_, err := pool.Exec(context.Background(), "CREATE TABLE effects (id TEXT NOT NULL, body TEXT NOT NULL)")
	require.NoError(t, err)

	e := &env{t: t, pool: pool}
	e.handle = e.createTransfer

	// The same order as the services: correlation id, recovery and error handler come first
	e.router = gin.New()
	e.router.Use(middleware.CorrelationID(), middleware.Recovery(), middleware.ErrorHandler)
	e.router.POST("/transfers", idempotency.Middleware(pool, config), func(c *gin.Context) {
		e.calls.Add(1)
		e.handle(c)
	})
	e.router.PUT("/transfers", idempotency.Middleware(pool, config), func(c *gin.Context) {
		e.calls.Add(1)
		e.handle(c)
	})
	e.router.GET("/transfers", idempotency.Middleware(pool, config), func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"transfers": []string{}})
	})

	return e
}

// createTransfer is a handler as a service writes it: it changes the database in the
// transaction of the middleware and answers 202.
func (e *env) createTransfer(c *gin.Context) {
	tx, ok := idempotency.Tx(c.Request.Context())
	require.True(e.t, ok, "The handler must run in the transaction of the middleware")

	sent, err := io.ReadAll(c.Request.Body)
	require.NoError(e.t, err)

	id := uuid.NewString()
	e.writeEffect(c.Request.Context(), tx, id, string(sent))

	c.Header("Location", "/transfers/"+id)
	c.JSON(http.StatusAccepted, gin.H{"transfer_id": id})
}

func (e *env) writeEffect(ctx context.Context, tx pgx.Tx, id, text string) {
	_, err := tx.Exec(ctx, "INSERT INTO effects (id, body) VALUES ($1, $2)", id, text)
	require.NoError(e.t, err)
}

// request sends a request through the router. An empty key sends no header.
func (e *env) request(method, target, key, payload string, headers ...string) *httptest.ResponseRecorder {
	e.t.Helper()

	request := httptest.NewRequest(method, target, strings.NewReader(payload))
	request.Header.Set("Content-Type", "application/json")

	if key != "" {
		request.Header.Set(idempotency.KeyHeader, key)
	}

	for i := 0; i+1 < len(headers); i += 2 {
		request.Header.Set(headers[i], headers[i+1])
	}

	recorder := httptest.NewRecorder()
	e.router.ServeHTTP(recorder, request)

	return recorder
}

func (e *env) post(key, payload string) *httptest.ResponseRecorder {
	e.t.Helper()

	return e.request(http.MethodPost, "/transfers", key, payload)
}

func (e *env) count(table string) int {
	e.t.Helper()

	var n int
	require.NoError(e.t, e.pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n))

	return n
}

func message(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()

	var response struct {
		Message string `json:"message"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))

	return response.Message
}

func TestMiddleware_RejectsAMissingOrMalformedKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		key  string
		code middleware.Code
	}{
		{name: "missing", key: "", code: middleware.CodeIdempotencyKeyRequired},
		{name: "too long", key: strings.Repeat("k", 256), code: middleware.CodeIdempotencyKeyInvalid},
		{name: "space", key: "two words", code: middleware.CodeIdempotencyKeyInvalid},
		{name: "non ASCII", key: "chave-é", code: middleware.CodeIdempotencyKeyInvalid},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e := newEnv(t, idempotency.Config{})

			recorder := e.post(tt.key, body)

			assert.Equal(t, http.StatusBadRequest, recorder.Code)
			assert.Contains(t, message(t, recorder), "Idempotency-Key")
			assert.Contains(t, recorder.Body.String(), `"code":"`+string(tt.code)+`"`)
			assert.Zero(t, e.calls.Load())
		})
	}
}

func TestMiddleware_AcceptsTheLongestKeyThatIsAllowed(t *testing.T) {
	t.Parallel()

	e := newEnv(t, idempotency.Config{})

	assert.Equal(t, http.StatusAccepted, e.post(strings.Repeat("k", 255), body).Code)
}

func TestMiddleware_SafeMethodsDoNotNeedAKey(t *testing.T) {
	t.Parallel()

	e := newEnv(t, idempotency.Config{})

	recorder := e.request(http.MethodGet, "/transfers", "", "")

	assert.Equal(t, http.StatusOK, recorder.Code)
	assert.Zero(t, e.count("idempotency_keys"))
}

// The correlation ids two requests bring.
const (
	firstID  = "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17"
	secondID = "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e18"
)

func TestMiddleware_FirstRequestRunsAndItsResponseIsStored(t *testing.T) {
	t.Parallel()

	e := newEnv(t, idempotency.Config{})

	recorder := e.request(http.MethodPost, "/transfers", "key-1", body, "X-Correlation-ID", firstID)

	require.Equal(t, http.StatusAccepted, recorder.Code)
	assert.Empty(t, recorder.Header().Get(idempotency.ReplayedHeader))
	assert.Equal(t, int32(1), e.calls.Load())
	assert.Equal(t, 1, e.count("effects"))

	var (
		scope, hash string
		status      int
		response    []byte
		headers     map[string][]string
		expiresAt   time.Time
	)
	require.NoError(t, e.pool.QueryRow(context.Background(),
		"SELECT scope, request_hash, status, response, headers, expires_at FROM idempotency_keys WHERE key = 'key-1'").
		Scan(&scope, &hash, &status, &response, &headers, &expiresAt))

	assert.Empty(t, scope)
	assert.Len(t, hash, 64)
	assert.Equal(t, http.StatusAccepted, status)
	assert.Equal(t, recorder.Body.String(), string(response))
	assert.WithinDuration(t, time.Now().Add(24*time.Hour), expiresAt, time.Minute)

	// What the handler set is part of the response, what came with the request is not
	assert.Equal(t, recorder.Header().Values("Location"), headers["Location"])
	assert.Contains(t, headers, "Content-Type")
	assert.NotContains(t, headers, "X-Correlation-Id")
}

func TestMiddleware_RepeatedRequestGetsTheSameResponse(t *testing.T) {
	t.Parallel()

	e := newEnv(t, idempotency.Config{})

	first := e.request(http.MethodPost, "/transfers", "key-1", body, "X-Correlation-ID", firstID)
	second := e.request(http.MethodPost, "/transfers", "key-1", body, "X-Correlation-ID", secondID)

	assert.Equal(t, first.Code, second.Code)
	assert.Equal(t, first.Body.String(), second.Body.String())
	assert.Equal(t, first.Header().Get("Location"), second.Header().Get("Location"))
	assert.Equal(t, first.Header().Get("Content-Type"), second.Header().Get("Content-Type"))
	assert.Equal(t, "true", second.Header().Get(idempotency.ReplayedHeader))

	// The correlation id belongs to the request that is answered now
	assert.Equal(t, secondID, second.Header().Get(middleware.CorrelationIDHeader))

	assert.Equal(t, int32(1), e.calls.Load(), "The handler must not run again")
	assert.Equal(t, 1, e.count("effects"))
	assert.Equal(t, 1, e.count("idempotency_keys"))
}

func TestMiddleware_KeyUsedForADifferentRequestIsAConflict(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		method  string
		target  string
		payload string
	}{
		{
			name:    "different body",
			method:  http.MethodPost,
			target:  "/transfers",
			payload: strings.Replace(body, "1500", "9900", 1),
		},
		{name: "different query", method: http.MethodPost, target: "/transfers?dry_run=true", payload: body},
		{name: "different method", method: http.MethodPut, target: "/transfers", payload: body},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e := newEnv(t, idempotency.Config{})

			first := e.post("key-1", body)
			require.Equal(t, http.StatusAccepted, first.Code)

			recorder := e.request(tt.method, tt.target, "key-1", tt.payload)

			assert.Equal(t, http.StatusConflict, recorder.Code)
			assert.Contains(t, message(t, recorder), "different request")
			assert.Empty(t, recorder.Header().Get(idempotency.ReplayedHeader))
			assert.Equal(t, int32(1), e.calls.Load())

			// The first request is still the one that is remembered
			assert.Equal(t, first.Body.String(), e.post("key-1", body).Body.String())
		})
	}
}

func TestMiddleware_ResponsesThatAreNotSuccessAreNotStored(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		status int
		fail   gin.HandlerFunc
	}{
		{
			name:   "client error",
			status: http.StatusUnprocessableEntity,
			fail: func(c *gin.Context) {
				middleware.Abort(c, http.StatusUnprocessableEntity, middleware.CodeInvalidTransfer, "Amount must be positive", nil)
			},
		},
		{
			name:   "server error",
			status: http.StatusInternalServerError,
			fail: func(c *gin.Context) {
				middleware.Abort(c, http.StatusInternalServerError, middleware.CodeInternalError, "Something broke", nil)
			},
		},
		{
			name:   "error registered for the error handler",
			status: http.StatusInternalServerError,
			fail: func(c *gin.Context) {
				_ = c.Error(errors.New("database is down"))
				c.Abort()
			},
		},
		{
			name:   "panic",
			status: http.StatusInternalServerError,
			fail:   func(*gin.Context) { panic("boom") },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e := newEnv(t, idempotency.Config{})

			// The handler writes something, then fails: the write must not stay
			e.handle = func(c *gin.Context) {
				tx, _ := idempotency.Tx(c.Request.Context())
				e.writeEffect(c.Request.Context(), tx, "id", "written before the failure")
				tt.fail(c)
			}

			failed := e.post("key-1", body)

			assert.Equal(t, tt.status, failed.Code)
			assert.Zero(t, e.count("effects"), "The writes of a failed request are rolled back")
			assert.Zero(t, e.count("idempotency_keys"), "A failed request does not use up the key")

			// The client fixes the problem and sends the request again, with the same key
			e.handle = e.createTransfer

			retried := e.post("key-1", strings.Replace(body, "1500", "1600", 1))

			assert.Equal(t, http.StatusAccepted, retried.Code)
			assert.Empty(t, retried.Header().Get(idempotency.ReplayedHeader))
			assert.Equal(t, 1, e.count("effects"))
		})
	}
}

func TestMiddleware_ResponseWithoutBodyIsStoredAndReplayed(t *testing.T) {
	t.Parallel()

	e := newEnv(t, idempotency.Config{})

	e.handle = func(c *gin.Context) { c.Status(http.StatusNoContent) }

	first := e.post("key-1", body)
	second := e.post("key-1", body)

	assert.Equal(t, http.StatusNoContent, first.Code)
	assert.Equal(t, http.StatusNoContent, second.Code)
	assert.Empty(t, second.Body.String())
	assert.Equal(t, "true", second.Header().Get(idempotency.ReplayedHeader))
	assert.Equal(t, int32(1), e.calls.Load())
}

func TestMiddleware_ConcurrentRequestsWithTheSameKeyRunTheHandlerOnce(t *testing.T) {
	t.Parallel()

	e := newEnv(t, idempotency.Config{})

	// Slow enough for the duplicates to arrive while the first is still running
	e.handle = func(c *gin.Context) {
		time.Sleep(300 * time.Millisecond)
		e.createTransfer(c)
	}

	const requests = 6

	recorders := make([]*httptest.ResponseRecorder, requests)

	var wg sync.WaitGroup
	for i := range requests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			recorders[i] = e.post("key-1", body)
		}()
	}
	wg.Wait()

	replayed := 0

	for _, recorder := range recorders {
		assert.Equal(t, http.StatusAccepted, recorder.Code)
		assert.Equal(t, recorders[0].Body.String(), recorder.Body.String(), "Every request gets the same response")

		if recorder.Header().Get(idempotency.ReplayedHeader) == "true" {
			replayed++
		}
	}

	assert.Equal(t, requests-1, replayed, "Only one request runs")
	assert.Equal(t, int32(1), e.calls.Load())
	assert.Equal(t, 1, e.count("effects"))
}

func TestMiddleware_RequestThatWaitsTooLongForTheFirstOneIsAConflict(t *testing.T) {
	t.Parallel()

	e := newEnv(t, idempotency.Config{LockTimeout: 150 * time.Millisecond})

	running := make(chan struct{})
	release := make(chan struct{})

	e.handle = func(c *gin.Context) {
		close(running)
		<-release
		e.createTransfer(c)
	}

	var (
		wg    sync.WaitGroup
		first *httptest.ResponseRecorder
	)

	wg.Add(1)
	go func() {
		defer wg.Done()
		first = e.post("key-1", body)
	}()

	<-running

	// The first request is still running when the second gives up waiting
	second := e.post("key-1", body)

	assert.Equal(t, http.StatusConflict, second.Code)
	assert.Equal(t, "1", second.Header().Get(idempotency.RetryAfterHeader))
	assert.Contains(t, message(t, second), "still being processed")

	close(release)
	wg.Wait()

	require.Equal(t, http.StatusAccepted, first.Code)

	// After it finished, trying again gives its response
	third := e.post("key-1", body)

	assert.Equal(t, first.Body.String(), third.Body.String())
	assert.Equal(t, "true", third.Header().Get(idempotency.ReplayedHeader))
	assert.Equal(t, int32(1), e.calls.Load())
}

func TestMiddleware_TheTimeoutOfTheWaitDoesNotReachTheHandler(t *testing.T) {
	t.Parallel()

	e := newEnv(t, idempotency.Config{LockTimeout: 150 * time.Millisecond})

	var timeout string

	e.handle = func(c *gin.Context) {
		tx, _ := idempotency.Tx(c.Request.Context())
		require.NoError(t, tx.QueryRow(c.Request.Context(), "SHOW lock_timeout").Scan(&timeout))
		e.createTransfer(c)
	}

	require.Equal(t, http.StatusAccepted, e.post("key-1", body).Code)

	// The handler locks rows of its own, and must wait for them as it would without the middleware
	assert.Equal(t, "0", timeout)
}

func TestMiddleware_ExpiredKeyCanBeUsedAgain(t *testing.T) {
	t.Parallel()

	e := newEnv(t, idempotency.Config{})
	ctx := context.Background()

	first := e.post("key-1", body)
	require.Equal(t, http.StatusAccepted, first.Code)

	_, err := e.pool.Exec(ctx, "UPDATE idempotency_keys SET expires_at = now() - interval '1 minute'")
	require.NoError(t, err)

	// It is a new request, even with another body
	other := strings.Replace(body, "1500", "9900", 1)
	second := e.post("key-1", other)

	assert.Equal(t, http.StatusAccepted, second.Code)
	assert.NotEqual(t, first.Body.String(), second.Body.String())
	assert.Empty(t, second.Header().Get(idempotency.ReplayedHeader))
	assert.Equal(t, int32(2), e.calls.Load())
	assert.Equal(t, 1, e.count("idempotency_keys"), "The expired record is replaced")

	// And it is remembered again
	assert.Equal(t, second.Body.String(), e.post("key-1", other).Body.String())
}

func TestDeleteExpired(t *testing.T) {
	t.Parallel()

	e := newEnv(t, idempotency.Config{})
	ctx := context.Background()

	require.Equal(t, http.StatusAccepted, e.post("old", body).Code)
	require.Equal(t, http.StatusAccepted, e.post("current", body).Code)

	_, err := e.pool.Exec(ctx, "UPDATE idempotency_keys SET expires_at = now() - interval '1 minute' WHERE key = 'old'")
	require.NoError(t, err)

	deleted, err := idempotency.DeleteExpired(ctx, e.pool)

	require.NoError(t, err)
	assert.EqualValues(t, 1, deleted)
	assert.Equal(t, 1, e.count("idempotency_keys"))
	assert.Equal(t, "true", e.post("current", body).Header().Get(idempotency.ReplayedHeader))
}

func TestMiddleware_ScopesDoNotShareKeys(t *testing.T) {
	t.Parallel()

	e := newEnv(t, idempotency.Config{
		Scope: func(c *gin.Context) string { return c.GetHeader("X-Client") },
	})

	alice := e.request(http.MethodPost, "/transfers", "key-1", body, "X-Client", "alice")
	bob := e.request(http.MethodPost, "/transfers", "key-1", body, "X-Client", "bob")

	// The same key and the same request, from another client, is a request of its own
	assert.Equal(t, http.StatusAccepted, bob.Code)
	assert.Empty(t, bob.Header().Get(idempotency.ReplayedHeader))
	assert.NotEqual(t, alice.Body.String(), bob.Body.String())
	assert.Equal(t, int32(2), e.calls.Load())

	again := e.request(http.MethodPost, "/transfers", "key-1", body, "X-Client", "alice")

	assert.Equal(t, alice.Body.String(), again.Body.String())
	assert.Equal(t, "true", again.Header().Get(idempotency.ReplayedHeader))
}

func TestMiddleware_HandlerReadsTheBodyAndItIsLimited(t *testing.T) {
	t.Parallel()

	e := newEnv(t, idempotency.Config{MaxBodyBytes: 128})

	var seen string

	e.handle = func(c *gin.Context) {
		sent, err := io.ReadAll(c.Request.Body)
		require.NoError(t, err)

		seen = string(sent)
		c.JSON(http.StatusAccepted, gin.H{})
	}

	require.Equal(t, http.StatusAccepted, e.post("key-1", body).Code)
	assert.Equal(t, body, seen, "The body was read to be hashed, and is still there for the handler")

	tooLarge := e.post("key-2", strings.Repeat("x", 129))

	assert.Equal(t, http.StatusRequestEntityTooLarge, tooLarge.Code)
	assert.Equal(t, int32(1), e.calls.Load())
}

func TestTx_IsOnlyAvailableThroughTheMiddleware(t *testing.T) {
	t.Parallel()

	tx, ok := idempotency.Tx(context.Background())

	assert.False(t, ok)
	assert.Nil(t, tx)
}

// A response stored before the error responses changed, or by any other version, is replayed byte for
// byte: what is stored is never read, only sent.
func TestMiddleware_ReplaysAResponseStoredInAnotherFormat(t *testing.T) {
	t.Parallel()

	const old = `{"message":"Accepted","error":"a detail","timestamp":"2026-01-02T03:04:05Z"}`

	e := newEnv(t, idempotency.Config{})
	require.Equal(t, http.StatusAccepted, e.post("key-1", body).Code)

	_, err := e.pool.Exec(context.Background(),
		`UPDATE idempotency_keys SET status = 201, response = $1, headers = '{"Location":["/old"]}'`, []byte(old))
	require.NoError(t, err)

	replayed := e.post("key-1", body)

	assert.Equal(t, http.StatusCreated, replayed.Code)
	assert.Equal(t, old, replayed.Body.String())
	assert.Equal(t, "/old", replayed.Header().Get("Location"))
	assert.Equal(t, "true", replayed.Header().Get(idempotency.ReplayedHeader))
}

// The request line tells the shape of the body although the middleware reads it before the handler
// does, and neither the key nor a value reaches the log.
//
//nolint:paralleltest // captures the default logger of the process
func TestMiddleware_RequestLine(t *testing.T) {
	fields := []any{"from", "to", "amount", "currency"}

	tests := []struct {
		name       string
		key        string
		payload    string
		wantMsg    string
		wantCode   any
		wantFields []any
		wantBytes  int
	}{
		{name: "first request", key: "MARKER", payload: body, wantMsg: "POST /transfers 202", wantFields: fields, wantBytes: len(body)},
		{name: "replayed", key: "MARKER", payload: body, wantMsg: "POST /transfers 202", wantFields: fields, wantBytes: len(body)},
		{
			name: "reused", key: "MARKER", payload: `{"other":"MARKER"}`, wantMsg: "POST /transfers 409 idempotency_key_reused",
			wantCode: "idempotency_key_reused", wantFields: []any{"other"}, wantBytes: 18,
		},
		{name: "no key", payload: body, wantMsg: "POST /transfers 400 idempotency_key_required", wantCode: "idempotency_key_required"},
		{
			name: "too large", key: "MARKER-2", payload: `{"from":"` + strings.Repeat("MARKER", 50) + `"}`,
			wantMsg: "POST /transfers 413 body_too_large", wantCode: "body_too_large", wantFields: []any{"from"}, wantBytes: 129,
		},
	}

	e := newEnv(t, idempotency.Config{MaxBodyBytes: 128})
	router := gin.New()
	router.Use(middleware.RequestLogger())
	router.POST("/transfers", idempotency.Middleware(e.pool, idempotency.Config{MaxBodyBytes: 128}), e.createTransfer)
	e.router = router

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buffer bytes.Buffer

			previous := slog.Default()
			t.Cleanup(func() { slog.SetDefault(previous) })
			slog.SetDefault(logger.New(&buffer, "test-service"))

			e.post(tt.key, tt.payload)

			lines := strings.Split(strings.TrimSpace(buffer.String()), "\n")

			var record map[string]any
			require.NoError(t, json.Unmarshal([]byte(lines[len(lines)-1]), &record))

			assert.Equal(t, tt.wantMsg, record["msg"])
			assert.NotContains(t, buffer.String(), "MARKER")
			assert.NotContains(t, buffer.String(), "acc-1")
			assert.Equal(t, tt.wantCode, record["error.code"])
			assert.InDelta(t, tt.wantBytes, record["http.request.body_bytes"], 0)

			if tt.wantFields == nil {
				assert.NotContains(t, record, "http.request.fields", "Refused before the body was read")
			} else {
				assert.Equal(t, tt.wantFields, record["http.request.fields"])
			}
		})
	}
}
