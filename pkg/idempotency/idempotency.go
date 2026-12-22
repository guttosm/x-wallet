// Package idempotency makes HTTP requests safe to repeat. A client sends an Idempotency-Key
// header, and a request that repeats the key gets the response of the first one instead of
// running again.
package idempotency

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/aftercommit"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// KeyHeader is the request header that carries the idempotency key.
	KeyHeader = "Idempotency-Key"

	// ReplayedHeader is set to "true" on a response that was stored by an earlier request.
	ReplayedHeader = "Idempotency-Replayed"

	// RetryAfterHeader tells a client whose request is still being processed when to try again.
	RetryAfterHeader = "Retry-After"

	maxKeyLength = 255

	defaultTTL          = 24 * time.Hour
	defaultLockTimeout  = 5 * time.Second
	defaultMaxBodyBytes = 1 << 20
)

// Config tunes the middleware. Every field is optional.
type Config struct {
	// How long a key is remembered. After that the key can be used for a new request. Defaults to
	// 24 hours.
	TTL time.Duration
	// How long a request waits for another one with the same key that is still running, before it
	// answers 409. Defaults to 5 seconds.
	LockTimeout time.Duration
	// The largest request body accepted, since it is read to be hashed. Defaults to 1 MiB.
	MaxBodyBytes int64
	// Tells which client a key belongs to. Two scopes can use the same key without seeing each
	// other's responses. A route with authenticated requests must set it, to auth.Subject: the guard
	// runs before this middleware, so the subject is a verified one. Defaults to a single scope for
	// everybody, which is only right for a public route.
	Scope func(c *gin.Context) string
}

// withDefaults fills the fields that were not set.
func (c Config) withDefaults() Config {
	if c.TTL <= 0 {
		c.TTL = defaultTTL
	}

	if c.LockTimeout <= 0 {
		c.LockTimeout = defaultLockTimeout
	}

	if c.MaxBodyBytes <= 0 {
		c.MaxBodyBytes = defaultMaxBodyBytes
	}

	return c
}

// txKey is the context key of the transaction the middleware opened for the request.
type txKey struct{}

// WithTx returns a context that carries the transaction, as the middleware gives it to a handler.
//
// The middleware uses it for every request. Code that runs a handler without the middleware, such
// as a test, uses it to give the handler the transaction it expects.
func WithTx(ctx context.Context, tx pgx.Tx) context.Context {
	return context.WithValue(ctx, txKey{}, tx)
}

// Tx returns the transaction the middleware opened for the request.
//
// It returns the transaction. The middleware commits it when the handler answers with a 2xx status,
// and rolls it back otherwise. It returns false if the request did not go through the middleware.
func Tx(ctx context.Context) (pgx.Tx, bool) {
	tx, ok := ctx.Value(txKey{}).(pgx.Tx)

	return tx, ok
}

// Middleware creates the middleware that enforces the Idempotency-Key header.
//
//   - Requests with a safe method (GET, HEAD, OPTIONS, TRACE) pass through untouched. Any other
//     request must have the header, or it is answered with 400.
//   - The first request with a key runs the handler inside a transaction, available to it through
//     Tx. When the handler answers with a 2xx status, the response is stored with the key and the
//     transaction commits, so the effects of the handler and the record that they happened are one.
//     The response is sent to the client after that.
//   - A request with a key that was already used returns the stored response, with the header
//     Idempotency-Replayed: true, and the handler does not run.
//   - A key used with a different method, path, query or body is an error: 409.
//   - Two requests with the same key at the same time do not run together. The second waits for the
//     first, up to LockTimeout, and then gets its stored response. If the first takes longer the
//     second is answered with 409 and a Retry-After.
//   - A response that is not 2xx is not stored, and the transaction is rolled back, with whatever
//     the handler wrote. The request did nothing, so the client can fix it and send it again with
//     the same key. This is also the case when the handler registers an error in the context, or
//     panics.
//   - config: the options. The zero value is usable.
func Middleware(pool *pgxpool.Pool, config Config) gin.HandlerFunc {
	m := &handler{pool: pool, config: config.withDefaults()}

	return m.serve
}

// handler holds what the middleware needs to serve a request.
type handler struct {
	pool   *pgxpool.Pool
	config Config
}

// serve is the middleware.
func (h *handler) serve(c *gin.Context) {
	if isSafe(c.Request.Method) {
		c.Next()
		return
	}

	key := c.GetHeader(KeyHeader)
	if code, problem := validateKey(key); problem != "" {
		middleware.Abort(c, http.StatusBadRequest, code, problem, nil)
		return
	}

	body, err := readBody(c, h.config.MaxBodyBytes)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			middleware.Abort(c, http.StatusRequestEntityTooLarge, middleware.CodeBodyTooLarge,
				fmt.Sprintf("The request body is larger than %d bytes", h.config.MaxBodyBytes), nil)
			return
		}

		middleware.Abort(c, http.StatusBadRequest, middleware.CodeBodyUnreadable, "The request body could not be read", nil)

		return
	}

	scope := ""
	if h.config.Scope != nil {
		scope = h.config.Scope(c)
	}

	h.process(c, scope, key, hashRequest(c.Request, body))
}

// process runs the request, or answers it from what is stored.
func (h *handler) process(c *gin.Context, scope, key, hash string) {
	ctx := c.Request.Context()

	tx, err := h.pool.Begin(ctx)
	if err != nil {
		h.fail(c, "begin", err)
		return
	}
	// Discards the writes of the handler unless the response is stored. It does nothing after a commit
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	if err := h.lock(ctx, tx, scope, key); err != nil {
		if isLockTimeout(err) {
			c.Header(RetryAfterHeader, "1")
			middleware.Abort(c, http.StatusConflict, middleware.CodeIdempotencyInProgress,
				"A request with this Idempotency-Key is still being processed", nil)

			return
		}

		h.fail(c, "lock", err)

		return
	}

	stored, err := find(ctx, tx, scope, key)
	if err != nil {
		h.fail(c, "find", err)
		return
	}

	if stored != nil {
		// Nothing is left to do in the database, so give the connection back before answering
		_ = tx.Rollback(context.WithoutCancel(ctx))

		h.replay(c, stored, hash)

		return
	}

	h.execute(c, tx, scope, key, hash)
}

// execute runs the handler of the route in the transaction, and decides what to do with its response.
func (h *handler) execute(c *gin.Context, tx pgx.Tx, scope, key, hash string) {
	ctx := c.Request.Context()

	original := c.Writer
	headers := original.Header().Clone()
	buffered := newBufferedWriter(original)

	// What the handler reports through aftercommit only happens if its response is stored
	hookCtx, runHooks := aftercommit.With(WithTx(ctx, tx))

	c.Request = c.Request.WithContext(hookCtx)
	c.Writer = buffered

	func() {
		// Also when the handler panics, so the recovery middleware writes to the real response
		defer func() { c.Writer = original }()

		c.Next()
	}()

	if len(c.Errors) == 0 && buffered.isSuccess() {
		record := stored{
			hash:    hash,
			status:  buffered.Status(),
			body:    buffered.body.Bytes(),
			headers: changedHeaders(headers, original.Header()),
		}

		if err := save(ctx, tx, scope, key, record, h.config.TTL); err != nil {
			restoreHeaders(original.Header(), headers)
			h.fail(c, "save", err)

			return
		}

		if err := tx.Commit(ctx); err != nil {
			restoreHeaders(original.Header(), headers)
			h.fail(c, "commit", err)

			return
		}

		runHooks(ctx)
	}

	// The client only sees the response once it is decided: stored, or discarded with the transaction
	buffered.flush()
}

// replay answers with the response that was stored for the key.
func (h *handler) replay(c *gin.Context, record *stored, hash string) {
	if record.hash != hash {
		middleware.Abort(c, http.StatusConflict, middleware.CodeIdempotencyKeyReused,
			"This Idempotency-Key was already used with a different request", nil)

		return
	}

	// Without the key, which the client chooses: it can hold anything
	slog.InfoContext(c.Request.Context(), "Idempotent request replayed", "status", record.status)

	header := c.Writer.Header()
	for name, values := range record.headers {
		for _, value := range values {
			header.Add(name, value)
		}
	}

	header.Set(ReplayedHeader, "true")

	c.Abort()
	c.Writer.WriteHeader(record.status)

	if len(record.body) == 0 {
		c.Writer.WriteHeaderNow()
		return
	}

	if _, err := c.Writer.Write(record.body); err != nil {
		slog.WarnContext(c.Request.Context(), "Failed to write the replayed response", "error", err)
	}
}

// lock serialises the requests that share a key, until the transaction ends.
func (h *handler) lock(ctx context.Context, tx pgx.Tx, scope, key string) error {
	timeout := "SET LOCAL lock_timeout = " + strconv.FormatInt(h.config.LockTimeout.Milliseconds(), 10)
	if _, err := tx.Exec(ctx, timeout); err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", lockName(scope, key)); err != nil {
		return err
	}

	// The handler must not inherit the timeout meant for this wait
	_, err := tx.Exec(ctx, "RESET lock_timeout")

	return err
}

// fail answers a request that could not be handled because of the database.
func (h *handler) fail(c *gin.Context, step string, err error) {
	middleware.Abort(c, http.StatusInternalServerError, middleware.CodeInternalError, "The request could not be processed",
		middleware.DependencyError(fmt.Errorf("idempotency key: %s: %w", step, err)))
}

// isSafe reports whether the method never changes anything, so a repeat needs no protection.
func isSafe(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace:
		return true
	}

	return false
}

// validateKey checks the shape of the key: 1 to 255 visible ASCII characters. It returns the code
// and what to tell the client when the key is not valid, or an empty text.
func validateKey(key string) (code middleware.Code, problem string) {
	if key == "" {
		return middleware.CodeIdempotencyKeyRequired, fmt.Sprintf("The %s header is required", KeyHeader)
	}

	if len(key) > maxKeyLength {
		return middleware.CodeIdempotencyKeyInvalid, fmt.Sprintf("The %s header must have at most %d characters", KeyHeader, maxKeyLength)
	}

	for i := range len(key) {
		if key[i] < 0x21 || key[i] > 0x7e {
			return middleware.CodeIdempotencyKeyInvalid, fmt.Sprintf("The %s header must only have visible ASCII characters", KeyHeader)
		}
	}

	return "", ""
}

// readBody reads the request body, and puts it back for the handler.
func readBody(c *gin.Context, limit int64) ([]byte, error) {
	if c.Request.Body == nil {
		return nil, nil
	}

	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, limit))
	if err != nil {
		return nil, err
	}

	c.Request.Body = io.NopCloser(bytes.NewReader(body))

	return body, nil
}

// isLockTimeout reports whether the database gave up waiting for a lock.
func isLockTimeout(err error) bool {
	var pgErr interface{ SQLState() string }

	return errors.As(err, &pgErr) && pgErr.SQLState() == "55P03"
}
