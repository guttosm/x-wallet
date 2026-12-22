package middleware_test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lastRecord parses the only line of the log.
func lastRecord(t *testing.T, buffer *bytes.Buffer) map[string]any {
	t.Helper()

	var record map[string]any
	require.NoError(t, json.Unmarshal(buffer.Bytes(), &record), "One line per request, got: %s", buffer.String())

	return record
}

// readAll is a handler that reads the whole body.
func readAll(c *gin.Context) {
	_, _ = io.Copy(io.Discard, c.Request.Body)
	c.Status(http.StatusOK)
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestRequestLogger_Line(t *testing.T) {
	tests := []struct {
		name      string
		method    string
		target    string
		handler   gin.HandlerFunc
		wantLevel string
		wantMsg   string
		want      map[string]any
		wantNot   []string
	}{
		{
			name: "success", method: http.MethodGet, target: "/accounts/acc-MARKER/balance", handler: readAll,
			wantLevel: "INFO", wantMsg: "GET /accounts/:id/balance 200",
			want:    map[string]any{"http.method": "GET", "http.route": "/accounts/:id/balance", "http.status_code": 200.0},
			wantNot: []string{"error.code", "error.kind", "http.request.body_bytes", "http.request.fields", "http.request.query_keys", "usr.id"},
		},
		{
			name: "the caller", method: http.MethodGet, target: "/accounts/1/balance",
			handler: func(c *gin.Context) {
				middleware.SetUser(c, "user-1", "wallet-app")
				c.Status(http.StatusOK)
			},
			wantLevel: "INFO", wantMsg: "GET /accounts/:id/balance 200",
			want: map[string]any{"usr.id": "user-1", "client.id": "wallet-app"},
		},
		{
			name: "client error that says no code", method: http.MethodGet, target: "/accounts/1/balance",
			handler:   func(c *gin.Context) { c.Status(http.StatusConflict) },
			wantLevel: "WARN", wantMsg: "GET /accounts/:id/balance 409",
			want: map[string]any{"error.kind": "conflict"}, wantNot: []string{"error.code"},
		},
		{
			name: "unknown route", method: http.MethodGet, target: "/MARKER", handler: readAll,
			wantLevel: "WARN", wantMsg: "GET unmatched 404 route_not_found",
			want: map[string]any{
				"http.route": "unmatched", "error.kind": "not_found",
				"error.code": "route_not_found", "error.message": "Route not found",
			},
		},
		{
			name: "unknown method", method: "MARKER", target: "/accounts/1/balance", handler: readAll,
			wantLevel: "WARN", wantMsg: "_OTHER unmatched 404 route_not_found",
			want: map[string]any{"http.method": "_OTHER"},
		},
		{
			name: "error no handler answered", method: http.MethodGet, target: "/accounts/1/balance",
			handler:   func(c *gin.Context) { _ = c.Error(errors.New("connection refused")) },
			wantLevel: "ERROR", wantMsg: "GET /accounts/:id/balance 500 internal_error",
			want: map[string]any{"error.message": "An error occurred", "error.cause": "connection refused", "error.kind": "internal"},
		},
		{
			name: "error after the answer", method: http.MethodGet, target: "/accounts/1/balance",
			handler: func(c *gin.Context) {
				c.String(http.StatusOK, "part of it")
				_ = c.Error(errors.New("connection reset"))
			},
			wantLevel: "ERROR", wantMsg: "GET /accounts/:id/balance 200",
			want: map[string]any{"error.cause": "connection reset", "error.kind": "internal"},
		},
		{
			name: "error after a refusal may quote the request", method: http.MethodGet, target: "/accounts/1/balance",
			handler: func(c *gin.Context) {
				c.String(http.StatusBadRequest, "no")
				_ = c.Error(errors.New("MARKER"))
			},
			wantLevel: "WARN", wantMsg: "GET /accounts/:id/balance 400",
			wantNot: []string{"error.cause"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buffer := captureLogs(t)

			router := gin.New()
			router.Use(middleware.CorrelationID(), middleware.RequestLogger(), middleware.Recovery(), middleware.ErrorHandler)
			router.NoRoute(middleware.NoRoute)
			router.GET("/accounts/:id/balance", tt.handler)

			request := httptest.NewRequest(tt.method, tt.target, nil)
			request.Header.Set(middleware.CorrelationIDHeader, correlationID)
			router.ServeHTTP(httptest.NewRecorder(), request)

			record := lastRecord(t, buffer)
			assert.Equal(t, tt.wantLevel, record["level"])
			assert.Equal(t, tt.wantMsg, record["msg"])
			assert.Equal(t, correlationID, record["correlation_id"])
			assert.IsType(t, 0.0, record["duration"])

			for key, value := range tt.want {
				assert.Equal(t, value, record[key], key)
			}

			for _, key := range append(tt.wantNot, "method", "path", "status", "duration_ms", "client_ip", "error") {
				assert.NotContains(t, record, key)
			}

			assert.NotContains(t, buffer.String(), "MARKER")
		})
	}
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestRequestLogger_PanicHasItsOwnLineAndTheRequestLine(t *testing.T) {
	buffer := captureLogs(t)

	router := gin.New()
	router.Use(middleware.RequestLogger(), middleware.Recovery())
	router.GET("/test", func(*gin.Context) { panic("boom") })
	performRequest(router)

	lines := strings.Split(strings.TrimSpace(buffer.String()), "\n")
	require.Len(t, lines, 2)
	assert.Contains(t, lines[0], `"msg":"Panic recovered"`)
	assert.Contains(t, lines[1], `"msg":"GET /test 500 internal_error"`)
}

// shapeOf sends a body through the middleware and returns the line.
func shapeOf(t *testing.T, target string, body io.Reader, handler gin.HandlerFunc) map[string]any {
	t.Helper()

	buffer := captureLogs(t)

	router := gin.New()
	router.Use(middleware.RequestLogger())
	router.POST("/test", handler)
	router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, target, body))

	return lastRecord(t, buffer)
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestRequestLogger_FieldsOfTheBody(t *testing.T) {
	many := make([]string, 0, 40)
	for range 40 {
		many = append(many, `"x":1`)
	}

	tests := []struct {
		name string
		body string
		want []any
	}{
		{name: "names in order", body: `{"from":"a","to":"b","amount":1}`, want: []any{"from", "to", "amount"}},
		{name: "top level only", body: ` { "a" : {"b":[{"c":1}]} , "d" : [1,{"e":2}] }`, want: []any{"a", "d"}},
		{name: "strings that look like structure", body: `{"a":"},{\"b\":1,\\","c":"\\"}`, want: []any{"a", "c"}},
		{name: "a value as a name", body: `{"maria@example.com":1,"52998224725":2,"a b":3,"":4,"ok":5}`, want: []any{"invalid_name", "invalid_name", "invalid_name", "invalid_name", "ok"}},
		{name: "an id as a name", body: `{"acc-001":1,"x-0194f3a2-7c1d":2}`, want: []any{"invalid_name", "invalid_name"}},
		{name: "an escaped name", body: `{"\u0061":1,"a\"b":2,"c":3}`, want: []any{"invalid_name", "invalid_name", "c"}},
		{name: "a name of 64 and one of 65", body: `{"` + strings.Repeat("a", 64) + `":1,"` + strings.Repeat("a", 65) + `":2}`, want: []any{strings.Repeat("a", 64), "invalid_name"}},
		{name: "no colon, no name", body: `{"a":1,"MARKER"`, want: []any{"a"}},
		{name: "stops where it is not valid", body: `{"a":1} {"b":2}`, want: []any{"a"}},
		{name: "not an object", body: `["a"]`},
		{name: "not JSON", body: `from=a&to=b`},
		{name: "no more than 32", body: "{" + strings.Join(many, ",") + "}", want: func() []any {
			names := make([]any, 32)
			for i := range names {
				names[i] = "x"
			}

			return names
		}()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Whole, and one byte at a time: the names do not depend on how the handler reads
			for _, reader := range []io.Reader{strings.NewReader(tt.body), iotest.OneByteReader(strings.NewReader(tt.body))} {
				record := shapeOf(t, "/test", reader, readAll)

				assert.InDelta(t, len(tt.body), record["http.request.body_bytes"], 0)

				if tt.want == nil {
					assert.NotContains(t, record, "http.request.fields")
				} else {
					assert.Equal(t, tt.want, record["http.request.fields"])
				}
			}
		})
	}
}

// The body is looked at up to 64 KiB, and still counted and delivered beyond it.
//
//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestRequestLogger_LargeBody(t *testing.T) {
	body := `{"first":"` + strings.Repeat("a", 70<<10) + `","late":1}`

	var received int

	record := shapeOf(t, "/test", strings.NewReader(body), func(c *gin.Context) {
		content, err := io.ReadAll(c.Request.Body)
		assert.NoError(t, err)

		received = len(content)
	})

	assert.Equal(t, len(body), received)
	assert.InDelta(t, len(body), record["http.request.body_bytes"], 0)
	assert.Equal(t, []any{"first"}, record["http.request.fields"])
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestRequestLogger_ReadsNoMoreThanTheHandler(t *testing.T) {
	// A handler that reads nothing leaves the body alone
	untouched := strings.NewReader(`{"a":1}`)
	record := shapeOf(t, "/test", untouched, func(c *gin.Context) { c.Status(http.StatusOK) })

	assert.Equal(t, 7, untouched.Len())
	assert.InDelta(t, 0, record["http.request.body_bytes"], 0)
	assert.NotContains(t, record, "http.request.fields")

	// A limit still ends the reading, with the error the handlers look for
	limited := strings.NewReader(`{"a":"` + strings.Repeat("b", 1000) + `"}`)

	shapeOf(t, "/test", limited, func(c *gin.Context) {
		_, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, 10))

		var tooLarge *http.MaxBytesError
		assert.ErrorAs(t, err, &tooLarge)
	})
}

//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestRequestLogger_QueryKeysAndContentType(t *testing.T) {
	tests := []struct {
		name        string
		query       string
		contentType string
		wantKeys    []any
		wantType    any
	}{
		{name: "none"},
		{name: "keys once each", query: "?limit=5&cursor=MARKER&limit=6&flag", wantKeys: []any{"limit", "cursor", "flag"}},
		{name: "a value as a key", query: "?maria%40example.com&a.b=1&&=2", wantKeys: []any{"invalid_name"}},
		{name: "type without its parameters", contentType: "Application/JSON; charset=MARKER", wantType: "application/json"},
		{name: "unknown type", contentType: "text/MARKER", wantType: "other"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buffer := captureLogs(t)

			router := gin.New()
			router.Use(middleware.RequestLogger())
			router.GET("/test", readAll)

			request := httptest.NewRequest(http.MethodGet, "/test"+tt.query, nil)
			request.Header.Set("Content-Type", tt.contentType)
			router.ServeHTTP(httptest.NewRecorder(), request)

			record := lastRecord(t, buffer)
			assert.NotContains(t, buffer.String(), "MARKER")
			assert.Equal(t, tt.wantType, record["http.request.content_type"])

			if tt.wantKeys == nil {
				assert.NotContains(t, record, "http.request.query_keys")
			} else {
				assert.Equal(t, tt.wantKeys, record["http.request.query_keys"])
			}
		})
	}
}

// A stream reaches the client event by event, while the request is still running, and has its line
// once it ends.
//
//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestRequestLogger_DoesNotHoldAStream(t *testing.T) {
	buffer := captureLogs(t)
	next, logged := make(chan struct{}), make(chan struct{})

	router := gin.New()
	router.Use(
		func(c *gin.Context) { c.Next(); close(logged) },
		middleware.Tracing(), middleware.TraceID(), middleware.CorrelationID(),
		middleware.RequestLogger(), middleware.Recovery(), middleware.ErrorHandler,
	)
	router.GET("/events", func(c *gin.Context) {
		c.Header("Content-Type", "text/event-stream")

		for i := range 2 {
			_, _ = fmt.Fprintf(c.Writer, "id: %d\n\n", i)
			c.Writer.Flush()
			<-next
		}
	})

	server := httptest.NewServer(router)
	defer server.Close()

	client := &http.Client{Timeout: 30 * time.Second}

	response, err := client.Get(server.URL + "/events")
	require.NoError(t, err)

	defer func() { _ = response.Body.Close() }()

	reader := bufio.NewReader(response.Body)

	for i := range 2 {
		// Would wait forever if the event were held: the handler is blocked until it was read
		line, err := reader.ReadString('\n')
		require.NoError(t, err)
		assert.Equal(t, fmt.Sprintf("id: %d\n", i), line)

		_, err = reader.ReadString('\n')
		require.NoError(t, err)

		next <- struct{}{}
	}

	<-logged
	assert.Equal(t, "GET /events 200", lastRecord(t, buffer)["msg"])
}

// No value of a request reaches the log, wherever the client puts it.
//
//nolint:paralleltest // captures the default logger of the process, see captureLogs
func TestLeak_NoValueOfARequestIsLogged(t *testing.T) {
	const marker = "MARKER"

	handlers := map[string]gin.HandlerFunc{
		"handler that binds":              bind,
		"handler that panics":             func(c *gin.Context) { bind(c); panic(marker) },
		"handler that panics on an error": func(c *gin.Context) { bind(c); panic(fmt.Errorf("no user %s@example.com", marker)) },
		"error of gin": func(c *gin.Context) {
			var body payload
			_ = c.BindJSON(&body)
		},
		"5xx whose cause quotes the request": func(c *gin.Context) {
			middleware.Abort(c, http.StatusInternalServerError, middleware.CodeInternalError, "Failed",
				fmt.Errorf("send to %s@example.com: refused", marker))
		},
	}

	bodies := map[string]string{
		"valid":            `{"from":"MARKER","amount":1}`,
		"too long":         `{"from":"MARKERMARKER","amount":1}`,
		"wrong type":       `{"from":"a","amount":"MARKER"}`,
		"not an object":    `"MARKER"`,
		"not JSON":         `{"from":MARKER}`,
		"cut short":        `{"from":"MARKER`,
		"as an e-mail key": `{"MARKER@example.com":1}`,
		"as a key of text": `{"MARKER has spaces":1}`,
		"as an account":    `{"acc-MARKER":1}`,
		"as a long key":    `{"MARKER` + strings.Repeat("a", 64) + `":1}`,
		"as digits":        `{"MARKER52998224725":1}`,
		"as a nested key":  `{"address":{"MARKER":"MARKER"}}`,
		"as a form":        `from=MARKER&MARKER=1`,
	}

	for handlerName, handler := range handlers {
		for bodyName, body := range bodies {
			t.Run(handlerName+"/"+bodyName, func(t *testing.T) {
				buffer := captureLogs(t)

				router := gin.New()
				router.Use(middleware.Tracing(), middleware.TraceID(), middleware.CorrelationID(),
					middleware.RequestLogger(), middleware.Recovery(), middleware.ErrorHandler)
				router.POST("/accounts/:id", handler)

				request := httptest.NewRequest(http.MethodPost,
					"/accounts/acc-MARKER?email=MARKER&MARKER%40example.com=1&acc-MARKER=2", strings.NewReader(body))
				request.Host = marker + ".example.com"

				for _, name := range []string{
					"Authorization", "Cookie", "User-Agent", "Referer", "X-Forwarded-For", "Idempotency-Key", "Baggage", "X-Marker",
					middleware.CorrelationIDHeader,
				} {
					request.Header.Set(name, marker)
				}

				request.Header.Set("Content-Type", "text/MARKER; charset=MARKER")
				router.ServeHTTP(httptest.NewRecorder(), request)

				require.NotEmpty(t, buffer.String())
				assert.NotContains(t, buffer.String(), marker)
			})
		}
	}
}

// BenchmarkRequestShape measures what the request line costs, by the size of the body. "off" is the
// same request with no request line.
func BenchmarkRequestShape(b *testing.B) {
	previous := slog.Default()
	b.Cleanup(func() { slog.SetDefault(previous) })
	slog.SetDefault(logger.New(writer{}, "test-service"))

	small := []byte(`{"from":"acc-source","to":"acc-destination","amount":1500,"currency":"BRL"}`)
	large := []byte(`{"reason":"` + strings.Repeat("a", 32<<10) + `","amount":1500}`)

	for _, bm := range []struct {
		name string
		body []byte
		skip []string
	}{
		{name: "small/off", body: small, skip: []string{"/test"}},
		{name: "small/on", body: small},
		{name: "32KiB/off", body: large, skip: []string{"/test"}},
		{name: "32KiB/on", body: large},
	} {
		b.Run(bm.name, func(b *testing.B) {
			router := gin.New()
			router.Use(middleware.RequestLogger(bm.skip...))
			router.POST("/test", readAll)

			reader := bytes.NewReader(bm.body)
			request := httptest.NewRequest(http.MethodPost, "/test", nil)
			response := httptest.NewRecorder()

			b.SetBytes(int64(len(bm.body)))
			b.ReportAllocs()

			for b.Loop() {
				reader.Reset(bm.body)
				request.Body = io.NopCloser(reader)

				router.ServeHTTP(response, request)
			}
		})
	}
}

// writer discards the log. It is not io.Discard, for which slog would skip the work.
type writer struct{}

func (writer) Write(p []byte) (int, error) { return len(p), nil }
