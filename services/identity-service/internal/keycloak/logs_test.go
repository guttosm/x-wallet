package keycloak_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/guttosm/x-wallet/services/identity-service/internal/keycloak"
	"github.com/guttosm/x-wallet/services/identity-service/internal/logtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var logs *logtest.Recorder

func TestMain(m *testing.M) {
	logs = logtest.Install()

	m.Run()
}

// A call that fails has one line, which names what Keycloak answered and never whom it was about.
func TestClient_LogsTheCallsThatFail(t *testing.T) {
	t.Parallel()

	answer := func(status int, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		}
	}

	tests := []struct {
		name      string
		handler   http.HandlerFunc
		timeout   time.Duration
		wantMsg   string
		wantKind  string
		wantCause string
	}{
		{
			name: "refused", handler: answer(http.StatusUnauthorized, `{"error":"invalid_client","error_description":"Zulmira Marker"}`),
			wantMsg: "keycloak find_user refused", wantKind: "refused", wantCause: "answered 401: invalid_client",
		},
		{
			name: "an error that is not a known code", handler: answer(http.StatusBadRequest, `{"error":"Zulmira Marker"}`),
			wantMsg: "keycloak find_user refused", wantKind: "refused", wantCause: "answered 400",
		},
		{
			name: "unavailable", handler: answer(http.StatusBadGateway, "zulmira@marker.example"),
			wantMsg: "keycloak find_user unavailable", wantKind: "unavailable", wantCause: "answered 502",
		},
		{
			name: "too slow", handler: func(_ http.ResponseWriter, r *http.Request) {
				// The server only sees that the client left once the body was read
				_, _ = io.Copy(io.Discard, r.Body)
				<-r.Context().Done()
			}, timeout: 50 * time.Millisecond,
			wantMsg: "keycloak find_user timeout", wantKind: "timeout", wantCause: "deadline exceeded",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(tt.handler)
			t.Cleanup(server.Close)

			ctx := logger.WithSagaID(context.Background(), t.Name())
			if tt.timeout > 0 {
				var cancel context.CancelFunc

				ctx, cancel = context.WithTimeout(ctx, tt.timeout)
				defer cancel()
			}

			_, err := keycloak.NewClient(server.URL, "wallet", "identity-service", "s3cr3t-value").FindByUsername(ctx, "zulmira.marker")
			require.Error(t, err)

			lines := logs.With("saga_id", t.Name())
			require.Len(t, lines, 1)
			assert.Equal(t, tt.wantMsg, lines[0]["msg"])
			assert.Equal(t, "keycloak", lines[0]["dependency.name"])
			assert.Equal(t, "find_user", lines[0]["dependency.operation"])
			assert.Equal(t, tt.wantKind, lines[0]["error.kind"])
			assert.Contains(t, lines[0]["error.cause"], tt.wantCause)
			assert.Positive(t, lines[0]["duration"])

			for _, marker := range []string{"Zulmira", "Marker", "marker.example", "zulmira.marker", "s3cr3t-value"} {
				assert.NotContains(t, logs.Text(), marker)
			}
		})
	}
}
