package server_test

import (
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/guttosm/x-wallet/pkg/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHealthcheckRequested(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
		want bool
	}{
		{name: "healthcheck argument", args: []string{"./service", "healthcheck"}, want: true},
		{name: "no arguments", args: []string{"./service"}, want: false},
		{name: "no command line", args: nil, want: false},
		{name: "another argument", args: []string{"./service", "serve"}, want: false},
		{name: "healthcheck is not the first argument", args: []string{"./service", "--verbose", "healthcheck"}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, server.HealthcheckRequested(tt.args))
		})
	}
}

// serveOn runs a handler on a local port and returns the port.
func serveOn(t *testing.T, handler http.Handler) string {
	t.Helper()

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	require.NoError(t, err)

	return port
}

func TestHealthcheck(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// status is what the service answers to the probe
		status       int
		expectedCode int
		// expectedErr is what the error must say. There must be no error when it is empty.
		expectedErr string
	}{
		{name: "ready", status: http.StatusOK, expectedCode: 0},
		{name: "not ready", status: http.StatusServiceUnavailable, expectedCode: 1, expectedErr: "503"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var path string
			port := serveOn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				path = r.URL.Path
				w.WriteHeader(tt.status)
			}))

			code, err := server.Healthcheck(port)

			if tt.expectedErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.expectedErr)
			}
			assert.Equal(t, tt.expectedCode, code)
			assert.Equal(t, "/readyz", path, "The readiness probe is checked, not only the liveness one")
		})
	}
}

func TestHealthcheck_NothingListening(t *testing.T) {
	t.Parallel()

	// A port that was open and is now closed
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	require.NoError(t, listener.Close())

	code, err := server.Healthcheck(port)

	assert.Error(t, err)
	assert.Equal(t, 1, code)
}
