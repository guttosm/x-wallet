package server_test

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// freePort asks the OS for a port that is currently free.
func freePort(t *testing.T) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = listener.Close() }()

	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	return port
}

// serve runs server.Run in the background and returns the channel its result arrives on.
func serve(ctx context.Context, router http.Handler, port string) <-chan error {
	result := make(chan error, 1)

	go func() { result <- server.Run(ctx, router, port) }()

	return result
}

// waitFor returns what server.Run returned, and fails the test if it is still running.
func waitFor(t *testing.T, result <-chan error) error {
	t.Helper()

	select {
	case err := <-result:
		return err
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not return")
		return nil
	}
}

func TestRun_ServesUntilTheContextIsCancelled(t *testing.T) {
	t.Parallel()

	router := http.NewServeMux()
	router.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	port := freePort(t)
	url := "http://127.0.0.1:" + port + "/health"

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	result := serve(ctx, router, port)

	require.Eventually(t, func() bool {
		resp, err := http.Get(url)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 10*time.Second, 20*time.Millisecond)

	select {
	case err := <-result:
		t.Fatalf("Run returned while the server was meant to be serving: %v", err)
	default:
	}

	// Simulate the shutdown signal
	cancel()

	assert.NoError(t, waitFor(t, result), "A graceful shutdown is not an error")

	_, err := http.Get(url)
	assert.Error(t, err, "Expected the server to refuse connections after shutdown")
}

// A server that cannot listen must say so to its caller, which still has resources to release.
// Ending the process here would skip that.
func TestRun_ReportsAPortThatIsAlreadyInUse(t *testing.T) {
	t.Parallel()

	// Listening on every interface, as the server does, so the port is really taken
	listener, err := net.Listen("tcp", ":0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)

	err = waitFor(t, serve(context.Background(), http.NewServeMux(), port))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to listen on port "+port)

	var opErr *net.OpError
	assert.ErrorAs(t, err, &opErr, "The cause is kept for the caller")
}

// The requests being answered when the signal comes are not cut.
func TestRun_LetsARequestInFlightEnd(t *testing.T) {
	t.Parallel()

	received := make(chan struct{})
	release := make(chan struct{})

	router := http.NewServeMux()
	router.HandleFunc("/slow", func(w http.ResponseWriter, _ *http.Request) {
		close(received)
		<-release
		w.WriteHeader(http.StatusNoContent)
	})

	port := freePort(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	result := serve(ctx, router, port)

	// The listener is open before Run serves, so the request waits for it instead of being refused
	status := make(chan int, 1)

	go func() {
		for {
			resp, err := http.Get("http://127.0.0.1:" + port + "/slow")
			if err != nil {
				time.Sleep(20 * time.Millisecond)
				continue
			}

			_ = resp.Body.Close()
			status <- resp.StatusCode

			return
		}
	}()

	select {
	case <-received:
	case <-time.After(10 * time.Second):
		t.Fatal("The request never reached the server")
	}

	cancel()

	select {
	case err := <-result:
		t.Fatalf("Run returned with a request in flight: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	close(release)

	assert.NoError(t, waitFor(t, result))
	assert.Equal(t, http.StatusNoContent, <-status)
}
