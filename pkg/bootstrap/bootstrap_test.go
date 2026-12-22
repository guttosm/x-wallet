package bootstrap_test

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errStart = errors.New("database is unreachable")

// listenOn takes a port on every interface, as the server does, and holds it until the test ends.
func listenOn(t *testing.T) (port string, release func()) {
	t.Helper()

	listener, err := net.Listen("tcp", ":0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	_, port, err = net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)

	return port, func() { _ = listener.Close() }
}

func TestRun_Failures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// startErr is what the start function fails with, if it does
		startErr error
		// withoutCleanup leaves the service without a cleanup function
		withoutCleanup bool
		wantErr        string
		wantCleanups   int32
	}{
		{
			// Nothing started, so there is nothing to release here: the start function did it
			name:         "the service does not start",
			startErr:     errStart,
			wantErr:      "failed to start: database is unreachable",
			wantCleanups: 0,
		},
		{
			// The resources were opened before the server tried to listen, so they are released
			name:         "the port is already in use",
			wantErr:      "failed to listen on port",
			wantCleanups: 1,
		},
		{
			name:           "the port is already in use and there is nothing to clean up",
			withoutCleanup: true,
			wantErr:        "failed to listen on port",
			wantCleanups:   0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			port, _ := listenOn(t)

			var cleanups atomic.Int32

			start := func(context.Context) (*bootstrap.App, error) {
				if tt.startErr != nil {
					return nil, tt.startErr
				}

				app := &bootstrap.App{Handler: http.NewServeMux(), Port: port}
				if !tt.withoutCleanup {
					app.Cleanup = func() { cleanups.Add(1) }
				}

				return app, nil
			}

			err := bootstrap.Run(context.Background(), start)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
			assert.Equal(t, tt.wantCleanups, cleanups.Load())

			if tt.startErr != nil {
				assert.ErrorIs(t, err, tt.startErr, "The cause is kept for the caller")
			}
		})
	}
}

func TestRun_ServesUntilTheContextIsCancelled(t *testing.T) {
	t.Parallel()

	// The port is free again once the listener that found it is closed
	port, release := listenOn(t)
	release()

	router := http.NewServeMux()
	router.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		cleanups atomic.Int32
		startCtx context.Context
	)

	result := make(chan error, 1)

	go func() {
		result <- bootstrap.Run(ctx, func(ctx context.Context) (*bootstrap.App, error) {
			startCtx = ctx

			return &bootstrap.App{Handler: router, Port: port, Cleanup: func() { cleanups.Add(1) }}, nil
		})
	}()

	url := "http://127.0.0.1:" + port + "/health"

	require.Eventually(t, func() bool {
		resp, err := http.Get(url)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 10*time.Second, 20*time.Millisecond)

	assert.Zero(t, cleanups.Load(), "Nothing is released while the service runs")

	// Simulate the shutdown signal
	cancel()

	select {
	case err := <-result:
		assert.NoError(t, err, "A graceful shutdown is not an error")
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not return after the context was cancelled")
	}

	assert.Equal(t, int32(1), cleanups.Load(), "The resources are released once the server stopped")
	assert.ErrorIs(t, startCtx.Err(), context.Canceled, "The start function receives the context that stops the service")

	_, err := http.Get(url)
	assert.Error(t, err, "Expected the server to refuse connections after shutdown")
}

//nolint:paralleltest // Main installs the default logger of the process
func TestMain_ReturnsTheExitCodeOfAServiceThatDoesNotStart(t *testing.T) {
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	code := bootstrap.Main("test-service", func(context.Context) (*bootstrap.App, error) {
		return nil, errStart
	})

	assert.Equal(t, 1, code)
}

func TestResources(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		opened []string
		closes int
		want   []string
	}{
		{name: "nothing was opened", opened: nil, closes: 1, want: nil},
		{
			name:   "the last one opened is released first",
			opened: []string{"database", "publisher", "subscriber", "relay", "consumer"},
			closes: 1,
			want:   []string{"consumer", "relay", "subscriber", "publisher", "database"},
		},
		{
			name:   "closing again releases nothing twice",
			opened: []string{"database", "publisher"},
			closes: 2,
			want:   []string{"publisher", "database"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				resources bootstrap.Resources
				released  []string
			)

			for _, name := range tt.opened {
				resources.Add(func() { released = append(released, name) })
			}

			for range tt.closes {
				resources.Close()
			}

			assert.Equal(t, tt.want, released)
		})
	}
}

func TestEvery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		interval time.Duration
		fail     bool
		wantRuns bool
	}{
		{name: "runs every interval", interval: 5 * time.Millisecond, wantRuns: true},
		{name: "keeps running after a failure", interval: 5 * time.Millisecond, fail: true, wantRuns: true},
		{name: "an interval of zero does not start it", interval: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var runs atomic.Int64

			stop := bootstrap.Every("test", tt.interval, time.Second, func(context.Context) error {
				runs.Add(1)

				if tt.fail {
					return errors.New("boom")
				}

				return nil
			})

			if tt.wantRuns {
				require.Eventually(t, func() bool { return runs.Load() >= 3 }, 5*time.Second, 5*time.Millisecond)
			} else {
				time.Sleep(20 * time.Millisecond)
				assert.Zero(t, runs.Load())
			}

			stop()

			stopped := runs.Load()
			time.Sleep(20 * time.Millisecond)
			assert.Equal(t, stopped, runs.Load(), "Nothing runs once stopped")
		})
	}
}
