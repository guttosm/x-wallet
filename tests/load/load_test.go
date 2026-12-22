//go:build load

// Package load_test drives the transfer saga with k6 and checks how long it takes and that the
// books are sound after the load. Run it alone, with make test-load: a test running at
// the same time would distort what it measures.
package load_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/tests/stack"
	"github.com/stretchr/testify/require"
)

const (
	// k6Image is the k6 the test runs in, pinned so runs stay comparable.
	k6Image = "grafana/k6:1.0.0"

	// startTimeout is how long the stack may take to be ready and seeded, images built included.
	startTimeout = 8 * time.Minute

	// booksTimeout is how long the stack may take to come to rest once the load ended.
	booksTimeout = 2 * time.Minute
)

// accounts are the seeded accounts (README.md) the load moves money between, in a ring: each one
// sends to the next, so every balance stays where it was give or take one transfer.
var accounts = []string{"acc-001", "acc-002", "acc-003"}

// TestTransferSaga starts transfers at a constant rate with k6, which follows each one to its
// final state. It fails if the p95 of that time, the share of completed sagas or the HTTP errors
// break their thresholds, or if the books are not sound once the load ended.
//
// Settings, from the environment: LOAD_RATE (transfers per second, default 20), LOAD_DURATION
// (default 1m) and LOAD_P95_MS (default 5000).
//
//nolint:paralleltest // measures the stack under load, which another test running at the same time would distort
func TestTransferSaga(t *testing.T) {
	rate := intSetting(t, "LOAD_RATE", 20)
	p95 := intSetting(t, "LOAD_P95_MS", 5000)
	duration, err := time.ParseDuration(setting("LOAD_DURATION", "1m"))
	require.NoError(t, err, "LOAD_DURATION must be a duration, e.g. 1m")

	wallet := startStack(t)

	// The APIs check tokens: k6 sends the one of the operator, which lasts longer than the run
	token, err := wallet.Token(t.Context())
	require.NoError(t, err)

	// k6 runs in a container and reads the script and the accounts from one mounted directory
	dir := t.TempDir()

	script, err := os.ReadFile("transfers.js")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "transfers.js"), script, 0o600))

	accountsJSON, err := json.Marshal(accounts)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "accounts.json"), accountsJSON, 0o600))

	args := []string{
		"run", "--rm",
		// Share the transfer container's network namespace: its host port is bound to loopback.
		"--network=container:x-wallet-transfer-service",
		"-v", dir + ":/scripts",
	}

	// On Linux the mounted directory keeps its owner and mode (0700, files 0600): k6 runs as the
	// user who wrote them, to read the script and write the summary. Docker Desktop maps the
	// owner itself, and Windows has no uid (-1)
	if uid := os.Getuid(); uid >= 0 {
		args = append(args, "--user", strconv.Itoa(uid)+":"+strconv.Itoa(os.Getgid()))
	}

	args = append(args,
		"-e", "BASE_URL="+setting("LOAD_BASE_URL", "http://127.0.0.1:8080"),
		"-e", "RATE="+strconv.Itoa(rate),
		"-e", "DURATION="+duration.String(),
		"-e", "P95_MS="+strconv.Itoa(p95),
		"-e", "PER_SOURCE=1",
		"-e", "TOKEN="+token,
		"-e", "SUMMARY_FILE=/scripts/summary.json",
		k6Image, "run", "--quiet", "/scripts/transfers.js",
	)

	command := exec.CommandContext(t.Context(), "docker", args...)

	output, err := command.CombinedOutput()
	t.Logf("k6:\n%s", output)

	// k6 exits with 99 when a threshold is broken
	require.NoError(t, err, "k6 failed or a threshold was broken")

	p95Seen, finished := readSummary(t, filepath.Join(dir, "summary.json"))
	t.Logf("p95 of the saga: %.0f ms over %.0f sagas", p95Seen, finished)

	// k6 followed every saga of the run to its end, so the stack must be at rest with sound books
	ctx, cancel := context.WithTimeout(context.Background(), booksTimeout)
	defer cancel()

	require.NoError(t, wallet.SoundBooks(ctx))
}

// startStack brings the stack up with fraud limits the load does not reach, seeds it, and puts
// the default limits back when the test ends.
func startStack(t *testing.T) *stack.Stack {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()

	wallet, err := stack.New(ctx)
	require.NoError(t, err)

	require.NoError(t, wallet.Up(ctx, stack.NoFraudLimits()))
	require.NoError(t, wallet.Seed(ctx))

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
		defer cancel()

		if err := wallet.Up(ctx, nil); err != nil {
			t.Errorf("Failed to put the default fraud limits back: %v", err)
		}
	})

	return wallet
}

// readSummary reads the p95 and the count of saga_duration from the summary k6 wrote.
func readSummary(t *testing.T, path string) (p95, count float64) {
	t.Helper()

	data, err := os.ReadFile(path)
	require.NoError(t, err, "k6 did not write its summary")

	var summary struct {
		Metrics map[string]struct {
			Values map[string]float64 `json:"values"`
		} `json:"metrics"`
	}
	require.NoError(t, json.Unmarshal(data, &summary))

	duration, ok := summary.Metrics["saga_duration"]
	require.True(t, ok, "No saga finished")

	return duration.Values["p(95)"], duration.Values["count"]
}

func setting(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}

	return fallback
}

func intSetting(t *testing.T, name string, fallback int) int {
	t.Helper()

	n, err := strconv.Atoi(setting(name, strconv.Itoa(fallback)))
	require.NoError(t, err, fmt.Sprintf("%s must be a whole number", name))
	require.Positive(t, n, "%s must be positive", name)

	return n
}
