package seed_test

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/stretchr/testify/assert"
)

//nolint:paralleltest // captures the default logger of the process
func TestRun_LogsNoAccountAndNoAmount(t *testing.T) {
	// Before the capture: the lines of the migrations are not of the seed
	env := newSeedEnv(t)

	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	var logs bytes.Buffer
	slog.SetDefault(logger.New(&logs, "test-service"))

	env.run(t)

	assert.Equal(t, len(seededAccounts), strings.Count(logs.String(), `"msg":"Account seeded"`))
	assert.Equal(t, seededDeposits, strings.Count(logs.String(), `"deposited":true`))

	for _, account := range seededAccounts {
		assert.NotContains(t, logs.String(), account.id)
	}

	assert.NotContains(t, logs.String(), "balance")
}
