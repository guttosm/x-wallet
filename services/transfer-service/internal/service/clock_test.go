package service_test

import (
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
	"github.com/stretchr/testify/assert"
)

// The clock gives the time as the database stores it: in UTC, and no finer than a microsecond.
func TestNow_IsUTCInMicroseconds(t *testing.T) {
	t.Parallel()

	before := time.Now()
	got := service.Now()

	assert.Equal(t, time.UTC, got.Location())
	assert.Equal(t, got.Truncate(time.Microsecond), got, "PostgreSQL keeps microseconds")
	assert.WithinDuration(t, before, got, time.Minute)
}
