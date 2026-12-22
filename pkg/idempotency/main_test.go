package idempotency_test

import (
	"testing"

	"github.com/gin-gonic/gin"
)

// TestMain sets the Gin mode once for the package: it is process-wide, and the tests run in parallel.
func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)

	m.Run()
}
