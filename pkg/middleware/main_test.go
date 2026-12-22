package middleware_test

import (
	"testing"

	"github.com/gin-gonic/gin"
)

// TestMain sets the mode of gin once, before any test runs: it is global, and the tests run in parallel.
func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)

	m.Run()
}
