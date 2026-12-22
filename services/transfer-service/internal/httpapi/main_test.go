package httpapi_test

import (
	"testing"

	"github.com/gin-gonic/gin"
)

// The mode of gin belongs to the whole process, so it is set once, before the parallel tests start.
func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)
	m.Run()
}
