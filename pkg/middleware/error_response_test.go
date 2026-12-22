package middleware_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/middleware"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewErrorResponse(t *testing.T) {
	t.Parallel()

	response := middleware.NewErrorResponse(middleware.CodeInvalidRequest, "Invalid request")

	assert.WithinDuration(t, time.Now(), response.Timestamp, time.Minute)
	assert.Equal(t, time.UTC, response.Timestamp.Location(), "The timestamp does not depend on the time zone of the server")

	encoded, err := json.Marshal(response)
	require.NoError(t, err)

	var body map[string]any
	require.NoError(t, json.Unmarshal(encoded, &body))

	delete(body, "timestamp")
	assert.Equal(t, map[string]any{"code": "invalid_request", "message": "Invalid request"}, body)
}
