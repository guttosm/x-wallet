package middleware

import (
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/logger"
)

// CorrelationIDHeader is the HTTP header that carries the correlation ID of a request.
const CorrelationIDHeader = "X-Correlation-ID"

// correlationIDLength is the size of a UUID in its usual form, the only one accepted: the parser also
// takes others, such as one in braces.
const correlationIDLength = 36

// CorrelationID is a middleware that gives every request a correlation ID.
//
//   - Reuses the X-Correlation-ID header sent by the client, when it is a UUID.
//   - Generates a new UUID otherwise. The ID is in every log line and event of the flow, so any other
//     text could carry the data of a customer there.
//   - Stores the ID in the request context, so logs and published events carry it.
//   - Echoes the ID in the X-Correlation-ID response header.
func CorrelationID() gin.HandlerFunc {
	return func(c *gin.Context) {
		id := c.GetHeader(CorrelationIDHeader)
		if len(id) != correlationIDLength || uuid.Validate(id) != nil {
			id = uuid.NewString()
		}

		c.Request = c.Request.WithContext(logger.WithCorrelationID(c.Request.Context(), id))
		c.Header(CorrelationIDHeader, id)

		c.Next()
	}
}
