package middleware

import "time"

// ErrorResponse represents a standardized error response shared by every service.
type ErrorResponse struct {
	// What went wrong, for a program. It does not change.
	Code Code `json:"code"`
	// What went wrong, for a person. For an error the client can fix, it says what to fix.
	Message string `json:"message"`
	// The time when the error occurred, in UTC, useful for debugging and logging.
	Timestamp time.Time `json:"timestamp"`
}

// NewErrorResponse creates a new instance of ErrorResponse.
func NewErrorResponse(code Code, message string) *ErrorResponse {
	return &ErrorResponse{Code: code, Message: message, Timestamp: time.Now().UTC()}
}
