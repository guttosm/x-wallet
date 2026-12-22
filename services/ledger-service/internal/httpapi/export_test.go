package httpapi

// Exposes the cursor of the statement to the external test package.
var (
	EncodeCursor     = encodeCursor
	DecodeCursor     = decodeCursor
	ErrInvalidCursor = errInvalidCursor
)
