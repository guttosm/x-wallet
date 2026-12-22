package httpapi

import (
	"encoding/base64"
	"errors"
	"strconv"
)

// errInvalidCursor is returned for a cursor that this API did not hand out.
var errInvalidCursor = errors.New("cursor is not valid")

// encodeCursor turns the posting a page ended at into the token the client sends back.
//
// The token is the id in base64url, without padding. It is opaque: the client copies it from
// next_cursor and never builds one, so what it carries can change without breaking anyone.
func encodeCursor(postingID int64) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(postingID, 10)))
}

// decodeCursor reads the posting a cursor points at.
//
// The error is errInvalidCursor unless the token is exactly what encodeCursor gives for a posting.
func decodeCursor(cursor string) (int64, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return 0, errInvalidCursor
	}

	postingID, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil || postingID < 1 {
		return 0, errInvalidCursor
	}

	// One posting has one cursor: +7, 07 and a padded token are refused rather than read as 7
	if encodeCursor(postingID) != cursor {
		return 0, errInvalidCursor
	}

	return postingID, nil
}
