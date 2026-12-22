package httpapi_test

import (
	"math"
	"strconv"
	"testing"

	"github.com/guttosm/x-wallet/services/ledger-service/internal/httpapi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCursor_RoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		postingID int64
		want      string
	}{
		{name: "the first posting", postingID: 1, want: "MQ"},
		{name: "a posting", postingID: 42, want: "NDI"},
		{name: "a posting whose token would need padding", postingID: 1234, want: "MTIzNA"},
		{name: "the last posting a BIGSERIAL can give", postingID: math.MaxInt64, want: "OTIyMzM3MjAzNjg1NDc3NTgwNw"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cursor := httpapi.EncodeCursor(tt.postingID)

			assert.Equal(t, tt.want, cursor)
			assert.NotEqual(t, strconv.FormatInt(tt.postingID, 10), cursor, "The cursor is a token, not the id")
			assert.NotContains(t, cursor, "=", "Nothing in it needs escaping in a query")

			postingID, err := httpapi.DecodeCursor(cursor)

			require.NoError(t, err)
			assert.Equal(t, tt.postingID, postingID)
		})
	}
}

func TestCursor_DecodeRefusesWhatWasNotHandedOut(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		cursor string
	}{
		{name: "empty", cursor: ""},
		{name: "a bare posting id", cursor: "42"},
		{name: "not base64url", cursor: "***"},
		{name: "the standard base64 alphabet", cursor: "N+/3"},
		{name: "a padded token", cursor: "MQ=="},
		{name: "text that is not a number", cursor: "bm90LWEtbnVtYmVy"}, // not-a-number
		{name: "posting zero", cursor: "MA"},                            // 0
		{name: "a negative posting", cursor: "LTE"},                     // -1
		{name: "a number with a sign", cursor: "Kzc"},                   // +7
		{name: "a number with a leading zero", cursor: "MDc"},           // 07
		{name: "a number with decimals", cursor: "MS41"},                // 1.5
		{name: "a number followed by a space", cursor: "NyA"},           // "7 "
		{name: "a posting beyond a BIGSERIAL", cursor: "OTIyMzM3MjAzNjg1NDc3NTgwOA"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			postingID, err := httpapi.DecodeCursor(tt.cursor)

			require.ErrorIs(t, err, httpapi.ErrInvalidCursor)
			assert.Zero(t, postingID)
		})
	}
}
