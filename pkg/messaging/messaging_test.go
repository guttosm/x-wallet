package messaging_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPublishError_DescribesTheFirstFailure(t *testing.T) {
	t.Parallel()

	err := &messaging.PublishError{Failed: map[int]error{
		4: errors.New("message too large"),
		1: errors.New("unknown topic"),
	}}

	assert.Equal(t, "2 message(s) not published, the first one at position 1: unknown topic", err.Error())
}

func TestPublishError_ExposesTheCauses(t *testing.T) {
	t.Parallel()

	errUnknownTopic := errors.New("unknown topic")
	errTooLarge := errors.New("message too large")

	err := fmt.Errorf("failed to publish: %w", &messaging.PublishError{Failed: map[int]error{
		4: errTooLarge,
		1: errUnknownTopic,
	}})

	assert.ErrorIs(t, err, errUnknownTopic)
	assert.ErrorIs(t, err, errTooLarge)

	var publishErr *messaging.PublishError
	require.ErrorAs(t, err, &publishErr)
	assert.Equal(t, []error{errUnknownTopic, errTooLarge}, publishErr.Unwrap())
}
