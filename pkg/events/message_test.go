package events_test

import (
	"testing"

	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/stretchr/testify/assert"
)

func TestTopic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		context  string
		expected string
	}{
		{name: "transfer context", context: "transfer", expected: "wallet.transfer.events"},
		{name: "account context", context: "account", expected: "wallet.account.events"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.expected, events.Topic(tt.context))
		})
	}
}
