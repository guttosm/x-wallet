package messaging_test

import (
	"testing"

	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/stretchr/testify/assert"
)

func TestDeadLetterTopic(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "wallet.transfer.events.dlq", messaging.DeadLetterTopic("wallet.transfer.events"))
}

func TestWithDeadLetterTopics(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		topics []string
		want   []string
	}{
		{name: "no topic", topics: nil, want: []string{}},
		{
			name:   "one topic",
			topics: []string{"wallet.fraud.events"},
			want:   []string{"wallet.fraud.events", "wallet.fraud.events.dlq"},
		},
		{
			name:   "several topics keep their order",
			topics: []string{"wallet.fraud.events", "wallet.ledger.events"},
			want: []string{
				"wallet.fraud.events", "wallet.ledger.events",
				"wallet.fraud.events.dlq", "wallet.ledger.events.dlq",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, messaging.WithDeadLetterTopics(tt.topics...))
		})
	}
}
