package outbox

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestWaker(t *testing.T) {
	t.Parallel()

	w := &waker{relays: map[chan struct{}]struct{}{}}

	first, removeFirst := w.listen()
	second, removeSecond := w.listen()
	defer removeSecond()

	// Signals nobody reads do not pile up, and do not block whoever commits
	for range 3 {
		w.wake()
	}

	assert.Len(t, first, 1)
	assert.Len(t, second, 1)

	<-first
	<-second
	removeFirst()
	w.wake()

	assert.Empty(t, first, "A relay that stopped is not signalled")
	assert.Len(t, second, 1)
}
