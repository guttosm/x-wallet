package outbox

import "sync"

// waker tells the relays of the process that an event was committed, so they publish it at once
// instead of on their next poll.
//
// The service that stores an event is the one that runs the relay, so a signal inside the process is
// enough: it costs the database nothing. The poll stays for everything a signal cannot tell, such
// as the events of a replica that died before it published them.
type waker struct {
	mu     sync.Mutex
	relays map[chan struct{}]struct{}
}

// committed is the waker every relay of the process listens to.
var committed = &waker{relays: map[chan struct{}]struct{}{}}

// listen adds a relay. The returned function removes it, and must be called.
func (w *waker) listen() (<-chan struct{}, func()) {
	// Room for one signal: a relay that is busy finds it when it is done, and one is enough, since
	// it then reads everything that is pending
	signals := make(chan struct{}, 1)

	w.mu.Lock()
	defer w.mu.Unlock()

	w.relays[signals] = struct{}{}

	return signals, func() {
		w.mu.Lock()
		defer w.mu.Unlock()

		delete(w.relays, signals)
	}
}

// wake signals every relay and never waits for one.
func (w *waker) wake() {
	w.mu.Lock()
	defer w.mu.Unlock()

	for signals := range w.relays {
		select {
		case signals <- struct{}{}:
		default:
		}
	}
}
