// Package live tells the open streams of the API that a transfer changed, through
// PostgreSQL LISTEN/NOTIFY: the notification is sent in the transaction that changes the
// transfer, so it is delivered when, and only if, the change is committed, to every replica.
package live

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Channel is the PostgreSQL channel of the changes of transfers; the payload is the transfer id.
const Channel = "transfer_changed"

// reconnectDelay is how long the hub waits before it listens again after losing its connection.
const reconnectDelay = time.Second

// Notify announces, in a transaction, that a transfer changed. PostgreSQL delivers it on commit.
func Notify(ctx context.Context, tx pgx.Tx, transferID string) error {
	_, err := tx.Exec(ctx, "SELECT pg_notify($1, $2)", Channel, transferID)
	return err
}

// Hub listens to the changes of transfers on one connection and wakes the streams that follow them.
type Hub struct {
	pool *pgxpool.Pool

	mu          sync.Mutex
	subscribers map[string]map[chan struct{}]struct{}
	closed      bool
}

// NewHub creates a new instance of Hub. It listens once started.
func NewHub(pool *pgxpool.Pool) *Hub {
	return &Hub{pool: pool, subscribers: map[string]map[chan struct{}]struct{}{}}
}

// Subscribe follows the changes of a transfer.
//
// The returned channel receives a value when the transfer may have changed; several changes may
// come as one. It is closed when the hub stops. The returned function ends the subscription. It
// must be called.
func (h *Hub) Subscribe(transferID string) (<-chan struct{}, func()) {
	changes := make(chan struct{}, 1)

	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		close(changes)
		return changes, func() {}
	}

	if h.subscribers[transferID] == nil {
		h.subscribers[transferID] = map[chan struct{}]struct{}{}
	}

	h.subscribers[transferID][changes] = struct{}{}

	return changes, func() {
		h.mu.Lock()
		defer h.mu.Unlock()

		if _, ok := h.subscribers[transferID][changes]; !ok {
			return
		}

		delete(h.subscribers[transferID], changes)
		if len(h.subscribers[transferID]) == 0 {
			delete(h.subscribers, transferID)
		}

		close(changes)
	}
}

// Start listens until the returned function is called. A lost connection is opened again, and
// every stream is woken then, since a change may have been missed meanwhile.
//
// The returned function stops listening and closes every subscription.
func (h *Hub) Start() func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)

		for ctx.Err() == nil {
			start := time.Now()

			err := h.listen(ctx)
			if ctx.Err() != nil {
				return
			}

			// The duration is how long the hub had been listening
			logger.DependencyFailure(ctx, logger.DependencyCall{
				Name: "database", Operation: "listen_transfers", Duration: time.Since(start), Err: err,
			})
			h.wakeAll()

			select {
			case <-ctx.Done():
				return
			case <-time.After(reconnectDelay):
			}
		}
	}()

	return func() {
		cancel()
		<-done
		h.stop()
	}
}

func (h *Hub) listen(ctx context.Context) error {
	conn, err := h.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	// The connection is closed rather than returned: it is still LISTENing
	defer func() { _ = conn.Conn().Close(context.Background()); conn.Release() }()

	if _, err := conn.Exec(ctx, "LISTEN "+Channel); err != nil {
		return err
	}

	for {
		notification, err := conn.Conn().WaitForNotification(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}

			return err
		}

		h.wake(notification.Payload)
	}
}

func (h *Hub) wake(transferID string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for changes := range h.subscribers[transferID] {
		signal(changes)
	}
}

func (h *Hub) wakeAll() {
	h.mu.Lock()
	defer h.mu.Unlock()

	for _, subscribers := range h.subscribers {
		for changes := range subscribers {
			signal(changes)
		}
	}
}

func (h *Hub) stop() {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.closed = true

	for transferID, subscribers := range h.subscribers {
		for changes := range subscribers {
			close(changes)
		}

		delete(h.subscribers, transferID)
	}
}

// signal wakes a stream without waiting: one pending wake is enough, it reads the transfer anew.
func signal(changes chan struct{}) {
	select {
	case changes <- struct{}{}:
	default:
	}
}
