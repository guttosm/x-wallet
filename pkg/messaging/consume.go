package messaging

import (
	"context"
	"log/slog"
	"time"
)

// Consume runs a subscriber in the background, and keeps it running.
//
//   - A subscriber stops with an error when its handler fails, for example when a message could not
//     be dead-lettered because the broker was down. The message was not committed, so starting the
//     subscriber again delivers it again. That is what this does, after a pause so that a failure
//     that lasts does not become a busy loop.
//   - The failure is logged each time.
//
// The returned function stops the subscriber and waits for it to end. It does not close the
// subscriber.
func Consume(subscriber Subscriber, handler Handler, restartDelay time.Duration) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)

		for {
			err := subscriber.Subscribe(ctx, handler)
			if ctx.Err() != nil || err == nil {
				return
			}

			slog.ErrorContext(ctx, "Consumer stopped, starting it again", "error", err, "restart_in", restartDelay)

			select {
			case <-ctx.Done():
				return
			case <-time.After(restartDelay):
			}
		}
	}()

	return func() {
		cancel()
		<-done
	}
}
