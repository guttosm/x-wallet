package bootstrap

import (
	"context"
	"log/slog"
	"time"
)

// Every runs a job at a fixed interval in the background, such as checking the deadlines of the sagas.
//
//   - Runs at once, then every interval.
//   - interval: how often it runs. Zero or less does not start it.
//   - job: the job. An error is logged, and the next run tries again.
//
// The returned function stops the job and waits for the run in progress to end.
func Every(name string, interval, timeout time.Duration, job func(context.Context) error) (stop func()) {
	if interval <= 0 {
		slog.Info("Job off", "job", name)
		return func() {}
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			runCtx, cancelRun := context.WithTimeout(ctx, timeout)
			err := job(runCtx)
			cancelRun()

			if err != nil && ctx.Err() == nil {
				slog.ErrorContext(ctx, "Job failed", "job", name, "error", err)
			}

			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()

	return func() {
		cancel()
		<-done
	}
}
