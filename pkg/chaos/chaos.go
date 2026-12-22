// Package chaos makes a dependency slow or unreliable on purpose, so the chaos tests can watch
// the sagas cope with it: the retries, the backoff, the timeouts and the dead letters.
// Every fault is off unless its setting turns it on.
package chaos

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"
)

// ErrInjected is the failure a fault produces. It is a temporary error: the retry policy tries the
// work again, as it would after a dependency that failed for a moment.
var ErrInjected = errors.New("injected fault")

// ErrInvalidRate is returned for a rate that is not a number between 0 and 1.
var ErrInvalidRate = errors.New("invalid rate")

// Faults describes how a piece of work misbehaves.
type Faults struct {
	// How long each call waits before it runs. Zero adds nothing.
	Latency time.Duration
	// The share of calls that fail with ErrInjected, from 0 (none) to 1 (every one).
	ErrorRate float64

	// chance returns a number in [0, 1). Nil is a random source.
	chance func() float64
}

// Enabled reports whether any fault is on.
//
// It returns true if calls are delayed or can fail.
func (f Faults) Enabled() bool {
	return f.Latency > 0 || f.ErrorRate > 0
}

// Inject applies the faults to one call.
//
// Waits for the latency first, as a slow dependency does, then decides whether the call fails.
//
// The error is ErrInjected for a call that must fail, the error of ctx if it ended during the wait,
// or nil.
func (f Faults) Inject(ctx context.Context) error {
	if f.Latency > 0 {
		timer := time.NewTimer(f.Latency)
		defer timer.Stop()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}

	if f.ErrorRate <= 0 {
		return nil
	}

	chance := f.chance
	if chance == nil {
		chance = rand.Float64
	}

	if chance() < f.ErrorRate {
		return fmt.Errorf("%w (rate %.2f)", ErrInjected, f.ErrorRate)
	}

	return nil
}

// WithChance returns the faults with a fixed source of chance, for tests.
//
// It returns a copy of f that decides with chance.
func (f Faults) WithChance(chance func() float64) Faults {
	f.chance = chance
	return f
}

// ParseRate reads a rate setting.
//
//   - value: its value, from 0 to 1. Blank is 0.
//
// The error is ErrInvalidRate, naming the setting, if the value is not a number from 0 to 1.
func ParseRate(name, value string) (float64, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, nil
	}

	rate, err := strconv.ParseFloat(value, 64)
	if err != nil || rate < 0 || rate > 1 {
		return 0, fmt.Errorf("%s: %w: %q (use a number from 0 to 1, e.g. 0.2 for one call in five)", name, ErrInvalidRate, value)
	}

	return rate, nil
}
