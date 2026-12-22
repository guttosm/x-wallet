// Package retry makes message handlers resilient: it tries again when a failure is temporary,
// and moves a message to a dead-letter topic when trying again cannot help.
package retry

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/guttosm/x-wallet/pkg/events"
)

// ErrInvalidPolicy is returned when a Policy cannot be used.
var ErrInvalidPolicy = errors.New("invalid retry policy")

// permanentError marks an error that trying again cannot fix.
type permanentError struct {
	err error
}

func (e *permanentError) Error() string { return e.err.Error() }

func (e *permanentError) Unwrap() error { return e.err }

// Permanent marks an error as one that trying again cannot fix.
//
//   - Handlers use it for failures caused by the message itself, such as an unknown account or an
//     amount that is not positive. The message goes straight to the dead-letter topic.
//   - Any other error is considered temporary until the attempts run out.
//   - err: the error to mark. It is returned unchanged for errors.Is and errors.As.
//
// It returns nil if err is nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}

	return &permanentError{err: err}
}

// IsPermanent reports whether trying again cannot fix the error.
//
//   - True for errors marked with Permanent.
//   - True for a message that is not a valid event, or whose payload is not the one its type
//     declares: it will not become valid by itself.
//
// It returns true if the error is permanent.
func IsPermanent(err error) bool {
	var permanent *permanentError

	return errors.As(err, &permanent) ||
		errors.Is(err, events.ErrInvalidEnvelope) ||
		errors.Is(err, events.ErrPayloadMismatch)
}

// Policy defines how a failing message is retried.
type Policy struct {
	// How many times the handler runs for a message, the first one included. When the last attempt
	// fails the message is dead-lettered.
	MaxAttempts int
	// The wait before the second attempt.
	InitialBackoff time.Duration
	// The longest wait between two attempts.
	MaxBackoff time.Duration
	// How much the wait grows after each attempt. 2 doubles it.
	Multiplier float64
}

// DefaultPolicy returns the policy services use unless they have a reason not to.
//
// Five attempts, waiting about 0.5 s, 1 s, 2 s and 4 s between them: at most 7.5 s per message. A
// message is retried inside the handler call, while the consumer group cannot rebalance, so the
// total must stay well below the rebalance timeout of the group.
func DefaultPolicy() Policy {
	return Policy{
		MaxAttempts:    5,
		InitialBackoff: 500 * time.Millisecond,
		MaxBackoff:     10 * time.Second,
		Multiplier:     2,
	}
}

// Delay returns how long to wait after a failed attempt.
//
//   - Grows exponentially from InitialBackoff, up to MaxBackoff.
//   - Applies jitter: the result is random between half of the wait and all of it, so replicas that
//     failed together, on the same outage, do not retry together.
func (p Policy) Delay(attempt int) time.Duration {
	exponent := float64(max(attempt, 1) - 1)
	wait := math.Min(float64(p.InitialBackoff)*math.Pow(p.Multiplier, exponent), float64(p.MaxBackoff))

	half := wait / 2

	// Jitter only spreads retries in time, it does not need an unpredictable source
	return time.Duration(half + rand.Float64()*half) //nolint:gosec // G404: not used for security
}

// validate checks that the policy can be used.
func (p Policy) validate() error {
	switch {
	case p.MaxAttempts < 1:
		return fmt.Errorf("%w: max attempts must be 1 or greater", ErrInvalidPolicy)
	case p.InitialBackoff <= 0:
		return fmt.Errorf("%w: initial backoff must be positive", ErrInvalidPolicy)
	case p.MaxBackoff < p.InitialBackoff:
		return fmt.Errorf("%w: max backoff must not be shorter than the initial backoff", ErrInvalidPolicy)
	case p.Multiplier < 1:
		return fmt.Errorf("%w: multiplier must be 1 or greater", ErrInvalidPolicy)
	}

	return nil
}
