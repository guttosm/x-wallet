package entity

import (
	"fmt"
	"time"
)

// Reach brings the transfer to the state that an event says it is in, even when the events
// that should have come before it have not been seen.
//
// The events of a transfer come from two services, through two topics, and Kafka orders the
// messages of a topic but not across topics. The ledger can report AccountDebited before the
// FraudApproved of the fraud-service reaches this service. An event that is only possible because
// earlier steps happened is proof that they did, so the transfer goes through them.
//
//   - If the transfer is already in the target state, or past it, the event is old news: nothing
//     changes and the result is false. This is also how a late FraudApproved is handled.
//   - If the target is ahead, the transfer moves there through the states in between, each one
//     recorded in the timeline, and the result is true. A state that needs a reason cannot be
//     passed through, since there is no reason to give for it.
//   - The reason belongs to the target alone: the states passed through are recorded without one.
//   - If the target cannot be reached from where the transfer is, such as a debit for a transfer
//     that was rejected, the events contradict each other and the result is an error.
//   - On an error the transfer is left as it was.
//
// It returns true if the transfer changed. The error is ErrInvalidTransition if the event does not
// fit the transfer.
func (t *Transfer) Reach(target TransferStatus, reason string, now time.Time) (bool, error) {
	if !target.IsValid() {
		return false, fmt.Errorf("%w: unknown state %q", ErrInvalidTransition, target)
	}

	if t.Status == target || reaches(target, t.Status) {
		return false, nil
	}

	path := shortestPath(t.Status, target)
	if path == nil {
		return false, fmt.Errorf("%w: %s cannot reach %s", ErrInvalidTransition, t.Status, target)
	}

	if target.requiresReason() && reason == "" {
		return false, fmt.Errorf("%w: moving to %s needs a reason", ErrInvalidTransition, target)
	}

	// Checked before anything moves, so a refusal leaves the transfer as it was
	for _, step := range path[:len(path)-1] {
		if step.requiresReason() {
			return false, fmt.Errorf("%w: %s cannot reach %s without passing through %s, which needs a reason",
				ErrInvalidTransition, t.Status, target, step)
		}
	}

	for _, step := range path {
		if err := t.TransitionTo(step, reason, now); err != nil {
			return false, err
		}
	}

	return true, nil
}

// reaches reports whether a transfer in the state from can get to the state to, in one move or more.
func reaches(from, to TransferStatus) bool {
	return shortestPath(from, to) != nil
}

// shortestPath returns the states a transfer goes through to get from one state to another,
// ending with the target, or nil if it cannot.
func shortestPath(from, to TransferStatus) []TransferStatus {
	previous := map[TransferStatus]TransferStatus{}
	queue := []TransferStatus{from}
	seen := map[TransferStatus]bool{from: true}

	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]

		for _, next := range allowedTransitions[current] {
			if seen[next] {
				continue
			}

			seen[next] = true
			previous[next] = current

			if next == to {
				path := []TransferStatus{to}
				for step := current; step != from; step = previous[step] {
					path = append([]TransferStatus{step}, path...)
				}

				return path
			}

			queue = append(queue, next)
		}
	}

	return nil
}
