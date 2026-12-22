package entity_test

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The property below is checked against generated runs of events instead of hand-picked ones.
// The seed is fixed, so every run generates the same events, and a failure names its round.
const (
	propertySeed   = 20261204
	propertyRounds = 1000
	propertyEvents = 12
)

// requireSoundTimeline checks what must be true of a transfer whatever happened to it: its
// timeline starts at its creation and goes on by the moves of the saga alone, a step says why
// only when it is a failure, and the transfer agrees with the last step of its timeline.
func requireSoundTimeline(t *testing.T, transfer *entity.Transfer, round int) {
	t.Helper()

	require.NotEmpty(t, transfer.Transitions, "round %d", round)
	require.Equal(t, entity.Transition{To: entity.TransferRequested, At: transfer.CreatedAt}, transfer.Transitions[0],
		"round %d: the timeline starts with the creation", round)

	failureReason := ""

	for i, transition := range transfer.Transitions[1:] {
		previous := transfer.Transitions[i]

		move, inTheSaga := moveOfTheSaga(transition.From, transition.To)

		require.True(t, inTheSaga, "round %d: %s -> %s is not a move of the saga", round, transition.From, transition.To)
		require.Equal(t, previous.To, transition.From, "round %d: each step starts where the last one ended", round)
		require.Equal(t, move.needsReason, transition.Reason != "",
			"round %d: %s -> %s with the reason %q", round, transition.From, transition.To, transition.Reason)
		require.False(t, transition.At.Before(previous.At), "round %d: the timeline does not go back in time", round)

		if move.needsReason {
			failureReason = transition.Reason
		}
	}

	last := transfer.Transitions[len(transfer.Transitions)-1]

	require.Equal(t, last.To, transfer.Status, "round %d", round)
	require.Equal(t, last.At, transfer.UpdatedAt, "round %d", round)
	require.Equal(t, len(transfer.Transitions), transfer.Version, "round %d: the version counts the transitions", round)
	require.Equal(t, failureReason, transfer.FailureReason, "round %d: the reason is the one of the failure", round)
}

// Events reach the transfer in any order, repeated, and some of them wrong. Whatever comes, the
// transfer only ever follows the saga: a call that is refused, or is old news, changes nothing,
// one that is accepted adds to the timeline without rewriting it, and a final state is the end.
func TestTransfer_Property_AnyRunOfEventsFollowsTheSaga(t *testing.T) {
	t.Parallel()

	random := rand.New(rand.NewPCG(propertySeed, 1))
	t.Logf("seed %d, %d rounds of %d events", propertySeed, propertyRounds, propertyEvents)

	targets := append(entity.Statuses(), "PAID")
	ended := map[entity.TransferStatus]int{}

	for round := range propertyRounds {
		transfer := newTransfer(t)
		at := now

		for range propertyEvents {
			target := targets[random.IntN(len(targets))]
			at = at.Add(time.Second)

			reason := ""
			if random.IntN(4) != 0 {
				reason = "why"
			}

			before := snapshot(transfer)

			var (
				changed bool
				err     error
			)

			if random.IntN(2) == 0 {
				err = transfer.TransitionTo(target, reason, at)
				changed = err == nil
			} else {
				changed, err = transfer.Reach(target, reason, at)
			}

			if err != nil {
				require.ErrorIs(t, err, entity.ErrInvalidTransition, "round %d", round)
				require.False(t, changed, "round %d", round)
			}

			if !changed {
				require.Equal(t, before, *transfer, "round %d: %s for a transfer that is %s changed it", round, target, before.Status)

				continue
			}

			require.False(t, before.Status.IsFinal(), "round %d: %s moved to %s", round, before.Status, transfer.Status)
			require.Equal(t, target, transfer.Status, "round %d", round)
			require.Equal(t, before.Transitions, transfer.Transitions[:len(before.Transitions)],
				"round %d: the timeline only grows", round)
			requireSoundTimeline(t, transfer, round)
		}

		ended[transfer.Status]++
	}

	// The runs must have ended all over the saga, or the property was checked against little
	for _, status := range []entity.TransferStatus{entity.TransferCompleted, entity.TransferRejected, entity.TransferReversed} {
		assert.Greater(t, ended[status], propertyRounds/20, "Runs that ended %s", status)
	}
}
