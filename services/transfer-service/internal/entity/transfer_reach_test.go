package entity_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReach_NextStepMovesLikeATransition(t *testing.T) {
	t.Parallel()

	transfer := newTransfer(t)

	changed, err := transfer.Reach(entity.TransferFraudApproved, "", now.Add(time.Second))

	require.NoError(t, err)
	assert.True(t, changed)
	assert.Equal(t, entity.TransferFraudApproved, transfer.Status)
	assert.Len(t, transfer.Transitions, 2)
}

// The ledger can report a debit before the approval of the fraud-service is seen: the debit
// proves the approval happened.
func TestReach_EventAheadOfTheTransferPassesThroughTheStatesInBetween(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		from   entity.TransferStatus
		target entity.TransferStatus
		reason string
		want   []entity.TransferStatus // the states entered, in order
	}{
		{
			name: "debit before the approval", from: entity.TransferRequested, target: entity.TransferDebited,
			want: []entity.TransferStatus{entity.TransferFraudApproved, entity.TransferDebited},
		},
		{
			name: "credit before the approval and the debit", from: entity.TransferRequested, target: entity.TransferCompleted,
			want: []entity.TransferStatus{entity.TransferFraudApproved, entity.TransferDebited, entity.TransferCompleted},
		},
		{
			name: "credit before the debit", from: entity.TransferFraudApproved, target: entity.TransferCompleted,
			want: []entity.TransferStatus{entity.TransferDebited, entity.TransferCompleted},
		},
		{
			name: "no funds before the approval", from: entity.TransferRequested, target: entity.TransferRejected, reason: "insufficient funds",
			want: []entity.TransferStatus{entity.TransferRejected},
		},
		{
			name: "credit failure before the approval and the debit", from: entity.TransferRequested, target: entity.TransferCompensating, reason: "blocked",
			want: []entity.TransferStatus{entity.TransferFraudApproved, entity.TransferDebited, entity.TransferCompensating},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer := transferIn(t, tt.from)
			before := len(transfer.Transitions)

			changed, err := transfer.Reach(tt.target, tt.reason, now)

			require.NoError(t, err)
			assert.True(t, changed)
			assert.Equal(t, tt.target, transfer.Status)

			var entered []entity.TransferStatus

			previous := tt.from
			for _, transition := range transfer.Transitions[before:] {
				assert.Equal(t, previous, transition.From, "Each step starts where the last one ended")
				entered = append(entered, transition.To)
				previous = transition.To
			}

			assert.Equal(t, tt.want, entered)
			assert.Equal(t, len(transfer.Transitions), transfer.Version, "The version counts the transitions")
		})
	}
}

// An event for a state the transfer is already in, or has left behind, changes nothing.
func TestReach_OldNewsChangesNothing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		from   entity.TransferStatus
		target entity.TransferStatus
	}{
		{name: "same state again", from: entity.TransferDebited, target: entity.TransferDebited},
		{name: "approval after the debit", from: entity.TransferDebited, target: entity.TransferFraudApproved},
		{name: "approval after completion", from: entity.TransferCompleted, target: entity.TransferFraudApproved},
		{name: "debit after completion", from: entity.TransferCompleted, target: entity.TransferDebited},
		{name: "approval after a rejection for lack of funds", from: entity.TransferRejected, target: entity.TransferFraudApproved},
		{name: "compensation after the reversal", from: entity.TransferReversed, target: entity.TransferCompensating},
		{name: "debit after the reversal", from: entity.TransferReversed, target: entity.TransferDebited},
		{name: "same final state again", from: entity.TransferCompleted, target: entity.TransferCompleted},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer := transferIn(t, tt.from)
			timeline := len(transfer.Transitions)
			version := transfer.Version

			changed, err := transfer.Reach(tt.target, "reason", now.Add(time.Hour))

			require.NoError(t, err)
			assert.False(t, changed)
			assert.Equal(t, tt.from, transfer.Status)
			assert.Len(t, transfer.Transitions, timeline)
			assert.Equal(t, version, transfer.Version)
			assert.Equal(t, now, transfer.UpdatedAt, "A stale event does not touch the transfer")
		})
	}
}

// Events that cannot all be true are not smoothed over: the transfer is left alone, and the
// caller is told.
func TestReach_ContradictoryEventIsAnError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		from   entity.TransferStatus
		target entity.TransferStatus
	}{
		{name: "debit for a transfer the fraud check rejected", from: entity.TransferRejected, target: entity.TransferDebited},
		{name: "credit for a rejected transfer", from: entity.TransferRejected, target: entity.TransferCompleted},
		{name: "credit failure after the credit", from: entity.TransferCompleted, target: entity.TransferCompensating},
		{name: "rejection after the debit", from: entity.TransferDebited, target: entity.TransferRejected},
		{name: "rejection after completion", from: entity.TransferCompleted, target: entity.TransferRejected},
		{name: "completion after the reversal", from: entity.TransferReversed, target: entity.TransferCompleted},
		{name: "completion of a transfer being compensated", from: entity.TransferCompensating, target: entity.TransferCompleted},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer := transferIn(t, tt.from)
			timeline := len(transfer.Transitions)
			version := transfer.Version

			changed, err := transfer.Reach(tt.target, "reason", now)

			require.ErrorIs(t, err, entity.ErrInvalidTransition)
			assert.False(t, changed)
			assert.Equal(t, tt.from, transfer.Status)
			assert.Len(t, transfer.Transitions, timeline)
			assert.Equal(t, version, transfer.Version)
		})
	}
}

// The reason of an event is why the transfer is in the state the event reports. The states the
// transfer passes through on the way there have no reason of their own, and must not borrow it.
func TestReach_StatesPassedThroughCarryNoReason(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		from              entity.TransferStatus
		target            entity.TransferStatus
		reason            string
		wantReasons       []string // the reason of each state entered, in order
		wantFailureReason string
	}{
		{
			name: "credit failure before the approval and the debit", from: entity.TransferRequested, target: entity.TransferCompensating,
			reason: "destination account is blocked", wantReasons: []string{"", "", "destination account is blocked"},
			wantFailureReason: "destination account is blocked",
		},
		{
			name: "credit failure before the debit", from: entity.TransferFraudApproved, target: entity.TransferCompensating,
			reason: "destination account is blocked", wantReasons: []string{"", "destination account is blocked"},
			wantFailureReason: "destination account is blocked",
		},
		{
			name: "credit before the approval and the debit, with a reason nobody asked for", from: entity.TransferRequested,
			target: entity.TransferCompleted, reason: "not a failure", wantReasons: []string{"", "", ""},
		},
		{
			name: "no funds, without states in between", from: entity.TransferRequested, target: entity.TransferRejected,
			reason: "insufficient funds", wantReasons: []string{"insufficient funds"}, wantFailureReason: "insufficient funds",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer := transferIn(t, tt.from)
			before := len(transfer.Transitions)

			changed, err := transfer.Reach(tt.target, tt.reason, now)

			require.NoError(t, err)
			require.True(t, changed)

			var reasons []string
			for _, transition := range transfer.Transitions[before:] {
				reasons = append(reasons, transition.Reason)
			}

			assert.Equal(t, tt.wantReasons, reasons)
			assert.Equal(t, tt.wantFailureReason, transfer.FailureReason)
		})
	}
}

func TestReach_NeverInventsAReason(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		from    entity.TransferStatus
		target  entity.TransferStatus
		reason  string
		wantErr string
	}{
		{name: "rejection without a reason", from: entity.TransferRequested, target: entity.TransferRejected, wantErr: "needs a reason"},
		{name: "compensation without a reason", from: entity.TransferDebited, target: entity.TransferCompensating, wantErr: "needs a reason"},
		// The states on the way need no reason, and still none of them is entered before the refusal
		{
			name: "compensation without a reason, before the debit", from: entity.TransferFraudApproved,
			target: entity.TransferCompensating, wantErr: "needs a reason",
		},
		{
			name: "compensation without a reason, before the approval and the debit", from: entity.TransferRequested,
			target: entity.TransferCompensating, wantErr: "needs a reason",
		},
		// A reversal means a credit failed, but this service did not see why
		{
			name: "reversal without the credit failure", from: entity.TransferDebited, target: entity.TransferReversed,
			reason: "ignored", wantErr: "passing through COMPENSATING",
		},
		{
			name: "reversal from the start", from: entity.TransferRequested, target: entity.TransferReversed,
			reason: "ignored", wantErr: "passing through COMPENSATING",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer := transferIn(t, tt.from)
			timeline := len(transfer.Transitions)

			changed, err := transfer.Reach(tt.target, tt.reason, now)

			require.ErrorIs(t, err, entity.ErrInvalidTransition)
			assert.Contains(t, err.Error(), tt.wantErr)
			assert.False(t, changed)
			assert.Equal(t, tt.from, transfer.Status)
			assert.Len(t, transfer.Transitions, timeline, "Nothing moved before the refusal")
		})
	}
}

func TestReach_UnknownState(t *testing.T) {
	t.Parallel()

	transfer := newTransfer(t)

	changed, err := transfer.Reach(entity.TransferStatus("PAID"), "reason", now)

	require.ErrorIs(t, err, entity.ErrInvalidTransition)
	assert.Contains(t, err.Error(), `unknown state "PAID"`)
	assert.False(t, changed)
	assert.Equal(t, entity.TransferRequested, transfer.Status)
}

// Every pair of states: what an event that reports a state does to a transfer in another. The
// event moves the transfer, or is old news, or contradicts what is already known.
func TestReach_EveryPairOfStates(t *testing.T) {
	t.Parallel()

	const (
		moves         = "moves"
		oldNews       = "old news"
		contradiction = "contradiction"
	)

	// The states an event moves a transfer to, and the ones that are old news to it. Any other
	// is a contradiction, which includes REVERSED for a transfer that has not seen the credit
	// fail: it would have to pass through COMPENSATING, with no reason to give for it.
	expectations := map[entity.TransferStatus]struct{ moves, oldNews []entity.TransferStatus }{
		entity.TransferRequested: {
			moves: []entity.TransferStatus{
				entity.TransferFraudApproved, entity.TransferDebited, entity.TransferCompleted,
				entity.TransferRejected, entity.TransferCompensating,
			},
			oldNews: []entity.TransferStatus{entity.TransferRequested},
		},
		entity.TransferFraudApproved: {
			moves: []entity.TransferStatus{
				entity.TransferDebited, entity.TransferCompleted, entity.TransferRejected, entity.TransferCompensating,
			},
			oldNews: []entity.TransferStatus{entity.TransferRequested, entity.TransferFraudApproved},
		},
		entity.TransferDebited: {
			moves:   []entity.TransferStatus{entity.TransferCompleted, entity.TransferCompensating},
			oldNews: []entity.TransferStatus{entity.TransferRequested, entity.TransferFraudApproved, entity.TransferDebited},
		},
		entity.TransferCompleted: {
			oldNews: []entity.TransferStatus{
				entity.TransferRequested, entity.TransferFraudApproved, entity.TransferDebited, entity.TransferCompleted,
			},
		},
		entity.TransferRejected: {
			oldNews: []entity.TransferStatus{entity.TransferRequested, entity.TransferFraudApproved, entity.TransferRejected},
		},
		entity.TransferCompensating: {
			moves: []entity.TransferStatus{entity.TransferReversed},
			oldNews: []entity.TransferStatus{
				entity.TransferRequested, entity.TransferFraudApproved, entity.TransferDebited, entity.TransferCompensating,
			},
		},
		entity.TransferReversed: {
			oldNews: []entity.TransferStatus{
				entity.TransferRequested, entity.TransferFraudApproved, entity.TransferDebited,
				entity.TransferCompensating, entity.TransferReversed,
			},
		},
	}

	type testCase struct {
		name   string
		from   entity.TransferStatus
		target entity.TransferStatus
		want   string
	}

	var tests []testCase

	for _, from := range entity.Statuses() {
		for _, target := range entity.Statuses() {
			want := contradiction

			switch {
			case slices.Contains(expectations[from].moves, target):
				want = moves
			case slices.Contains(expectations[from].oldNews, target):
				want = oldNews
			}

			tests = append(tests, testCase{
				name: fmt.Sprintf("%s for a transfer that is %s: %s", target, from, want),
				from: from, target: target, want: want,
			})
		}
	}

	require.Len(t, tests, 7*7)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer := transferIn(t, tt.from)
			before := snapshot(transfer)

			changed, err := transfer.Reach(tt.target, "why", now.Add(time.Minute))

			if tt.want != moves {
				if tt.want == contradiction {
					require.ErrorIs(t, err, entity.ErrInvalidTransition)
				} else {
					require.NoError(t, err)
				}

				assert.False(t, changed)
				assert.Equal(t, before, *transfer, "The transfer is left as it was")

				return
			}

			require.NoError(t, err)
			assert.True(t, changed)
			assert.Equal(t, tt.target, transfer.Status)
			assert.Equal(t, len(transfer.Transitions), transfer.Version, "The version counts the transitions")
			assert.Equal(t, before.Transitions, transfer.Transitions[:len(before.Transitions)], "The timeline only grows")

			// Whatever the event skipped, the transfer got there by the moves of the saga
			previous := tt.from
			for _, transition := range transfer.Transitions[len(before.Transitions):] {
				_, inTheSaga := moveOfTheSaga(transition.From, transition.To)

				assert.Equal(t, previous, transition.From, "Each step starts where the last one ended")
				assert.True(t, inTheSaga, "%s -> %s is not a move of the saga", transition.From, transition.To)

				previous = transition.To
			}

			assert.Equal(t, tt.target, previous, "And the last step ends in the state the event reported")
		})
	}
}

// The repository relies on it: the transitions to save are the ones after the first Version-1.
func TestTransfer_VersionCountsTheTransitions(t *testing.T) {
	t.Parallel()

	for _, status := range entity.Statuses() {
		t.Run(string(status), func(t *testing.T) {
			t.Parallel()

			transfer := transferIn(t, status)

			assert.Equal(t, len(transfer.Transitions), transfer.Version)
		})
	}
}
