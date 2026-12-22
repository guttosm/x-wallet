package entity_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var now = time.Date(2026, 12, 3, 14, 7, 31, 0, time.UTC)

func newTransfer(t *testing.T) *entity.Transfer {
	t.Helper()

	transfer, err := entity.NewTransfer("acc-source", "acc-destination", 1500, "BRL", now)
	require.NoError(t, err)

	return transfer
}

// transferIn walks a transfer through the saga until it reaches the status.
func transferIn(t *testing.T, status entity.TransferStatus) *entity.Transfer {
	t.Helper()

	paths := map[entity.TransferStatus][]entity.TransferStatus{
		entity.TransferRequested:     {},
		entity.TransferFraudApproved: {entity.TransferFraudApproved},
		entity.TransferDebited:       {entity.TransferFraudApproved, entity.TransferDebited},
		entity.TransferCompleted:     {entity.TransferFraudApproved, entity.TransferDebited, entity.TransferCompleted},
		entity.TransferRejected:      {entity.TransferRejected},
		entity.TransferCompensating:  {entity.TransferFraudApproved, entity.TransferDebited, entity.TransferCompensating},
		entity.TransferReversed:      {entity.TransferFraudApproved, entity.TransferDebited, entity.TransferCompensating, entity.TransferReversed},
	}

	transfer := newTransfer(t)
	for _, next := range paths[status] {
		require.NoError(t, transfer.TransitionTo(next, "reason", now))
	}
	require.Equal(t, status, transfer.Status)

	return transfer
}

// sagaMove is one arrow of the saga. The arrows are written out here, and not read from the
// entity, so the tests that go over every pair of states say what the saga is, instead of
// repeating what the code does.
type sagaMove struct {
	from        entity.TransferStatus
	to          entity.TransferStatus
	needsReason bool
}

var sagaMoves = []sagaMove{
	{from: entity.TransferRequested, to: entity.TransferFraudApproved},
	{from: entity.TransferRequested, to: entity.TransferRejected, needsReason: true},
	{from: entity.TransferFraudApproved, to: entity.TransferDebited},
	{from: entity.TransferFraudApproved, to: entity.TransferRejected, needsReason: true},
	{from: entity.TransferDebited, to: entity.TransferCompleted},
	{from: entity.TransferDebited, to: entity.TransferCompensating, needsReason: true},
	{from: entity.TransferCompensating, to: entity.TransferReversed},
}

// moveOfTheSaga finds the arrow between two states, if the saga has one.
func moveOfTheSaga(from, to entity.TransferStatus) (sagaMove, bool) {
	for _, move := range sagaMoves {
		if move.from == from && move.to == to {
			return move, true
		}
	}

	return sagaMove{}, false
}

// snapshot copies a transfer, timeline included, to compare with what a later call leaves of it.
func snapshot(transfer *entity.Transfer) entity.Transfer {
	copied := *transfer
	copied.Transitions = slices.Clone(transfer.Transitions)

	return copied
}

func TestNewTransfer_StartsRequested(t *testing.T) {
	t.Parallel()

	transfer := newTransfer(t)

	id, err := uuid.Parse(transfer.ID)
	require.NoError(t, err)
	assert.Equal(t, uuid.Version(7), id.Version())

	assert.Equal(t, "acc-source", transfer.SourceAccountID)
	assert.Equal(t, "acc-destination", transfer.DestinationAccountID)
	assert.EqualValues(t, 1500, transfer.Amount)
	assert.Equal(t, "BRL", transfer.Currency)
	assert.Equal(t, entity.TransferRequested, transfer.Status)
	assert.Equal(t, 1, transfer.Version)
	assert.Empty(t, transfer.FailureReason)
	assert.Equal(t, now, transfer.CreatedAt)
	assert.Equal(t, now, transfer.UpdatedAt)

	// The timeline starts with the creation
	assert.Equal(t, []entity.Transition{{To: entity.TransferRequested, At: now}}, transfer.Transitions)
}

func TestNewTransfer_UsesUTC(t *testing.T) {
	t.Parallel()

	local := time.FixedZone("BRT", -3*60*60)

	transfer, err := entity.NewTransfer("a", "b", 1, "BRL", now.In(local))
	require.NoError(t, err)

	assert.Equal(t, time.UTC, transfer.CreatedAt.Location())
	assert.True(t, now.Equal(transfer.CreatedAt))
}

func TestNewTransfer_IdsAreUniqueAndSortable(t *testing.T) {
	t.Parallel()

	first := newTransfer(t)
	second := newTransfer(t)

	assert.NotEqual(t, first.ID, second.ID)
	assert.Less(t, first.ID, second.ID)
}

func TestNewTransfer_InvalidData(t *testing.T) {
	t.Parallel()

	tooLong := string(make([]byte, 65))

	tests := []struct {
		name        string
		source      string
		destination string
		amount      int64
		currency    string
		wantMessage string
	}{
		{name: "no source", source: "", destination: "b", amount: 1, currency: "BRL", wantMessage: "source account"},
		{name: "source too long", source: tooLong, destination: "b", amount: 1, currency: "BRL", wantMessage: "source account"},
		{name: "no destination", source: "a", destination: "", amount: 1, currency: "BRL", wantMessage: "destination account"},
		{name: "destination too long", source: "a", destination: tooLong, amount: 1, currency: "BRL", wantMessage: "destination account"},
		{name: "same account", source: "a", destination: "a", amount: 1, currency: "BRL", wantMessage: "must be different"},
		{name: "zero amount", source: "a", destination: "b", amount: 0, currency: "BRL", wantMessage: "amount"},
		{name: "negative amount", source: "a", destination: "b", amount: -100, currency: "BRL", wantMessage: "amount"},
		{name: "no currency", source: "a", destination: "b", amount: 1, currency: "", wantMessage: "currency"},
		{name: "lowercase currency", source: "a", destination: "b", amount: 1, currency: "brl", wantMessage: "currency"},
		{name: "currency too long", source: "a", destination: "b", amount: 1, currency: "BRLL", wantMessage: "currency"},
		{name: "currency with digits", source: "a", destination: "b", amount: 1, currency: "B1L", wantMessage: "currency"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer, err := entity.NewTransfer(tt.source, tt.destination, tt.amount, tt.currency, now)

			assert.Nil(t, transfer)
			require.ErrorIs(t, err, entity.ErrInvalidTransfer)
			assert.Contains(t, err.Error(), tt.wantMessage)
		})
	}
}

func TestNewTransfer_AcceptsTheLimits(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		source string
		amount int64
	}{
		{name: "longest account id", source: strings.Repeat("a", 64), amount: 1},
		// Amounts are int64, with no limit of their own
		{name: "largest amount", source: "a", amount: 1 << 62},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := entity.NewTransfer(tt.source, "b", tt.amount, "USD", now)

			assert.NoError(t, err)
		})
	}
}

// The moves of the saga, and only those, are allowed.
func TestStatus_CanTransitionTo(t *testing.T) {
	t.Parallel()

	allowed := map[entity.TransferStatus][]entity.TransferStatus{
		entity.TransferRequested:     {entity.TransferFraudApproved, entity.TransferRejected},
		entity.TransferFraudApproved: {entity.TransferDebited, entity.TransferRejected},
		entity.TransferDebited:       {entity.TransferCompleted, entity.TransferCompensating},
		entity.TransferCompensating:  {entity.TransferReversed},
		entity.TransferCompleted:     nil,
		entity.TransferRejected:      nil,
		entity.TransferReversed:      nil,
	}

	// Every pair of states is checked, not only the ones that are allowed
	for _, from := range entity.Statuses() {
		t.Run(string(from), func(t *testing.T) {
			t.Parallel()

			for _, to := range entity.Statuses() {
				assert.Equal(t, slices.Contains(allowed[from], to), from.CanTransitionTo(to), "%s -> %s", from, to)
			}
		})
	}
}

func TestStatus_FinalStates(t *testing.T) {
	t.Parallel()

	final := map[entity.TransferStatus]bool{
		entity.TransferCompleted: true,
		entity.TransferRejected:  true,
		entity.TransferReversed:  true,
	}

	assert.Len(t, entity.Statuses(), 7)

	for _, status := range entity.Statuses() {
		t.Run(string(status), func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, final[status], status.IsFinal())
		})
	}
}

func TestStatus_UnknownStatusIsNotAStateOfTheSaga(t *testing.T) {
	t.Parallel()

	unknown := entity.TransferStatus("UNKNOWN")

	assert.False(t, unknown.IsFinal())
	assert.False(t, unknown.IsValid())
	assert.False(t, unknown.CanTransitionTo(entity.TransferRequested))
}

func TestTransitionTo_HappyPath(t *testing.T) {
	t.Parallel()

	transfer := newTransfer(t)
	at := now

	steps := []entity.TransferStatus{entity.TransferFraudApproved, entity.TransferDebited, entity.TransferCompleted}

	for i, next := range steps {
		at = at.Add(time.Second)
		before := transfer.Status

		require.NoError(t, transfer.TransitionTo(next, "", at))

		assert.Equal(t, next, transfer.Status)
		assert.Equal(t, i+2, transfer.Version, "The version grows with every transition")
		assert.Equal(t, at, transfer.UpdatedAt)
		assert.Equal(t, now, transfer.CreatedAt, "The creation time does not change")
		assert.Equal(t, entity.Transition{From: before, To: next, At: at}, transfer.Transitions[len(transfer.Transitions)-1])
	}

	assert.Empty(t, transfer.FailureReason)
	assert.Len(t, transfer.Transitions, 4)
}

func TestTransitionTo_Rejection(t *testing.T) {
	t.Parallel()

	transfer := newTransfer(t)

	require.NoError(t, transfer.TransitionTo(entity.TransferRejected, "daily limit exceeded", now.Add(time.Second)))

	assert.Equal(t, entity.TransferRejected, transfer.Status)
	assert.Equal(t, "daily limit exceeded", transfer.FailureReason)
	assert.Equal(t, "daily limit exceeded", transfer.Transitions[1].Reason)
}

func TestTransitionTo_CompensationKeepsTheReason(t *testing.T) {
	t.Parallel()

	transfer := transferIn(t, entity.TransferDebited)

	require.NoError(t, transfer.TransitionTo(entity.TransferCompensating, "destination account is blocked", now))
	require.NoError(t, transfer.TransitionTo(entity.TransferReversed, "", now))

	assert.Equal(t, entity.TransferReversed, transfer.Status)
	assert.Equal(t, "destination account is blocked", transfer.FailureReason, "Reversing does not erase why it failed")
}

// A reason given for a state that is not a failure is not kept: the timeline says why only where
// there is a why.
func TestTransitionTo_ReasonIsKeptOnlyForFailures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		from              entity.TransferStatus
		to                entity.TransferStatus
		wantReason        string
		wantFailureReason string
	}{
		{name: "approval", from: entity.TransferRequested, to: entity.TransferFraudApproved},
		{name: "debit", from: entity.TransferFraudApproved, to: entity.TransferDebited},
		{name: "completion", from: entity.TransferDebited, to: entity.TransferCompleted},
		// transferIn compensates with "reason", which the reversal must neither repeat nor replace
		{name: "reversal", from: entity.TransferCompensating, to: entity.TransferReversed, wantFailureReason: "reason"},
		{name: "rejection", from: entity.TransferRequested, to: entity.TransferRejected, wantReason: "given", wantFailureReason: "given"},
		{name: "compensation", from: entity.TransferDebited, to: entity.TransferCompensating, wantReason: "given", wantFailureReason: "given"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer := transferIn(t, tt.from)

			require.NoError(t, transfer.TransitionTo(tt.to, "given", now))

			assert.Equal(t, tt.wantReason, transfer.Transitions[len(transfer.Transitions)-1].Reason)
			assert.Equal(t, tt.wantFailureReason, transfer.FailureReason)
		})
	}
}

func TestTransitionTo_FailureNeedsAReason(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		from entity.TransferStatus
		to   entity.TransferStatus
	}{
		{name: "rejected by the fraud check", from: entity.TransferRequested, to: entity.TransferRejected},
		{name: "rejected for lack of funds", from: entity.TransferFraudApproved, to: entity.TransferRejected},
		{name: "compensating", from: entity.TransferDebited, to: entity.TransferCompensating},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer := transferIn(t, tt.from)
			version := transfer.Version

			err := transfer.TransitionTo(tt.to, "", now)

			require.ErrorIs(t, err, entity.ErrInvalidTransition)
			assert.Contains(t, err.Error(), "reason")
			assert.Equal(t, tt.from, transfer.Status, "A refused move leaves the transfer as it was")
			assert.Equal(t, version, transfer.Version)
		})
	}
}

func TestTransitionTo_RefusesMovesOutsideTheSaga(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		from entity.TransferStatus
		to   entity.TransferStatus
	}{
		{name: "skipping the fraud check", from: entity.TransferRequested, to: entity.TransferDebited},
		{name: "skipping the debit", from: entity.TransferFraudApproved, to: entity.TransferCompleted},
		{name: "going back", from: entity.TransferDebited, to: entity.TransferRequested},
		{name: "staying", from: entity.TransferRequested, to: entity.TransferRequested},
		{name: "completing a rejected transfer", from: entity.TransferRejected, to: entity.TransferCompleted},
		{name: "reversing a completed transfer", from: entity.TransferCompleted, to: entity.TransferCompensating},
		{name: "compensating before the debit", from: entity.TransferFraudApproved, to: entity.TransferCompensating},
		{name: "reversing without compensating", from: entity.TransferDebited, to: entity.TransferReversed},
		{name: "unknown status", from: entity.TransferRequested, to: entity.TransferStatus("PAID")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer := transferIn(t, tt.from)
			timeline := len(transfer.Transitions)
			version := transfer.Version

			err := transfer.TransitionTo(tt.to, "reason", now)

			require.ErrorIs(t, err, entity.ErrInvalidTransition)
			assert.Equal(t, tt.from, transfer.Status)
			assert.Equal(t, version, transfer.Version)
			assert.Len(t, transfer.Transitions, timeline)
		})
	}
}

func TestTransitionTo_FinalStatesDoNotMove(t *testing.T) {
	t.Parallel()

	for _, status := range []entity.TransferStatus{entity.TransferCompleted, entity.TransferRejected, entity.TransferReversed} {
		t.Run(string(status), func(t *testing.T) {
			t.Parallel()

			for _, next := range entity.Statuses() {
				transfer := transferIn(t, status)

				assert.ErrorIs(t, transfer.TransitionTo(next, "reason", now), entity.ErrInvalidTransition, "%s -> %s", status, next)
			}
		})
	}
}

// Every pair of states, asked of the transfer itself, with a reason and without one: the seven
// moves of the saga happen, the failures only when they say why, and nothing else changes anything.
func TestTransitionTo_EveryPairOfStates(t *testing.T) {
	t.Parallel()

	type testCase struct {
		name        string
		from        entity.TransferStatus
		to          entity.TransferStatus
		reason      string
		needsReason bool
		wantMoved   bool
	}

	var tests []testCase

	for _, from := range entity.Statuses() {
		for _, to := range entity.Statuses() {
			move, inTheSaga := moveOfTheSaga(from, to)

			tests = append(tests,
				testCase{
					name: fmt.Sprintf("%s to %s, with a reason", from, to),
					from: from, to: to, reason: "why", needsReason: move.needsReason, wantMoved: inTheSaga,
				},
				testCase{
					name: fmt.Sprintf("%s to %s, without a reason", from, to),
					from: from, to: to, needsReason: move.needsReason, wantMoved: inTheSaga && !move.needsReason,
				},
			)
		}
	}

	require.Len(t, tests, 7*7*2)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transfer := transferIn(t, tt.from)
			before := snapshot(transfer)
			at := now.Add(time.Minute)

			err := transfer.TransitionTo(tt.to, tt.reason, at)

			if !tt.wantMoved {
				require.ErrorIs(t, err, entity.ErrInvalidTransition)
				assert.Equal(t, before, *transfer, "A refused move leaves the transfer as it was")

				return
			}

			require.NoError(t, err)

			// Only a failure keeps the reason it was given, and the one of an earlier failure stays
			wantReason, wantFailureReason := "", before.FailureReason
			if tt.needsReason {
				wantReason, wantFailureReason = tt.reason, tt.reason
			}

			assert.Equal(t, tt.to, transfer.Status)
			assert.Equal(t, before.Version+1, transfer.Version)
			assert.Equal(t, at, transfer.UpdatedAt)
			assert.Equal(t, before.CreatedAt, transfer.CreatedAt)
			assert.Equal(t, wantFailureReason, transfer.FailureReason)
			assert.Equal(t, before.Transitions, transfer.Transitions[:len(before.Transitions)], "The timeline only grows")
			assert.Equal(t,
				[]entity.Transition{{From: tt.from, To: tt.to, Reason: wantReason, At: at}},
				transfer.Transitions[len(before.Transitions):])
		})
	}
}

func TestTransitionTo_UsesUTC(t *testing.T) {
	t.Parallel()

	transfer := newTransfer(t)
	at := now.Add(time.Minute)

	require.NoError(t, transfer.TransitionTo(entity.TransferFraudApproved, "", at.In(time.FixedZone("BRT", -3*60*60))))

	assert.Equal(t, time.UTC, transfer.UpdatedAt.Location())
	assert.True(t, at.Equal(transfer.UpdatedAt))
	assert.Equal(t, transfer.UpdatedAt, transfer.Transitions[1].At, "The timeline and the transfer tell the same time")
}

// A transfer that says it is in a state the saga does not have, as a damaged row would, is not
// guessed at: no event moves it.
func TestTransfer_UnknownStateGoesNowhere(t *testing.T) {
	t.Parallel()

	for _, target := range entity.Statuses() {
		t.Run(string(target), func(t *testing.T) {
			t.Parallel()

			transfer := newTransfer(t)
			transfer.Status = "PAID"
			before := snapshot(transfer)

			require.ErrorIs(t, transfer.TransitionTo(target, "why", now), entity.ErrInvalidTransition)

			changed, err := transfer.Reach(target, "why", now)

			require.ErrorIs(t, err, entity.ErrInvalidTransition)
			assert.False(t, changed)
			assert.Equal(t, before, *transfer)
		})
	}
}

// The list handed out is a copy: changing it does not change the saga.
func TestStatuses_ReturnsACopy(t *testing.T) {
	t.Parallel()

	statuses := entity.Statuses()
	statuses[0] = "PAID"

	assert.Equal(t, entity.TransferRequested, entity.Statuses()[0])
	assert.True(t, entity.TransferRequested.IsValid())
}
