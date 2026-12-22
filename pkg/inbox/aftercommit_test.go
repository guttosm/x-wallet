package inbox_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/pkg/aftercommit"
	"github.com/guttosm/x-wallet/pkg/inbox"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// What a handler reports through aftercommit, such as a saga it counts in the metrics, happens
// once its effects are committed, and only then: never for an attempt that failed, and never for
// a duplicate.
func TestProcess_HooksRunOnceTheEffectsAreCommitted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		attempts  []error // the outcome of each delivery of the same event
		wantHooks int64
	}{
		{name: "one delivery that succeeds", attempts: []error{nil}, wantHooks: 1},
		{name: "a delivery that fails", attempts: []error{errEffectFailed}, wantHooks: 0},
		{name: "a failure and then a retry that succeeds", attempts: []error{errEffectFailed, nil}, wantHooks: 1},
		{name: "a success and two duplicates", attempts: []error{nil, nil, nil}, wantHooks: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pool := newPool(t)
			eventID := uuid.NewString()

			var hooks atomic.Int64

			for _, outcome := range tt.attempts {
				_, err := inbox.Process(context.Background(), pool, consumer, eventID, func(ctx context.Context, tx pgx.Tx) error {
					if err := recordEffect(eventID)(ctx, tx); err != nil {
						return err
					}

					aftercommit.Do(ctx, func(context.Context) { hooks.Add(1) })

					// Registered, and then the handler fails: the hook must not run
					return outcome
				})

				if outcome != nil {
					require.ErrorIs(t, err, outcome)
					assert.Zero(t, hooks.Load(), "A hook ran before its transaction committed")
				} else {
					require.NoError(t, err)
				}
			}

			assert.Equal(t, tt.wantHooks, hooks.Load())
		})
	}
}
