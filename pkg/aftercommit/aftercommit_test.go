package aftercommit_test

import (
	"context"
	"testing"

	"github.com/guttosm/x-wallet/pkg/aftercommit"
	"github.com/stretchr/testify/assert"
)

func TestDo(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		scoped    bool
		committed bool
		want      []string
	}{
		{name: "outside a scope the hook runs at once", scoped: false, want: []string{"first", "second"}},
		{name: "in a scope nothing runs before the commit", scoped: true, committed: false, want: nil},
		{name: "after the commit the hooks run in order", scoped: true, committed: true, want: []string{"first", "second"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var ran []string

			ctx := context.Background()
			run := func(context.Context) {}

			if tt.scoped {
				ctx, run = aftercommit.With(ctx)
			}

			aftercommit.Do(ctx, func(context.Context) { ran = append(ran, "first") })
			aftercommit.Do(ctx, func(context.Context) { ran = append(ran, "second") })

			if tt.committed {
				run(context.Background())
			}

			assert.Equal(t, tt.want, ran)
		})
	}
}

func TestWith_RunsEachHookOnce(t *testing.T) {
	t.Parallel()

	ctx, run := aftercommit.With(context.Background())

	count := 0
	aftercommit.Do(ctx, func(context.Context) { count++ })

	run(ctx)
	run(ctx)

	assert.Equal(t, 1, count, "A second run has nothing left to do")
}

func TestWith_ScopesAreApart(t *testing.T) {
	t.Parallel()

	first, runFirst := aftercommit.With(context.Background())
	second, _ := aftercommit.With(context.Background())

	var ran []string
	aftercommit.Do(first, func(context.Context) { ran = append(ran, "first") })
	aftercommit.Do(second, func(context.Context) { ran = append(ran, "second") })

	runFirst(context.Background())

	assert.Equal(t, []string{"first"}, ran, "Committing one transaction runs only its own hooks")
}
