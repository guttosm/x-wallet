// Package aftercommit runs code once a transaction has committed: what must happen only if the
// change it reports really happened, such as counting a saga in the metrics.
//
// The owner of a transaction opens a scope with With, and calls the run function it returns
// after the commit. Code inside the transaction registers with Do. If the transaction rolls
// back, the run function is never called and nothing registered happens: a retried event or a
// failed request is not counted twice.
package aftercommit

import (
	"context"
	"sync"
)

// scopeKey is the context key of the hooks of a transaction.
type scopeKey struct{}

// scope holds the hooks registered in one transaction.
type scope struct {
	mu    sync.Mutex
	hooks []func(context.Context)
}

// With opens the scope of a transaction.
//
// The returned function runs the registered hooks, in the order they were registered. Call it once,
// after the commit succeeded, and never after a rollback.
func With(ctx context.Context) (context.Context, func(context.Context)) {
	s := &scope{}

	run := func(ctx context.Context) {
		s.mu.Lock()
		hooks := s.hooks
		s.hooks = nil
		s.mu.Unlock()

		for _, hook := range hooks {
			hook(ctx)
		}
	}

	return context.WithValue(ctx, scopeKey{}, s), run
}

// Do registers code to run after the transaction of ctx commits.
//
//   - Outside a scope, as in a test that calls a service directly, the hook runs at once.
//   - hook: what to run after the commit. It must not fail the change: the change is already
//     committed.
func Do(ctx context.Context, hook func(context.Context)) {
	s, ok := ctx.Value(scopeKey{}).(*scope)
	if !ok {
		hook(ctx)
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.hooks = append(s.hooks, hook)
}
