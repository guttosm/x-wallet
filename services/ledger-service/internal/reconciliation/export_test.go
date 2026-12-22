package reconciliation

import "context"

// Loop exposes the loop Start runs in the background, so a test can wait for it to return.
func (r *Reconciler) Loop(ctx context.Context) {
	r.run(ctx)
}
