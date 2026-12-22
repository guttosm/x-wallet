package bootstrap

import "slices"

// Resources collects what a service opens while it starts, to release it all in one call.
//
//   - What was opened last is released first, so nothing is closed while something that uses it
//     still runs: a consumer is stopped before its subscriber is closed, and the database last.
//   - It serves both ends of the life of a service: the cleanup at shutdown, and the release of
//     what was already opened when the startup fails halfway.
//
// The zero value is ready to use. It is not safe for concurrent use.
type Resources struct {
	releases []func()
}

// Add registers how to release a resource that was just opened.
func (r *Resources) Add(release func()) {
	r.releases = append(r.releases, release)
}

// Close releases every resource, the last one opened first.
//
// Releases each resource once: calling it again does nothing.
func (r *Resources) Close() {
	for _, v := range slices.Backward(r.releases) {
		v()
	}

	r.releases = nil
}
