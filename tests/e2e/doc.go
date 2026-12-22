// Package e2e holds the end-to-end tests of the sagas: they run against the docker-compose
// stack, through the HTTP APIs of the services, and replace nothing.
//
// The tests are behind the build tag "e2e", so a plain "go test" never runs them:
//
//	go test -tags e2e -count=1 ./e2e/...
//
// What they cover, what they need and how they share the seeded accounts is in docs/testing.md.
// Each saga has a file of its own: transfer_saga_test.go and onboarding_saga_test.go.
package e2e
