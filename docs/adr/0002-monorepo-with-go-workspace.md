# ADR-0002: Monorepo with a Go workspace and one module per service

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

The platform has eight Go services plus shared libraries (outbox, inbox, idempotency, DLQ). They must run together with one command, and a change to a shared library has to be testable against every service in the same commit. At the same time each service must stay independently buildable and deployable, with its own dependencies.

## Decision

- One repository. Each service lives in `services/<name>-service` as **its own Go module**.
- Every service uses the same internal layout: `cmd/<name>-service/`, `migrations/` and `internal/{app,config,dto,entity,httpapi,postgres,service}`. A service has only the packages it needs, and may add its own, such as `keycloak` or `temporal`.
- Code shared by services lives in the `pkg` module. Services depend on it through a `replace` directive pointing at `../../pkg`, so `go build` and `go mod tidy` work from inside a service folder and inside Docker without the workspace.
- A committed `go.work` ties the modules together for editors and cross-module refactoring.
- A single `Dockerfile`, parameterised by the `SERVICE` build argument, builds any service. Its build context is the repository root because it needs `pkg/`.

`pkg` only holds technical plumbing (HTTP server, health probes, database connection, messaging). Domain types are never shared: services exchange them as events.

## Alternatives considered

- **One repository per service.** Closest to how separate teams work, but it needs versioned releases of the shared library and makes a cross-service change a multi-repository operation. Too much ceremony for a single maintainer.
- **A single Go module** (`cmd/<service>` + `internal/<service>`). Simplest tooling, but every service would share one `go.mod`, and nothing would stop one service from importing another's internals.

## Consequences

- Module boundaries enforce service boundaries: a service cannot import another service's `internal/` packages.
- `go` commands run per module, so the `Makefile` and the CI loop over modules.
- A change in `pkg` rebuilds every service image.
