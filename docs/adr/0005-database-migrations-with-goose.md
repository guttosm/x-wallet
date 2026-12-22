# ADR-0005: Database migrations with goose, applied at startup

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

Every service owns a PostgreSQL database and its schema has to evolve with the code. The requirements are:

- migrations versioned next to the code of the service that owns the database
- the same mechanism locally, in tests and in a cluster
- safe when several replicas of a service start at the same time

## Decision

Use **goose** with plain SQL migrations.

- Migrations live in `services/<name>/migrations` as `NNNNN_description.sql` files and are embedded in the binary.
- The service applies the pending migrations **when it starts**, before it accepts traffic, through `database.MigrateContext` in the shared module.
- goose takes a PostgreSQL advisory lock while migrating. Replicas starting together wait for each other, and each migration runs once.
- If a migration fails, the service does not start.

## Alternatives considered

- **golang-migrate.** Equivalent for this use. goose was preferred for keeping the up and down steps in one file, its provider API that works with an embedded filesystem, and the built-in session lock.
- **A separate migration job** (Compose one-shot container, Kubernetes Job or init container). Keeps DDL permissions away from the running service and makes a slow migration visible as its own step. Rejected for now because it adds a deployable per service and an ordering dependency. `database.MigrateContext` only needs a connection pool and a filesystem, so the same migrations can move to a job without being rewritten.
- **Atlas or another declarative tool.** The diff-based workflow is attractive, but versioned SQL files are easier to review and to reason about for a ledger.

## Consequences

- The database role of each service needs DDL permissions on its own database. It already owns that database and has no access to the others.
- During a rolling update, replicas of the previous version run against the new schema. Migrations must stay compatible with the previous version of the code: add first, and remove in a later release once nothing reads the old shape.
- Rollback is not automatic. The `Down` section of a migration exists for development, and a bad migration in production is fixed with a new one.
- A long migration delays startup and readiness. Large data changes should be done in batches outside the startup path.
