# ADR-0010: Idempotent HTTP requests with a transactional key store

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

Clients of a payments API retry. A timeout, a dropped connection or an impatient user turns one intent into two requests, and `POST /transfers` or `POST /onboardings` must not move money or open an account twice. HTTP gives no protection for `POST`, so the API asks for an `Idempotency-Key` header and remembers what it answered. The requirements are:

- repeating a request with the same key returns the same response, and does not run again
- the same key with a different request is an error, 409
- the effects of the request and the memory that it ran commit together, or neither does
- two requests with the same key at the same time run once
- a failure leaves the key free, so the client can correct the request and try again

## Decision

`pkg/idempotency` provides a Gin middleware, applied to the routes that need it, backed by an `idempotency_keys` table in the database of the service.

**Table.** `idempotency_keys (scope, key, request_hash, status, response, headers, created_at, expires_at)`, primary key `(scope, key)`. `status` is the HTTP status of the stored response, `response` its body, `headers` the headers the handler set (a `Location`, the `Content-Type`). `request_hash` is the SHA-256 of the method, the path with its query, and the raw body. `scope` tells whose key it is: the subject of the verified token (`auth.Subject`), so that one client cannot read another's response by sending the same key. The guard runs before the middleware, so a request without a valid token is refused before any key is looked at. It is empty for `POST /onboardings`, the one public route with a key.

**Flow of a request with a method that is not safe:**

1. The header must be present, 1 to 255 visible ASCII characters, or the answer is 400. The body is read, up to 1 MiB (413 above that), hashed, and put back.
2. The middleware begins a transaction and takes a transaction-level advisory lock named after the scope and the key. Concurrent requests with the same key queue here. The wait has a limit, `LockTimeout`, 5 s by default, set with `SET LOCAL lock_timeout` and removed right after the lock is acquired, so the handler does not inherit it.
3. If an unexpired row exists: a different hash is 409, the same hash answers with the stored status, headers and body plus `Idempotency-Replayed: true`, and the handler does not run.
4. Otherwise the handler runs, with the transaction available through `idempotency.Tx(ctx)`. Its response is held in memory.
5. If the response is 2xx and the handler registered no error, the row is written and the transaction commits, and only then is the response sent. Otherwise the transaction rolls back and the response is sent as it is.

**Keys of a public route.** Whoever signs up has no token, so there is no subject to keep their key under, and all of them share the empty scope, which no token can have. A caller who reuses a key of someone else gets the stored answer (the `onboarding_id`) only with the same body, byte for byte: they must already know the name, the e-mail and the CPF. With another body the answer is 409, which says that the key is in use and nothing about who used it. A token sent to this route is not verified, so it does not count. A scope made of the address of the client was rejected: a retry from another network would open a second onboarding.

**What is stored.** Only 2xx responses. A key protects an operation that happened. A 4xx means nothing was done, and the client may correct the request and send it again with the same key. A 5xx, an error registered for the error handler, or a panic roll back the transaction, so there is nothing to protect and the client can retry.

**Concurrency.** A second request with the key of one that is still running waits on the lock. When the first commits, the second finds its row and replays it. When the first rolls back, the second runs. If the first takes longer than `LockTimeout` the second is answered 409 with `Retry-After: 1`.

**Expiry.** A key is remembered for 24 hours (`TTL`). An expired row is ignored and replaced by the next request that uses the key. `idempotency.DeleteExpired` frees the space. The services that use the middleware run it when they start and then every hour.

## Alternatives considered

- **Claim the key, run the handler, then store the response, in separate transactions.** The usual way when the handler cannot share a transaction. If the process dies after the handler committed and before the response was stored, the key is left half claimed, and a retry after the claim expires runs the effects again. Sharing the transaction closes that gap, at the cost of the handler having to use it.
- **Store the key in the handler's own code.** Each handler repeats the logic, and one of them will get it wrong.
- **Redis with `SET NX`.** A second system, and the key and the effects are not in one transaction.
- **A unique business key** (a transfer ID chosen by the client). Works for one endpoint, but does not give the same response back, and does not exist for every operation.
- **Return 409 to a concurrent duplicate at once, with no waiting.** Simpler and holds no connection, but the client has to poll to learn the result. Waiting a few seconds makes the common retry after a timeout succeed on the first try.
- **Store 4xx responses too** (Stripe stores any response once the request started). It would make a client that fixes a validation error get 409 for reusing the key with a different body. A client that retries an unchanged invalid request gets the same 4xx again anyway.
- **Canonical JSON for the hash.** A retry that reformats the body would be accepted, but it needs a JSON parser in the middleware and has pitfalls with numbers. Clients retry with the same bytes.

## Consequences

- **The handler must write through `idempotency.Tx(ctx)`.** Writes made through the pool are outside the transaction, are not rolled back on failure, and are not protected against a repeat. This is the one rule services have to follow. The same transaction takes the outbox event (ADR-0007), so the request, its event and its idempotency record commit together.
- **The transaction, and its connection, are held for the whole request.** Requests waiting for a duplicate hold one too, up to `LockTimeout`. A handler that needs another connection from the pool, while enough duplicates wait to exhaust it, can block. Handlers use the transaction they are given and are expected to be short.
- **The response is sent after the commit.** If the commit fails the client gets a 500 and the request did not happen, never a success that was lost.
- **Responses are buffered in memory** until the transaction is decided. They are small JSON bodies.
- **The record is the first response, replayed.** `Idempotency-Replayed: true` tells the client it is not new. A replay carries the correlation ID of the request that repeats, not the one stored.
- **Keys stored before the scope was the subject have an empty one.** They answer no authenticated caller and block nobody, and expire within 24 hours. The cost is that a client who retries, after that change, a request made before it is not recognised, and its request runs again.
- **Operators with the same service account share their keys.** The subject of a token from client credentials is the client, not the person.
- **Only the middleware's methods are protected.** `GET`, `HEAD`, `OPTIONS` and `TRACE` pass through without a key. `PUT` and `DELETE` are idempotent by definition, but the middleware also covers them if a route uses it.
- **The body hash is over the raw bytes**, so a client that sends the same request with a different formatting is told the key was reused.
- **The table grows** with the requests, until `DeleteExpired` runs. An expired key is ignored in the meantime, so nothing depends on the delete.
