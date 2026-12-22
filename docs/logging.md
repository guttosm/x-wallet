# Logging

Each service writes one JSON line per thing that happened. With the lines of a request or a saga you can tell what was asked, what was decided and why, and where it failed, without a customer's data in any of them.

## What never goes in a log

- **No value of a request body**: no password, token, secret, name, e-mail, CPF, account id or amount. Only the names of the top-level fields are logged.
- **Money** is a `currency` and an `amount_band`: `under_100`, `100_to_1k`, `1k_to_10k` or `10k_and_over`.
- **People** are internal ids: `usr.id` (the `sub` of the token), `client.id`, and the ids of transfers, onboardings, wallets and events.
- **A validation error** names the field and the rule, never the value: `from: required`.

The totals of the ledger reconciliation are the exception. They are sums over all the books, and they are the alert ([ledger.md](ledger.md)).

As a second barrier, the logger writes `[REDACTED]` for any field named after a password, token, secret, authorization, CPF or e-mail. `TestLogsHoldNoCustomerData` runs real sign-ups and transfers and looks for their values in the logs of every service.

One limit: a client that sends a secret as the *name* of a field can have it logged, if it looks like a name. `X-Correlation-ID` is taken from the client only when it is a UUID; any other value is replaced by a new one, which the answer has.

## The lines

Every line has `time`, `level`, `msg`, `service`, `env` and `version`, and the ids its context has: `trace_id`, `span_id`, `correlation_id` and `saga_id`. `env` and `version` are read from `OTEL_RESOURCE_ATTRIBUTES` (`deployment.environment`, `service.version`), and are `local` and `dev` without it. `dd.trace_id` and `dd.span_id` link the line to its trace in Datadog.

| Line | Example of `msg` | Fields |
|---|---|---|
| Request | `POST /transfers 400 invalid_request` | `http.method`, `http.route`, `http.status_code`, `duration`, `error.code`, `error.kind`, `error.message`, `error.cause`, `http.request.content_type`, `http.request.body_bytes`, `http.request.fields`, `http.request.query_keys`, `usr.id`, `client.id` |
| Decision | `fraud.decision failure (daily_limit)` | `evt.name`, `evt.outcome`, `evt.reason`, the ids of what was decided, `currency`, `amount_band` |
| Message | `consume wallet.fraud.events handled` | `messaging.topic`, `messaging.partition`, `messaging.offset`, `messaging.consumer_group`, `event_id`, `event_type`, `attempt`, `outcome`, `duration` |
| Message tried again | `consume wallet.fraud.events retrying` | those of a message without `outcome` and `duration`, with `max_attempts`, `retry_in`, `error.cause` |
| Dependency failure | `keycloak create_user timeout` | `dependency.name`, `dependency.operation`, `duration`, `error.kind`, `error.cause` |

- `duration` and `retry_in` are in nanoseconds.
- `http.route` is the pattern, such as `/accounts/:id/balance`: the path itself has an account id. It is `unmatched` for a route that does not exist, which answers 404 with the code `route_not_found`.
- `error.kind` of a request is `validation`, `authentication`, `authorization`, `not_found`, `conflict`, `rate_limited`, `dependency` or `internal`.
- `error.cause` is the technical error. It is in the log only, never in the answer.
- `outcome` of a consumed message is `handled`, `duplicate`, `dead_lettered` or `failed`; of a published one, `published` or `failed`.
- `dead_letter_reason` is in the line of a `dead_lettered` message: `permanent` when trying again could not help, `retries_exhausted` when every attempt failed. `error.cause` has the error of the last one.
- The messages of a batch that could not be published share one line: `failed_count` out of `batch_size`, with the event and the `error.cause` of the first. It is a `WARN` when the service was stopping, and an `ERROR` otherwise.
- A panic in a request has the line `Panic recovered`, with the `stack` and only the type of the value, before its request line.
- A decision is logged after its transaction commits, so a change that was rolled back leaves no line.

The names are constants in `pkg/logger/fields.go`.

## Error responses

Every service answers an error with the same body:

```json
{"code": "invalid_request", "message": "Invalid request: from: required", "timestamp": "2026-12-22T15:03:11Z"}
```

`code` is stable, for programs, and is the `error.code` of the log line. `message` is for people and may change. The codes are in `pkg/middleware/codes.go`.

## Explain an error

![Animated walkthrough of a failed transfer, with the real commands, from the request to the log line with the reason.](images/troubleshooting.gif)

1. **Start from what the client has**: the `X-Correlation-ID` or `X-Trace-ID` header of the answer, or the id of the transfer or onboarding.
2. **Find the request line** by `correlation_id`. `error.code` and `error.message` say what was refused; `http.request.fields` says which fields came.
3. **If the request was accepted, follow the saga**: every line with its `saga_id`, in time order. The decision with `evt.outcome` `failure` has the reason in `evt.reason`.
4. **If the saga stopped halfway**, look at the last message line. `dead_lettered` has the cause; no line at all in the next service means the message was not consumed, so look at its consumer group in Kafka UI (<http://localhost:8090>).
5. **If a dependency failed**, look for `dependency.name` around that time.
6. **Reproduce it** with the shape you found: the same route, fields and account state, with made-up values ([requests.http](requests.http)).

## Reading the logs in MongoDB

The eight services write JSON lines to stdout and know nothing of MongoDB. Docker sends each line to Fluentd, which saves it in MongoDB, in the collection `logs` of the database `logs`.

```
services ──stdout──▶ Docker ──fluentd driver──▶ Fluentd ──▶ MongoDB
                        └── its own copy: docker compose logs
```

**Start.** Both are part of `make up`. `make infra-up` and `make test-e2e` do not start them; `docker compose up -d mongodb fluentd` adds them to a stack that runs. A service started with `make run` writes to the terminal only.

**Connect**, with the development user `logs` / `logs`:

```bash
docker exec -it x-wallet-mongodb mongosh "mongodb://logs:logs@localhost/logs"
```

From the host, for example in MongoDB Compass, the address is `mongodb://logs:logs@localhost:27017/logs`.

**Search:**

```js
// Everything a transfer did, across the services. An onboarding too: saga_id is its id
db.logs.find({ saga_id: "<transfer id>" }).sort({ time: 1 })

// One request, by the correlation id of its log lines
db.logs.find({ correlation_id: "<correlation id>" }).sort({ time: 1 })

// Why transfers and onboardings were refused
db.logs.find({ "evt.outcome": "failure" }).sort({ time: -1 }).limit(20)

// The last warnings and errors
db.logs.find({ level: { $in: ["WARN", "ERROR"] } }).sort({ time: -1 }).limit(20)

// One service in the last 15 minutes
db.logs.find({ service: "ledger-service", time: { $gt: new Date(Date.now() - 15 * 60 * 1000) } }).sort({ time: 1 })

// How many lines each service wrote
db.logs.aggregate([{ $group: { _id: "$service", lines: { $sum: 1 } } }])
```

`saga_id`, `correlation_id` and `trace_id` have an index, each with `time`.

**Fields.** `time` is a date. A name with dots is saved as nested objects, so `{ "evt.name": "fraud.decision" }` is a normal query. When a line has both `error` and `error.code`, the text of `error` is in `error.message`. A line that is not JSON is kept as text in `msg`. A Go panic that nothing recovered is many of them: one document per line of its output, so read them together, in `time` order.

**Retention.** MongoDB deletes a line 7 days after its `time`, with a TTL index. `deploy/mongodb/init.js` creates it, once, with the volume. To change it on a volume that exists, as the user `mongo` / `mongo`:

```bash
docker exec x-wallet-mongodb mongosh "mongodb://mongo:mongo@localhost/logs?authSource=admin" --eval \
  'db.runCommand({ collMod: "logs", index: { keyPattern: { time: 1 }, expireAfterSeconds: 3 * 24 * 60 * 60 } })'
```

**When MongoDB or Fluentd is down**, the services start and work as before, and `docker compose logs` still has their lines.

- MongoDB down: Fluentd keeps the lines in a volume, up to 64 MB, and writes them when MongoDB is back.
- Fluentd down: Docker keeps up to 65536 lines of each service in memory and tries again, at most a minute apart. Lines that wait are lost if the service stops meanwhile, and a few can be lost at the moment Fluentd stops. If the 65536 fill up, new lines are lost, in `docker compose logs` too.
