# ─────────── Settings ───────────
SERVICES := transfer-service fraud-service ledger-service onboarding-service kyc-service identity-service wallet-service notification-service
MODULES  := pkg $(addprefix services/,$(SERVICES))
# Every package of the workspace. One `go test` invocation is one testcontainers session, so all
# modules share a single PostgreSQL container and their packages run in parallel.
PACKAGES := ./pkg/... $(foreach s,$(SERVICES),./services/$(s)/...)
SERVICE  ?= transfer-service
COMPOSE  := $(shell docker compose version > /dev/null 2>&1 && echo "docker compose" || echo "docker-compose")
DATADOG_FILES := -f docker-compose.yml -f docker-compose.datadog.yml
BUF      := docker run --rm -v "$(CURDIR)/pkg/contracts:/workspace" -w /workspace bufbuild/buf:1.75.0

# ─────────── Commands ───────────

## Run one service locally without Docker (make run SERVICE=ledger-service)
run:
	cd services/$(SERVICE) && go run ./cmd/$(SERVICE)

## Build every service binary into ./bin
build:
	@for s in $(SERVICES); do \
		echo "→ build $$s"; \
		(cd services/$$s && go build -o ../../bin/$$s ./cmd/$$s) || exit 1; \
	done

## Run every test with coverage (needs Docker for the testcontainers tests)
test:
	go test $(PACKAGES) -coverprofile=coverage.out

## Run only the unit tests (no Docker needed)
test-short:
	go list -m -f '{{.Dir}}/...' | xargs go test -short

## CI: unit tests with the race detector, then the domain coverage gate (no Docker needed)
test-unit:
	go list -m -f '{{.Dir}}/...' | xargs go test -short -race
	sh scripts/domain-coverage.sh 80

## CI: every test against real PostgreSQL and Kafka (testcontainers), then the migrations on a fresh database
test-integration:
	TESTCONTAINERS_RYUK_RECONNECTION_TIMEOUT=$${TESTCONTAINERS_RYUK_RECONNECTION_TIMEOUT:-5m} go test -race $(PACKAGES) -coverprofile=coverage.out
	go tool cover -func=coverage.out | tail -1
	bash scripts/check-migrations.sh

## Fail if the unit tests of the domain layer (internal/entity) cover less than 80%
test-domain:
	sh scripts/domain-coverage.sh 80

## End-to-end tests of both sagas against the Compose stack, which they start and seed.
test-e2e:
	$(COMPOSE) build
	cd tests && go test -tags e2e -count=1 -v -timeout 30m ./e2e/...

## Chaos tests: take services and Kafka down mid-saga, then check convergence
test-chaos:
	cd tests && go test -tags chaos -count=1 -v -timeout 30m ./chaos/...

## Load test with k6 in Docker. LOAD_RATE=20 LOAD_DURATION=1m LOAD_P95_MS=5000
test-load:
	cd tests && go test -tags load -count=1 -v -timeout 30m ./load/...

## View coverage report in terminal
coverage:
	go tool cover -func=coverage.out

## Format code (gofmt + gofumpt, assumes golangci-lint v2 is installed)
fmt:
	@for m in $(MODULES); do (cd $$m && golangci-lint fmt) || exit 1; done

## Tidy dependencies
tidy:
	@for m in $(MODULES) tests; do (cd $$m && go mod tidy) || exit 1; done

## Run linter (assumes golangci-lint v2 is installed)
lint:
	go list -m -f '{{.Dir}}/...' | xargs golangci-lint run --build-tags e2e,chaos,load

## CI: fail when a file is not formatted, without changing it (assumes golangci-lint v2)
fmt-check:
	go list -m -f '{{.Dir}}/...' | xargs golangci-lint fmt --diff

## Lint the event schemas and regenerate the Go code in pkg/contracts/gen (runs buf in Docker)
proto:
	$(BUF) format -w
	$(BUF) lint
	$(BUF) generate

## Enable the pre-commit hook that lints staged Go code
hooks:
	chmod +x .githooks/pre-commit
	git config core.hooksPath .githooks

## Docker: Build and run every service plus PostgreSQL, Kafka and Kafka UI
up:
	$(COMPOSE) up --build -d

## Docker: The stack plus the Datadog Agent; the services export OpenTelemetry to it (needs DD_API_KEY)
up-datadog:
	$(COMPOSE) $(DATADOG_FILES) up --build -d

## Docker: Stop the stack started with up-datadog
down-datadog:
	$(COMPOSE) $(DATADOG_FILES) down

## Docker: Run only PostgreSQL, Kafka and Kafka UI (to run services with `make run`)
infra-up:
	$(COMPOSE) up -d postgres postgres-setup kafka kafka-ui

## Docker: Open the demo accounts and deposit their initial balances (safe to run again)
seed:
	$(COMPOSE) run --rm ledger-service seed

## Docker: Stop and remove containers
down:
	$(COMPOSE) down

## Docker: Stop containers and delete the PostgreSQL and Kafka volumes
reset:
	$(COMPOSE) down -v

## Clean compiled files and coverage
clean:
	rm -rf bin
	rm -f coverage.out

.PHONY: up-datadog down-datadog run build test test-short test-unit test-integration fmt-check test-domain test-e2e test-chaos test-load coverage fmt tidy lint proto hooks up infra-up seed down reset clean
