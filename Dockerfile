# One image definition for every service, in stages:
#
#   base       the Go toolchain and the settings every Go stage shares
#   deps       the modules of pkg and of the service, downloaded and verified
#   source     deps plus the code of pkg and of the service
#   test       go vet and the unit tests (no Docker needed)  docker build --target test --build-arg SERVICE=... .
#   build-one  the binary of SERVICE only
#   build-all  the binaries of every service, in one pass
#   runtime    distroless with the binary of SERVICE (default)  docker build --build-arg SERVICE=transfer-service .
#
# BuildKit builds only the stages the target needs: the default build never runs the tests.
#
# BUILD picks where the binary comes from:
#   one (default)  one image alone: compiles that service only.
#   all            every image at once, as docker compose build does, in CI too (docker-compose.yml
#                  sets it).
#                  build-all does not depend on SERVICE, so the eight builds share it and BuildKit
#                  runs it once: the dependencies the services share are compiled once, instead of
#                  eight go builds compiling the same packages side by side for every CPU.
#
# Both base images are pinned by digest, so the same commit builds the same image tomorrow.
# The digests are updated by Dependabot (.github/dependabot.yml). To do it by hand:
#   docker pull golang:1.27-alpine && docker image inspect golang:1.27-alpine --format '{{index .RepoDigests 0}}'

ARG BUILD=one

# ─── base ────────────────────────────────────────────────────────────────────────────────────────
FROM golang:1.27-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS base

# -mod=readonly makes the build fail, instead of changing go.mod, if it is out of date
ENV CGO_ENABLED=0 \
    GOOS=linux \
    GOFLAGS="-mod=readonly"

WORKDIR /src

# ─── deps ────────────────────────────────────────────────────────────────────────────────────────
FROM base AS deps

# Required: without it the COPY below fails with "/services/go.sum: not found"
ARG SERVICE

# Only the module files, so editing the code does not download the dependencies again.
# The shared module is referenced by each service through a replace directive.
COPY pkg/go.mod pkg/go.sum pkg/
COPY services/${SERVICE}/go.mod services/${SERVICE}/go.sum services/${SERVICE}/

WORKDIR /src/services/${SERVICE}

# The module cache and the build cache are BuildKit cache mounts: they stay in the builder, not in
# the image, and every service shares them. The services have nearly the same dependencies, so
# what one build downloaded and compiled the next ones only link.
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download && go mod verify

# ─── source ──────────────────────────────────────────────────────────────────────────────────────
FROM deps AS source

COPY pkg/ /src/pkg/
COPY services/${SERVICE}/ .

# ─── test ────────────────────────────────────────────────────────────────────────────────────────
# Only built when asked for with --target test. -short skips the testcontainers tests, which need
# Docker; those run in make test-integration.
FROM source AS test

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go vet ./... && go test -short -count=1 ./...

# ─── build-one ───────────────────────────────────────────────────────────────────────────────────
FROM source AS build-one

# Reproducible: -trimpath drops the build machine paths, -buildid= the build id, which would
# otherwise change the binary on every build. -s -w strip the symbol table and debug info.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -ldflags="-s -w -buildid=" -o /out/${SERVICE} ./cmd/${SERVICE}

# ─── build-all ───────────────────────────────────────────────────────────────────────────────────
# No SERVICE here: the stage is the same for every image, so a build of all of them runs it once.
# The services are built one after the other: each go build uses every CPU, and the packages the
# first one compiled are in the build cache for the next ones, which mostly only link.
FROM base AS build-all

COPY pkg/ pkg/
COPY services/ services/

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -e; \
    for dir in services/*/; do \
      service=$(basename "$dir"); \
      echo "go build $service"; \
      (cd "$dir" && go build -trimpath -ldflags="-s -w -buildid=" -o "/out/$service" "./cmd/$service"); \
    done

# ─── build ───────────────────────────────────────────────────────────────────────────────────────
FROM build-${BUILD} AS build

# ─── runtime ─────────────────────────────────────────────────────────────────────────────────────
# Distroless: the binary, CA certificates, time zone data and a non-root user. No shell, no
# package manager, nothing to exploit if the service is compromised, and nothing to patch but the binary.
# It is the last stage, so a build without --target produces it.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5 AS runtime

ARG SERVICE
LABEL org.opencontainers.image.title="${SERVICE}" \
      org.opencontainers.image.source="https://github.com/guttosm/x-wallet"

COPY --from=build /out/${SERVICE} /service

# The numeric id of the nonroot user, so an orchestrator can check it is not root
USER 65532:65532

EXPOSE 8080

# There is no wget in the image: the healthcheck is the service itself, called with an argument
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=5 CMD ["/service", "healthcheck"]

ENTRYPOINT ["/service"]
