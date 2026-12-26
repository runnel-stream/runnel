# syntax=docker/dockerfile:1
#
# One build stage compiles every binary (the console embeds the UI from
# the web stage); each image is a target:
#   docker build --target coordinator|operator|applier|console|shim|cli|broker|testprogs .
# The console's SQL sidecar has its own build stage (DuckDB needs cgo):
#   docker build --target query .
# Two more, for the credential compatibility matrix on kind only (make
# kind-up KIND_COMPAT=1; test/kind/credentials_test.go): broker-fake and
# compat.

# The console UI (web/), built once on the build platform: its output is
# platform-independent and embedded by runnel-console.
FROM --platform=$BUILDPLATFORM node:22-bookworm-slim@sha256:bb1bfa8eeb0ecbb463fc52f1b689d147b73f53cc57ab6cf0d22eb27504e27070 AS web
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
RUN npm ci
COPY web/ ./
COPY internal/params/testdata/sensitive_cases.json /src/internal/params/testdata/sensitive_cases.json
RUN npm run build && mkdir -p /out && cp -r /src/internal/console/ui/dist /out/dist

FROM --platform=$BUILDPLATFORM golang:1.25 AS build
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
COPY --from=web /out/dist/ ./internal/console/ui/dist/
RUN CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -trimpath -o /out/ ./cmd/... && \
    CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -trimpath -o /out/progs/ ./test/progs/... ./examples/embed/model

FROM gcr.io/distroless/static:nonroot AS coordinator
COPY --from=build /out/runnel-coordinator /runnel-coordinator
USER 65532:65532
ENTRYPOINT ["/runnel-coordinator"]

FROM gcr.io/distroless/static:nonroot AS operator
COPY --from=build /out/runnel-operator /runnel-operator
USER 65532:65532
ENTRYPOINT ["/runnel-operator"]

# One per environment namespace: applies the namespace's Bundle.
FROM gcr.io/distroless/static:nonroot AS applier
COPY --from=build /out/runnel-applier /runnel-applier
USER 65532:65532
ENTRYPOINT ["/runnel-applier"]

# The in-cluster console: makes each environment of a Project a namespace
# with its own applier.
FROM gcr.io/distroless/static:nonroot AS console
COPY --from=build /out/runnel-console /runnel-console
USER 65532:65532
ENTRYPOINT ["/runnel-console"]

# The init container of every node pod copies this binary into the pod; it
# runs with runAsNonRoot, which needs a numeric user.
FROM gcr.io/distroless/static:nonroot AS shim
COPY --from=build /out/runnel-shim /runnel-shim
USER 65532:65532
ENTRYPOINT ["/runnel-shim"]

# The credential broker: short-lived credentials for the pods of nodes
# that declare a need.
FROM gcr.io/distroless/static:nonroot AS broker
COPY --from=build /out/runnel-broker /runnel-broker
USER 65532:65532
ENTRYPOINT ["/runnel-broker"]

# runnel-query, the console's SQL sidecar over the run history, links
# DuckDB's C++ library (cgo). It is built on the build platform with the
# target's C and C++ compilers (amd64 or arm64), not under emulation: gcc
# crashes on DuckDB's bindings under qemu. Debian bookworm matches the
# glibc of the distroless cc image. It is its own Go
# module (query/go.mod, the root replaced by ..); DuckDB downloads no
# extension at run time (json and parquet are built in).
FROM --platform=$BUILDPLATFORM golang:1.25-bookworm AS build-query
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends g++ g++-x86-64-linux-gnu g++-aarch64-linux-gnu && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY go.mod go.sum ./
COPY query/go.mod query/go.sum ./query/
RUN cd query && go mod download
COPY . .
RUN case "$TARGETARCH" in amd64) t=x86_64-linux-gnu ;; arm64) t=aarch64-linux-gnu ;; *) echo "runnel-query: no cross compiler for $TARGETARCH"; exit 1 ;; esac; \
    cd query && CGO_ENABLED=1 GOOS=linux GOARCH=$TARGETARCH CC=$t-gcc CXX=$t-g++ \
    go build -trimpath -ldflags=-s -o /out/runnel-query ./cmd/runnel-query

FROM gcr.io/distroless/cc-debian12:nonroot AS query
COPY --from=build-query /out/runnel-query /runnel-query
USER 65532:65532
ENTRYPOINT ["/runnel-query"]

# The command-line tool runnel, for people and for pipeline nodes that push
# items to a queue (runnel queue push <queue> -f -). The binary is kept out
# of /runnel, where the operator mounts a node pod's shared volume (the
# shim, the token, the CA bundle and the config live under it).
FROM gcr.io/distroless/static:nonroot AS cli
COPY --from=build /out/runnel /usr/local/bin/runnel
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/runnel"]

# Test programs for the end-to-end tests (every command under test/progs:
# ctl, gen, ndckpt, orphan, otlpsink, probe, ticker, …, and the embedding
# example's model, examples/embed/model), on a base with a shell: the kind
# tests run otlpsink as their OTLP receiver and scraper, and read /proc of
# a node pod with its shell.
FROM busybox:1.36 AS testprogs
COPY --from=build /out/progs/ /usr/local/bin/

# The test build of the broker (build tag brokerfake): with --fake-ttl it
# mints made-up credentials that expire soon (broker.FakeMinters). For the
# credential compatibility matrix on kind only; never deployed elsewhere.
FROM build AS build-fake
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -trimpath -tags brokerfake -o /out/runnel-broker-fake ./cmd/runnel-broker && \
    CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -trimpath -o /out/credcompat ./test/compat

FROM gcr.io/distroless/static:nonroot AS broker-fake
COPY --from=build-fake /out/runnel-broker-fake /runnel-broker
USER 65532:65532
ENTRYPOINT ["/runnel-broker"]

# The clients of the credential compatibility matrix (test/compat): Python
# with boto3 and google-auth (compat.py), AWS CLI v2, the gcloud CLI, and
# credcompat (AWS SDK for Go v2, golang.org/x/oauth2/google, and the loop
# that runs the CLIs). The clients are the current releases at build time:
# the matrix tests what users install.
FROM python:3.12-slim-bookworm AS compat
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl unzip && \
    case "$TARGETARCH" in amd64) a=x86_64; g=x86_64 ;; arm64) a=aarch64; g=arm ;; *) echo "no clients for $TARGETARCH"; exit 1 ;; esac && \
    curl -fsSL -o /tmp/awscli.zip "https://awscli.amazonaws.com/awscli-exe-linux-$a.zip" && \
    unzip -q /tmp/awscli.zip -d /tmp && /tmp/aws/install && \
    curl -fsSL -o /tmp/gcloud.tgz "https://dl.google.com/dl/cloudsdk/channels/rapid/downloads/google-cloud-cli-linux-$g.tar.gz" && \
    tar -xzf /tmp/gcloud.tgz -C /opt && \
    CLOUDSDK_PYTHON=python3 /opt/google-cloud-sdk/install.sh --quiet --usage-reporting=false --path-update=false --command-completion=false && \
    rm -rf /opt/google-cloud-sdk/.install/.backup /opt/google-cloud-sdk/platform/bundledpythonunix && \
    pip install --no-cache-dir boto3 google-auth requests && \
    apt-get purge -y unzip && apt-get autoremove -y && rm -rf /var/lib/apt/lists/* /tmp/*
COPY test/compat/compat.py /usr/local/lib/compat/compat.py
COPY --from=build-fake /out/credcompat /usr/local/bin/credcompat
# gcloud keeps its configuration, and the clients their caches, under a
# writable HOME; the gcloud CLI runs on the image's Python.
ENV PATH=/opt/google-cloud-sdk/bin:$PATH \
    HOME=/tmp \
    CLOUDSDK_CONFIG=/tmp/gcloud \
    CLOUDSDK_PYTHON=python3 \
    CLOUDSDK_CORE_DISABLE_PROMPTS=1 \
    AWS_REGION=us-east-1
USER 65532:65532
