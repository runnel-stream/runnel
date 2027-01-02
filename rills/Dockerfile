# syntax=docker/dockerfile:1
#
# The starter rills. One build stage compiles every rill; each image is a
# target, built from the repository root:
#   docker build -f rills/Dockerfile --target <rill> .
# make rills builds them all and adds the descriptor label. The Go rills
# share one build stage (duckdb, which needs cgo, and bigquery, kafka, mongodb
# and redis, Go modules of their own, have theirs); python,
# face-landmarks, pose-landmarks, shell, dbt and pytorch have their own images
# (shell: its Go runner on Debian with command-line tools; dbt: its Go runner
# on Python with dbt and git; pytorch: its Go runner on the official PyTorch
# image, built only by name).

FROM --platform=$BUILDPLATFORM golang:1.25 AS build
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -trimpath -ldflags=-s -o /out/ \
    ./rills/router ./rills/devnull ./rills/random ./rills/inline ./rills/mock \
    ./rills/js ./rills/filter ./rills/dedupe ./rills/json-map ./rills/json-split ./rills/csv-json ./rills/json-csv ./rills/parquet-json ./rills/json-parquet ./rills/decompress \
    ./rills/http ./rills/gcs-read ./rills/gcs-list ./rills/gcs-write ./rills/queue-push \
    ./rills/zip-list ./rills/zip-read ./rills/s3-read ./rills/s3-list ./rills/s3-write \
    ./rills/sql ./rills/shell ./rills/slack ./rills/sftp ./rills/pytorch ./rills/dbt \
    ./rills/email ./rills/elasticsearch ./rills/clickhouse \
    ./rills/sqs ./rills/pubsub

# The binaries live outside /runnel, where the operator mounts a node pod's
# shared volume (the shim and the config).
FROM gcr.io/distroless/static:nonroot AS router
COPY --from=build /out/router /usr/local/bin/router
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/router"]

FROM gcr.io/distroless/static:nonroot AS devnull
COPY --from=build /out/devnull /usr/local/bin/devnull
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/devnull"]

FROM gcr.io/distroless/static:nonroot AS random
COPY --from=build /out/random /usr/local/bin/random
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/random"]

FROM gcr.io/distroless/static:nonroot AS inline
COPY --from=build /out/inline /usr/local/bin/inline
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/inline"]

FROM gcr.io/distroless/static:nonroot AS mock
COPY --from=build /out/mock /usr/local/bin/mock
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/mock"]

FROM gcr.io/distroless/static:nonroot AS js
COPY --from=build /out/js /usr/local/bin/js
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/js"]

FROM gcr.io/distroless/static:nonroot AS filter
COPY --from=build /out/filter /usr/local/bin/filter
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/filter"]

FROM gcr.io/distroless/static:nonroot AS dedupe
COPY --from=build /out/dedupe /usr/local/bin/dedupe
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/dedupe"]

FROM gcr.io/distroless/static:nonroot AS json-map
COPY --from=build /out/json-map /usr/local/bin/json-map
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/json-map"]

FROM gcr.io/distroless/static:nonroot AS json-split
COPY --from=build /out/json-split /usr/local/bin/json-split
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/json-split"]

FROM gcr.io/distroless/static:nonroot AS csv-json
COPY --from=build /out/csv-json /usr/local/bin/csv-json
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/csv-json"]

FROM gcr.io/distroless/static:nonroot AS json-csv
COPY --from=build /out/json-csv /usr/local/bin/json-csv
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/json-csv"]

FROM gcr.io/distroless/static:nonroot AS parquet-json
COPY --from=build /out/parquet-json /usr/local/bin/parquet-json
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/parquet-json"]

FROM gcr.io/distroless/static:nonroot AS json-parquet
COPY --from=build /out/json-parquet /usr/local/bin/json-parquet
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/json-parquet"]

FROM gcr.io/distroless/static:nonroot AS decompress
COPY --from=build /out/decompress /usr/local/bin/decompress
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/decompress"]

FROM gcr.io/distroless/static:nonroot AS http
COPY --from=build /out/http /usr/local/bin/http
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/http"]

FROM gcr.io/distroless/static:nonroot AS gcs-read
COPY --from=build /out/gcs-read /usr/local/bin/gcs-read
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/gcs-read"]

FROM gcr.io/distroless/static:nonroot AS gcs-list
COPY --from=build /out/gcs-list /usr/local/bin/gcs-list
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/gcs-list"]

FROM gcr.io/distroless/static:nonroot AS gcs-write
COPY --from=build /out/gcs-write /usr/local/bin/gcs-write
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/gcs-write"]

FROM gcr.io/distroless/static:nonroot AS queue-push
COPY --from=build /out/queue-push /usr/local/bin/queue-push
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/queue-push"]

FROM gcr.io/distroless/static:nonroot AS zip-list
COPY --from=build /out/zip-list /usr/local/bin/zip-list
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/zip-list"]

FROM gcr.io/distroless/static:nonroot AS zip-read
COPY --from=build /out/zip-read /usr/local/bin/zip-read
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/zip-read"]

FROM gcr.io/distroless/static:nonroot AS s3-read
COPY --from=build /out/s3-read /usr/local/bin/s3-read
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/s3-read"]

FROM gcr.io/distroless/static:nonroot AS s3-list
COPY --from=build /out/s3-list /usr/local/bin/s3-list
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/s3-list"]

FROM gcr.io/distroless/static:nonroot AS s3-write
COPY --from=build /out/s3-write /usr/local/bin/s3-write
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/s3-write"]

FROM gcr.io/distroless/static:nonroot AS sql
COPY --from=build /out/sql /usr/local/bin/sql
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/sql"]

FROM gcr.io/distroless/static:nonroot AS slack
COPY --from=build /out/slack /usr/local/bin/slack
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/slack"]

FROM gcr.io/distroless/static:nonroot AS email
COPY --from=build /out/email /usr/local/bin/email
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/email"]

FROM gcr.io/distroless/static:nonroot AS elasticsearch
COPY --from=build /out/elasticsearch /usr/local/bin/elasticsearch
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/elasticsearch"]

FROM gcr.io/distroless/static:nonroot AS clickhouse
COPY --from=build /out/clickhouse /usr/local/bin/clickhouse
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/clickhouse"]

FROM gcr.io/distroless/static:nonroot AS sqs
COPY --from=build /out/sqs /usr/local/bin/sqs
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/sqs"]

FROM gcr.io/distroless/static:nonroot AS pubsub
COPY --from=build /out/pubsub /usr/local/bin/pubsub
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/pubsub"]

FROM gcr.io/distroless/static:nonroot AS sftp
COPY --from=build /out/sftp /usr/local/bin/sftp
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/sftp"]

# bigquery is its own Go module (rills/bigquery/go.mod, the root replaced by
# ../..): BigQuery's client brings Apache Arrow and newer golang.org/x modules
# than the root's.
FROM --platform=$BUILDPLATFORM golang:1.25 AS build-bigquery
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
COPY rills/bigquery/go.mod rills/bigquery/go.sum ./rills/bigquery/
RUN cd rills/bigquery && go mod download
COPY . .
RUN cd rills/bigquery && CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -trimpath -ldflags=-s -o /out/bigquery .

FROM gcr.io/distroless/static:nonroot AS bigquery
COPY --from=build-bigquery /out/bigquery /usr/local/bin/bigquery
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/bigquery"]

# kafka is its own Go module too (rills/kafka/go.mod), which keeps the Kafka
# client out of the root's.
FROM --platform=$BUILDPLATFORM golang:1.25 AS build-kafka
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
COPY rills/kafka/go.mod rills/kafka/go.sum ./rills/kafka/
RUN cd rills/kafka && go mod download
COPY . .
RUN cd rills/kafka && CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -trimpath -ldflags=-s -o /out/kafka .

FROM gcr.io/distroless/static:nonroot AS kafka
COPY --from=build-kafka /out/kafka /usr/local/bin/kafka
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/kafka"]

# mongodb is its own Go module too (rills/mongodb/go.mod), which keeps the MongoDB
# driver out of the root's.
FROM --platform=$BUILDPLATFORM golang:1.25 AS build-mongodb
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
COPY rills/mongodb/go.mod rills/mongodb/go.sum ./rills/mongodb/
RUN cd rills/mongodb && go mod download
COPY . .
RUN cd rills/mongodb && CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -trimpath -ldflags=-s -o /out/mongodb .

FROM gcr.io/distroless/static:nonroot AS mongodb
COPY --from=build-mongodb /out/mongodb /usr/local/bin/mongodb
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/mongodb"]

# redis is its own Go module too (rills/redis/go.mod), which keeps the Redis
# client out of the root's.
FROM --platform=$BUILDPLATFORM golang:1.25 AS build-redis
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
COPY rills/redis/go.mod rills/redis/go.sum ./rills/redis/
RUN cd rills/redis && go mod download
COPY . .
RUN cd rills/redis && CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -trimpath -ldflags=-s -o /out/redis .

FROM gcr.io/distroless/static:nonroot AS redis
COPY --from=build-redis /out/redis /usr/local/bin/redis
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/redis"]

# duckdb links DuckDB's C++ library (cgo). It is cross-compiled on the
# build machine's platform, on Debian bookworm to match the glibc of the
# distroless cc image: compiling it under emulation crashes the compiler.
# httpfs (S3, GCS and their secrets) is put into the image here: at run
# time DuckDB downloads no extension. DuckDB installs extensions only for
# the platform it runs on, and the image's binary cannot run here when the
# image is for another platform, so a second binary, built for the build
# machine, downloads httpfs for the image's platform (fetch-extensions; for
# its own platform it also loads it as a check).
FROM --platform=$BUILDPLATFORM golang:1.25-bookworm AS build-duckdb
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends g++ g++-x86-64-linux-gnu g++-aarch64-linux-gnu && rm -rf /var/lib/apt/lists/*
# It is its own Go module (rills/duckdb/go.mod, the root replaced by ../..).
WORKDIR /src
COPY go.mod go.sum ./
COPY rills/duckdb/go.mod rills/duckdb/go.sum ./rills/duckdb/
RUN cd rills/duckdb && go mod download
COPY . .
RUN case "$TARGETARCH" in amd64) t=x86_64-linux-gnu ;; arm64) t=aarch64-linux-gnu ;; *) echo "duckdb: no cross compiler for $TARGETARCH"; exit 1 ;; esac; \
    cd rills/duckdb && \
    CGO_ENABLED=1 go build -trimpath -ldflags=-s -o /tool/duckdb . && \
    CGO_ENABLED=1 GOOS=linux GOARCH=$TARGETARCH CC=$t-gcc CXX=$t-g++ go build -trimpath -ldflags=-s -o /out/duckdb . && \
    /tool/duckdb fetch-extensions /out/extensions linux_$TARGETARCH

FROM gcr.io/distroless/cc-debian12:nonroot AS duckdb
COPY --from=build-duckdb /out/duckdb /usr/local/bin/duckdb
COPY --from=build-duckdb /out/extensions /usr/local/lib/duckdb/extensions
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/duckdb"]

# python runs runner.py, which installs the config's packages into a venv
# under /tmp and then runs the config's code.
FROM python:3.12-slim AS python
RUN useradd --uid 65532 --user-group --no-create-home --home-dir /tmp --shell /usr/sbin/nologin rill
ENV HOME=/tmp PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
COPY rills/python/runner.py /usr/local/lib/runnel/runner.py
USER 65532:65532
ENTRYPOINT ["python3", "-u", "/usr/local/lib/runnel/runner.py"]

# shell's Go runner runs the config's script with bash or sh. The tools its
# docs name are all listed, also those the base image has. The packages are
# not version-pinned, as for face-landmarks.
FROM debian:trixie-slim AS shell
RUN apt-get update && apt-get install -y --no-install-recommends \
    bash coreutils curl jq gawk sed grep gzip tar unzip ca-certificates openssh-client git \
    && rm -rf /var/lib/apt/lists/*
RUN useradd --uid 65532 --user-group --no-create-home --home-dir /tmp --shell /usr/sbin/nologin rill
ENV HOME=/tmp
COPY --from=build /out/shell /usr/local/bin/shell
USER 65532:65532
WORKDIR /tmp
ENTRYPOINT ["/usr/local/bin/shell"]

# dbt's Go runner fetches a dbt project and runs dbt. constraints.txt pins
# every package. All have wheels for amd64 and arm64 but
# dbt-core-experimental-parser: its source package compiles nothing, but
# downloads the wheel for the platform from dbt's GitHub release and checks
# its SHA-256. ca-certificates is where the runner has PostgreSQL's
# certificates checked. The last RUN is the proof that dbt starts as the
# rill's user with both adapters. The apt packages are not version-pinned, as
# for face-landmarks.
FROM python:3.12-slim AS dbt
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates git && rm -rf /var/lib/apt/lists/*
RUN useradd --uid 65532 --user-group --no-create-home --home-dir /tmp --shell /usr/sbin/nologin rill
ENV HOME=/tmp PYTHONDONTWRITEBYTECODE=1
COPY rills/dbt/constraints.txt /usr/local/lib/runnel/constraints.txt
RUN pip install --no-cache-dir --disable-pip-version-check --only-binary=:all: --no-binary=dbt-core-experimental-parser \
    --constraint /usr/local/lib/runnel/constraints.txt \
    dbt-core==1.12.8 dbt-postgres==1.11.0 dbt-bigquery==1.12.5 && pip check
COPY --from=build /out/dbt /usr/local/bin/dbt-runner
USER 65532:65532
RUN DBT_SEND_ANONYMOUS_USAGE_STATS=false dbt --version && python3 -c 'import dbt.adapters.postgres, dbt.adapters.bigquery' \
    && test -s /etc/ssl/certs/ca-certificates.crt && rm -rf /tmp/.dbt
WORKDIR /tmp
ENTRYPOINT ["/usr/local/bin/dbt-runner"]

# face-landmarks runs face_landmarks.py: OpenCV decodes the video, MediaPipe
# Face Landmarker (CPU) finds the faces. The packages are pinned in
# requirements.txt and installed without their declared dependencies (see
# there). The model is fetched here, from a pinned URL (the model page's
# Hugging Face file at a fixed commit), and checked against its SHA-256 in
# the same step, so the rill needs no network at run time.
FROM python:3.12-slim AS face-landmarks
# libmediapipe.so links libEGL and libGLESv2 (its GPU path, unused on the
# CPU): without them it does not load. libgles2 and libglvnd0 are the
# libglvnd dispatchers; the libegl1 package would also pull in Mesa and LLVM
# (about 190 MB) for drivers never loaded, so only its dispatcher library,
# libEGL.so.1, is taken out of it, next to libglvnd0's.
# The apt packages are not version-pinned, on purpose: Debian's index is
# signed, and the base image is not digest-pinned either (as for python).
RUN apt-get update && apt-get install -y --no-install-recommends libglvnd0 libgles2 && \
    cd /tmp && apt-get download libegl1 && dpkg -x libegl1_*.deb egl && \
    lib="$(dirname "$(dpkg -L libglvnd0 | grep '/libGLdispatch\.so\.0$')")" && \
    cp -a egl/usr/lib/*/libEGL.so.1* "$lib/" && ldconfig && \
    rm -rf /tmp/egl /tmp/libegl1_*.deb /var/lib/apt/lists/*
RUN useradd --uid 65532 --user-group --no-create-home --home-dir /tmp --shell /usr/sbin/nologin rill
ENV HOME=/tmp PYTHONDONTWRITEBYTECODE=1 MPLBACKEND=Agg
COPY rills/face-landmarks/requirements.txt /usr/local/lib/runnel/requirements.txt
RUN pip install --no-cache-dir --disable-pip-version-check --no-deps --require-hashes --only-binary=:all: \
    -r /usr/local/lib/runnel/requirements.txt
RUN python3 - <<'PY'
import hashlib, sys, urllib.request
url = "https://huggingface.co/litert-community/MediaPipe-FaceLandmarker/resolve/cfb66f449dc5cb9f8dada3d52174d4cdae1c9ef1/face_landmarker.task"
want = "64184e229b263107bc2b804c6625db1341ff2bb731874b0bcc2fe6544e0bc9ff"
with urllib.request.urlopen(url, timeout=300) as r:
    data = r.read()
got = hashlib.sha256(data).hexdigest()
if got != want:
    sys.exit("face_landmarker.task: sha256 %s, want %s" % (got, want))
with open("/usr/local/lib/runnel/face_landmarker.task", "wb") as f:
    f.write(data)
PY
COPY rills/face-landmarks/face_landmarks.py /usr/local/lib/runnel/face_landmarks.py
USER 65532:65532
ENTRYPOINT ["python3", "-u", "/usr/local/lib/runnel/face_landmarks.py"]

# pose-landmarks runs pose_landmarks.py, face-landmarks' twin for the body
# (MediaPipe Pose Landmarker). The steps up to the packages are the same, for
# the reasons given there. The model ("full", float16, Apache 2.0) is fetched
# here from its versioned URL and checked against its SHA-256 in the same
# step, so the rill needs no network at run time.
FROM python:3.12-slim AS pose-landmarks
RUN apt-get update && apt-get install -y --no-install-recommends libglvnd0 libgles2 && \
    cd /tmp && apt-get download libegl1 && dpkg -x libegl1_*.deb egl && \
    lib="$(dirname "$(dpkg -L libglvnd0 | grep '/libGLdispatch\.so\.0$')")" && \
    cp -a egl/usr/lib/*/libEGL.so.1* "$lib/" && ldconfig && \
    rm -rf /tmp/egl /tmp/libegl1_*.deb /var/lib/apt/lists/*
RUN useradd --uid 65532 --user-group --no-create-home --home-dir /tmp --shell /usr/sbin/nologin rill
ENV HOME=/tmp PYTHONDONTWRITEBYTECODE=1 MPLBACKEND=Agg
COPY rills/pose-landmarks/requirements.txt /usr/local/lib/runnel/requirements.txt
RUN pip install --no-cache-dir --disable-pip-version-check --no-deps --require-hashes --only-binary=:all: \
    -r /usr/local/lib/runnel/requirements.txt
RUN python3 - <<'PY'
import hashlib, sys, urllib.request
url = "https://storage.googleapis.com/mediapipe-models/pose_landmarker/pose_landmarker_full/float16/1/pose_landmarker_full.task"
want = "5134a3aad27a58b93da0088d431f366da362b44e3ccfbe3462b3827a839011b1"
with urllib.request.urlopen(url, timeout=300) as r:
    data = r.read()
got = hashlib.sha256(data).hexdigest()
if got != want:
    sys.exit("pose_landmarker_full.task: sha256 %s, want %s" % (got, want))
with open("/usr/local/lib/runnel/pose_landmarker_full.task", "wb") as f:
    f.write(data)
PY
COPY rills/pose-landmarks/pose_landmarks.py /usr/local/lib/runnel/pose_landmarks.py
USER 65532:65532
ENTRYPOINT ["python3", "-u", "/usr/local/lib/runnel/pose_landmarks.py"]

# pytorch is linux/amd64 only (the Makefile's RILLS_AMD64). The constraints
# keep pip from putting another torch into the venv than the image's, which
# its CUDA libraries fit; they are read from what is installed, so the tag
# below is the one place that names a version (a test compares the docs).
# The last RUN is the proof that such a venv works as the rill's user.
FROM pytorch/pytorch:2.14.1-cuda12.6-cudnn9-runtime AS pytorch
USER root
RUN useradd --uid 65532 --user-group --no-create-home --home-dir /tmp --shell /usr/sbin/nologin rill
ENV HOME=/tmp PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
COPY rills/pytorch/constraints.py /tmp/constraints.py
RUN mkdir -p /usr/local/lib/runnel && python3 /tmp/constraints.py > /usr/local/lib/runnel/constraints.txt && rm /tmp/constraints.py
COPY --from=build /out/pytorch /usr/local/bin/pytorch
USER 65532:65532
RUN python3 -m venv --without-pip --system-site-packages /tmp/check \
    && /tmp/check/bin/python -m pip install --no-index --constraint /usr/local/lib/runnel/constraints.txt -- torch \
    && /tmp/check/bin/python -c 'import torch' && rm -rf /tmp/check
WORKDIR /tmp
ENTRYPOINT ["/usr/local/bin/pytorch"]
