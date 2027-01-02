MINIO_PORT ?= 9000
# Per-package limit of the ordinary suite. go test's default is 10m and
# test/e2e alone takes about 8 of them on a loaded machine.
TEST_TIMEOUT ?= 20m

CONTROLLER_GEN := $(CURDIR)/bin/controller-gen
CONTROLLER_TOOLS_VERSION ?= v0.20.1
SETUP_ENVTEST  := $(CURDIR)/bin/setup-envtest
ENVTEST_VERSION ?= release-0.23
# The API server version is pinned in one file, read by the tests as well.
ENVTEST_K8S_VERSION := $(shell cat $(CURDIR)/test/envtest/k8s-version)

# Images built by `make images`, tagged dev: docker build --target <name>
# produces runnel-<name>:dev.
IMAGE_TARGETS := coordinator operator applier console shim cli testprogs
IMAGE_TARGETS += broker
# The console's SQL sidecar (query/, its own module, DuckDB with cgo).
IMAGE_TARGETS += query
# KIND_COMPAT=1 adds the images of the credential compatibility matrix
# (test/kind/credentials_test.go; make test-kind-credentials): the test
# build of the broker, broker-fake, and the clients, compat (Python, AWS
# CLI v2, the gcloud CLI: about 1 GB). make kind-up KIND_COMPAT=1 builds and
# loads them; without it they are neither built nor loaded.
ifeq ($(KIND_COMPAT),1)
IMAGE_TARGETS += broker-fake compat
endif
IMAGE_TAG ?= dev

.PHONY: test test-s3 build minio generate manifests install-manifests envtest controller-gen images manifests-check \
	kind-up kind-load kind-down kind-guard test-kind test-kind-nodes test-kind-credentials test-kind-history test-kind-cost test-kind-hardening measure-kind soak-kind \
	images-push rills rills-push test-query web test-web

test:
	go test -timeout $(TEST_TIMEOUT) ./...
	cd rills/duckdb && go test -timeout $(TEST_TIMEOUT) ./...
	cd rills/bigquery && go test -timeout $(TEST_TIMEOUT) ./...
	cd rills/kafka && go test -timeout $(TEST_TIMEOUT) ./...
	cd rills/mongodb && go test -timeout $(TEST_TIMEOUT) ./...
	cd rills/redis && go test -timeout $(TEST_TIMEOUT) ./...
	cd query && go test -timeout $(TEST_TIMEOUT) ./...
	@if command -v node >/dev/null 2>&1; then $(MAKE) test-web; else echo "node not on PATH: skipping test-web"; fi

# The console UI (web/, React and Vite): builds into internal/console/ui/dist,
# which runnel-console embeds. A build overwrites the committed placeholder
# dist/index.html; never commit the built file.
web:
	cd web && npm ci && npm run build

test-web:
	cd web && npm ci && npm test -- --run

# The runnel-query sidecar: its own module, with cgo (DuckDB).
test-query:
	cd query && go test ./...

# Requires a MinIO server on MINIO_PORT (see `make minio`).
test-s3:
	RUNNEL_TEST_S3_ENDPOINT=http://127.0.0.1:$(MINIO_PORT) go test -timeout $(TEST_TIMEOUT) ./...

# Builds every binary under cmd/ (the coordinator, the operator and the
# shim) into bin/.
build:
	@mkdir -p bin
	@if [ -n "$$(go list ./cmd/... 2>/dev/null)" ]; then go build -o bin/ ./cmd/...; else echo "no binaries under cmd/"; fi

# Runs the local minio binary (Docker is not used).
minio:
	@mkdir -p bin/minio-data
	MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin \
		minio server bin/minio-data --address 127.0.0.1:$(MINIO_PORT)

# Installs controller-gen into bin/, at the version matching the Kubernetes
# libraries in go.mod.
controller-gen:
	@mkdir -p bin
	@test -x $(CONTROLLER_GEN) || GOBIN=$(CURDIR)/bin go install sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_TOOLS_VERSION)

# Generates deepcopy methods for the API types.
generate: controller-gen
	$(CONTROLLER_GEN) object paths=./api/...

# Generates the CRD manifests into deploy/crd and copies them into
# deploy/base/crd, where kustomize can read them.
manifests: controller-gen
	$(CONTROLLER_GEN) crd paths=./api/... output:crd:artifacts:config=deploy/crd
	rm -rf deploy/base/crd && mkdir -p deploy/base/crd && cp deploy/crd/*.yaml deploy/base/crd/
	go run ./internal/install/manifestgen/gen

# Renders the manifests `runnel install` embeds (internal/install/manifests)
# from deploy/base, deploy/dev and deploy/gcs with `kubectl kustomize`
# (client-side, no cluster). Run after changing anything under deploy/.
install-manifests:
	go run ./internal/install/manifestgen/gen

# Installs setup-envtest into bin/, downloads the API server binaries and
# prints their path. Tests find them through KUBEBUILDER_ASSETS or, when that
# is unset, through bin/setup-envtest.
envtest:
	@mkdir -p bin
	@test -x $(SETUP_ENVTEST) || GOBIN=$(CURDIR)/bin go install sigs.k8s.io/controller-runtime/tools/setup-envtest@$(ENVTEST_VERSION)
	@$(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) --bin-dir $(CURDIR)/bin/envtest -p path

# BUILD_CACHE_MAX, when set (10GB, say), caps Docker's build cache before
# the images are built: the cache grows by gigabytes with each rebuild and
# fills a small Docker VM's disk. It prunes build cache only (no images, no
# volumes), and of every project using this Docker, so it is off unless
# set, here or in local.mk (not in git).
-include local.mk
BUILD_CACHE_MAX ?=

# Builds the images of IMAGE_TARGETS from the Dockerfile.
images:
	@if [ -n "$(BUILD_CACHE_MAX)" ]; then docker builder prune -f --max-used-space $(BUILD_CACHE_MAX) | tail -1; fi
	@for t in $(IMAGE_TARGETS); do \
		docker build --target $$t -t runnel-$$t:$(IMAGE_TAG) . || exit 1; \
	done

# The engine's images as `runnel install` and `runnel up` pull them
# (internal/install, DefaultRegistry), and the platforms each is built for.
PUSH_TARGETS     := operator coordinator console applier shim broker query
IMAGES_REGISTRY  := ghcr.io/runnel-stream
IMAGES_PLATFORMS := linux/amd64,linux/arm64
IMAGES_VERSION   ?=
IMAGES_COMMIT     = $(shell git rev-parse --short HEAD)

# PUSH_REFUSE stops make before the first build, also under make -n: a
# released CLI asks for its version without the v, and the tag of a commit
# must hold what that commit holds.
PUSH_REFUSE = $(if $(strip $(IMAGES_VERSION)),,$(error images-push: give IMAGES_VERSION, for example IMAGES_VERSION=0.1.0)) \
	$(if $(filter v%,$(IMAGES_VERSION)),$(error images-push: write IMAGES_VERSION without the leading v)) \
	$(if $(IMAGES_COMMIT),,$(error images-push: git names no commit)) \
	$(if $(shell git status --porcelain 2>&1),$(error images-push: the working tree has changes; commit them first))

# PUSH_IMAGE is the recipe line that builds and pushes the target $(1).
define PUSH_IMAGE
	docker buildx build --platform $(IMAGES_PLATFORMS) --target $(1) -t $(IMAGES_REGISTRY)/runnel-$(1):$(IMAGES_VERSION) -t $(IMAGES_REGISTRY)/runnel-$(1):$(IMAGES_COMMIT) --push .

endef

# Builds the engine's images for both platforms and pushes them, tagged with
# the version and the commit (needs docker buildx and a login to ghcr.io). A
# version pushed before is overwritten. It stops at the first failure;
# running it again is safe.
images-push:
	$(PUSH_REFUSE)
	$(foreach t,$(PUSH_TARGETS),$(call PUSH_IMAGE,$(t)))

# The starter rills under rills/, each a target of rills/Dockerfile, tagged
# $(RILL_REGISTRY)/<name>:<version> from its descriptor and labelled
# stream.runnel.descriptor with the descriptor (rills/label checks it).
RILLS := router devnull random inline mock \
	js python filter dedupe json-map json-split csv-json json-csv parquet-json json-parquet decompress \
	http gcs-read gcs-list gcs-write queue-push duckdb \
	zip-list zip-read face-landmarks pose-landmarks s3-read s3-list s3-write sql shell slack sftp bigquery dbt kafka email \
	mongodb redis elasticsearch clickhouse sqs pubsub
# Rills whose image is linux/amd64 only and gigabytes large: in no default
# list, built and pushed by name (make rills RILLS=pytorch, make rills-push
# RILLS=pytorch), and never for kind.
RILLS_AMD64 := pytorch
RILL_REGISTRY ?= ghcr.io/runnel-stream
RILL_PLATFORMS ?= linux/amd64,linux/arm64
RILL_LABEL := $(CURDIR)/bin/rill-label

$(RILL_LABEL): $(wildcard rills/label/*.go internal/pipeline/*.go internal/rills/*.go)
	@mkdir -p bin
	go build -o $@ ./rills/label

# RILL_BUILD builds the rills $(1) for this machine's platform (those of
# RILLS_AMD64 for linux/amd64) into the local Docker, tagged
# $(2)/<name>:<version>, and with $(3) = push pushes each. A canned recipe
# line, shared by rills and kind-up (no kind target may invoke a sub-make).
RILL_BUILD = for r in $(1); do \
		label="$$($(RILL_LABEL) rills/$$r)" && version="$$($(RILL_LABEL) -version rills/$$r)" || exit 1; \
		case " $(RILLS_AMD64) " in *" $$r "*) platform="--platform linux/amd64" ;; *) platform= ;; esac; \
		docker build -f rills/Dockerfile --target $$r $$platform \
			--label stream.runnel.descriptor="$$label" \
			-t $(2)/$$r:$$version . || exit 1; \
		if [ "$(3)" = push ]; then docker push $(2)/$$r:$$version || exit 1; fi; \
	done

# Builds the images for this machine's platform into the local Docker
# (make rills RILLS='devnull random' RILL_REGISTRY=... for some of them).
rills: $(RILL_LABEL)
	@if [ -n "$(BUILD_CACHE_MAX)" ]; then docker builder prune -f --max-used-space $(BUILD_CACHE_MAX) | tail -1; fi
	@$(call RILL_BUILD,$(RILLS),$(RILL_REGISTRY))

# Builds the images for RILL_PLATFORMS (those of RILLS_AMD64 for linux/amd64
# only) and pushes them to RILL_REGISTRY (needs docker buildx and a login to
# the registry).
rills-push: $(RILL_LABEL)
	@for r in $(RILLS); do \
		label="$$($(RILL_LABEL) rills/$$r)" && version="$$($(RILL_LABEL) -version rills/$$r)" || exit 1; \
		case " $(RILLS_AMD64) " in *" $$r "*) platforms=linux/amd64 ;; *) platforms="$(RILL_PLATFORMS)" ;; esac; \
		docker buildx build -f rills/Dockerfile --target $$r --platform $$platforms \
			--label stream.runnel.descriptor="$$label" \
			-t $(RILL_REGISTRY)/$$r:$$version --push . || exit 1; \
	done

# Renders deploy/base and deploy/dev with `kubectl kustomize` (client-side,
# no cluster) and checks the result, and fails when the manifests `runnel
# install` embeds are stale (run `make install-manifests`).
manifests-check:
	go test ./deploy/
	go run ./internal/install/manifestgen/gen -check

# End-to-end tests on kind (test/kind). SAFETY: the developer machine's
# default kubectl context may be a real cluster. Every kubectl command here
# names the kind kubeconfig and context explicitly, kind create, export and
# delete name the kubeconfig (kind load and kind get clusters read none), and
# KUBECONFIG is exported as the same file for these targets, so nothing can
# fall back to ~/.kube/config.
KIND_CLUSTER    := runnel-e2e
KIND_CONTEXT    := kind-$(KIND_CLUSTER)
# override: a command-line KIND_KUBECONFIG=... cannot redirect the rm -f of
# kind-up and kind-down to another file (~/.kube/config). Every shell use
# is quoted, so a path with spaces stays one word.
override KIND_KUBECONFIG := $(CURDIR)/bin/kind-kubeconfig
KUBECTL_KIND    := kubectl --kubeconfig '$(KIND_KUBECONFIG)' --context $(KIND_CONTEXT)
KIND_OVERLAY    := test/kind/overlay
# Images the node would pull from the internet, pulled by the node itself
# during set-up so that the tests do not depend on the network afterwards:
# the base of the test pipelines (also the dev MinIO's bucket init
# container) and the MinIO image deploy/dev pins by digest. They are not
# loaded with `kind load`: that fails for a multi-platform image when Docker
# uses the containerd image store, and a loaded image cannot be found by
# digest.
KIND_PULLED_IMAGES = busybox:1.36 $(shell sed -n 's/^ *image: *\(cgr\.dev\/chainguard\/minio@[^ ]*\).*/\1/p' deploy/dev/minio.yaml)
# The control-plane node, where MinIO keeps its data (the soak's disk
# check). The images are pulled on every node of the cluster.
KIND_NODE          = $(KIND_CLUSTER)-control-plane
KIND_RUNNEL_IMAGES  = $(foreach t,$(IMAGE_TARGETS),runnel-$(t):$(IMAGE_TAG))
# The whole suite outgrew 90m once TestHistoryEndToEnd (about 8 min) was
# added: it timed out inside TestPodKillChaos.
KIND_TEST_TIMEOUT ?= 150m
# The node-loss tests (make test-kind-nodes) take about 130 min in all and
# are run in parts: KIND_NODES_RUN is the go test -run pattern of the part
# (make test-kind-nodes KIND_NODES_RUN='TestNodeLossRecovery/replay'). It
# is passed in single quotes, so it may hold | and / but no single quote;
# write $$ for a $ (make expands the value).
KIND_NODES_TIMEOUT ?= 180m
KIND_NODES_RUN     ?= TestNodeLoss|TestNodeBlip
# Cold start: MinIO, the coordinator's store wait (up to
# 2 min plus its startup probe) and the operator.
KIND_WAIT ?= 5m

# The local registry of the kind tests (test/kind/rills_test.go): registry:2
# in the Docker container $(KIND_REGISTRY), published on
# 127.0.0.1:$(KIND_REGISTRY_PORT) of the Docker host (where kind-up pushes
# $(KIND_RILLS) as localhost:$(KIND_REGISTRY_PORT)/rills/<name>:<version>)
# and joined to the kind network. Pods and the nodes' containerd reach it
# at <its kind address>:5000, a private address, which the console's
# registry client reads over plain HTTP because the registry is marked
# insecure (test/kind/rills_test.go); containerd is told the same by a
# hosts.toml under /etc/containerd/certs.d of every node, for that address
# and for localhost:$(KIND_REGISTRY_PORT). kind-up writes the in-cluster
# address to $(KIND_REGISTRY_FILE) for the tests. Images are pushed only
# here, never to another registry.
KIND_REGISTRY       := $(KIND_CLUSTER)-registry
KIND_REGISTRY_PORT  := 5001
KIND_REGISTRY_IMAGE := registry:2
KIND_REGISTRY_FILE  := $(CURDIR)/bin/kind-registry
KIND_RILLS          := devnull random zip-list zip-read
# KIND_HEAVY=1 adds the rills too large to build and push on every kind-up:
# face-landmarks (about 670 MB). make kind-up KIND_HEAVY=1 pushes them;
# without it TestZipRillsOnKind skips its face-landmarks part.
KIND_RILLS_HEAVY    := face-landmarks
ifeq ($(KIND_HEAVY),1)
KIND_RILLS          += $(KIND_RILLS_HEAVY)
endif

# The guard of the kind tests (test/kind/guard.go): the kubeconfig must
# exist, its current context must be $(KIND_CONTEXT) and its API server a
# loopback address. Every target that talks to the cluster runs it first.
KIND_GUARD := go run ./test/kind/guardcmd '$(KIND_KUBECONFIG)'

kind-up kind-load kind-down kind-guard test-kind test-kind-nodes test-kind-credentials test-kind-history test-kind-cost test-kind-hardening measure-kind soak-kind: export KUBECONFIG := $(KIND_KUBECONFIG)

kind-guard:
	@$(KIND_GUARD)

# Loads the four Runnel images into every node of the kind cluster (kind
# load does all nodes) and has every node pull the others. A canned recipe
# shared by kind-load and kind-up: no kind target may invoke a sub-make, as
# `make -n` would execute that recipe line for real.
define KIND_LOAD
@for i in $(KIND_RUNNEL_IMAGES); do \
	kind load docker-image --name $(KIND_CLUSTER) $$i || exit 1; \
done
@nodes=$$(kind get nodes --name $(KIND_CLUSTER)) || exit 1; \
if [ -z "$$nodes" ]; then echo "kind cluster $(KIND_CLUSTER) has no nodes"; exit 1; fi; \
for n in $$nodes; do \
	for i in $(KIND_PULLED_IMAGES); do \
		docker exec $$n crictl pull $$i || exit 1; \
	done; \
done
endef

# Creates the cluster (unless it exists), builds and loads the images,
# refuses an existing cluster without the worker node of
# test/kind/kind-config.yaml (kind cannot add a node to a running cluster),
# removes the control-plane's NoSchedule taint should it carry one (the
# config registers it without; the system and the test pipelines run
# there), waits for every node, the worker included, to be Ready,
# applies the kind overlay of deploy/dev (with the tests' OTLP receiver in
# runnel-otel) and waits for everything to run. On an existing cluster the
# dev MinIO is restarted first, so that every suite starts with an empty
# store (its data is an emptyDir, and suites left on a long-lived cluster
# once filled the node's disk), and the OTLP receiver is restarted, so that
# it runs the image just loaded and holds no old spans.
# The kubeconfig is written afresh, so it only ever holds the kind context
# (kind export merges into an existing file), and is guarded before any
# kubectl. When the Deployments existed before the apply (an existing
# cluster), the operator and the coordinator are restarted so that they run
# the images just loaded. The operator is waited for before the
# coordinator: the coordinator's pods start only once the operator has
# written their serving certificate. On a failed wait it prints the pods
# and recent events of the Deployment's namespace.
kind-up: images $(RILL_LABEL)
	@mkdir -p bin
	@rm -f '$(KIND_KUBECONFIG)'
	@running=$$(docker inspect -f '{{.State.Running}}' $(KIND_REGISTRY) 2>/dev/null); \
	if [ "$$running" = false ]; then \
		echo "kind-up: starting the local registry $(KIND_REGISTRY)"; docker start $(KIND_REGISTRY) >/dev/null || exit 1; \
	elif [ -z "$$running" ]; then \
		echo "kind-up: creating the local registry $(KIND_REGISTRY) on 127.0.0.1:$(KIND_REGISTRY_PORT)"; \
		docker run -d --restart=always --name $(KIND_REGISTRY) -p 127.0.0.1:$(KIND_REGISTRY_PORT):5000 $(KIND_REGISTRY_IMAGE) >/dev/null || exit 1; \
	fi
	@if kind get clusters | grep -qx '$(KIND_CLUSTER)'; then \
		echo "kind cluster $(KIND_CLUSTER) exists"; \
		nodes=$$(kind get nodes --name $(KIND_CLUSTER)) || { echo "kind get nodes --name $(KIND_CLUSTER) failed"; exit 1; }; \
		if ! echo "$$nodes" | grep -qx '$(KIND_CLUSTER)-worker'; then \
			echo 'the cluster has no worker node: run "make kind-down kind-up" once'; exit 1; \
		fi; \
		kind export kubeconfig --name $(KIND_CLUSTER) --kubeconfig '$(KIND_KUBECONFIG)'; \
	else \
		kind create cluster --name $(KIND_CLUSTER) --config test/kind/kind-config.yaml \
			--kubeconfig '$(KIND_KUBECONFIG)' --wait $(KIND_WAIT); \
	fi
	@$(KIND_GUARD)
	@taints=$$($(KUBECTL_KIND) get node $(KIND_NODE) -o jsonpath='{range .spec.taints[*]}{.key}:{.effect}{"\n"}{end}') || exit 1; \
	if echo "$$taints" | grep -qx 'node-role.kubernetes.io/control-plane:NoSchedule'; then \
		echo "kind-up: removing the control-plane taint from $(KIND_NODE)"; \
		$(KUBECTL_KIND) taint node $(KIND_NODE) node-role.kubernetes.io/control-plane:NoSchedule- || exit 1; \
	fi
	$(KIND_LOAD)
	@if [ "$$(docker inspect -f '{{json .NetworkSettings.Networks.kind}}' $(KIND_REGISTRY))" = null ]; then \
		docker network connect kind $(KIND_REGISTRY) || exit 1; \
	fi; \
	ip=$$(docker inspect -f '{{(index .NetworkSettings.Networks "kind").IPAddress}}' $(KIND_REGISTRY)); \
	if [ -z "$$ip" ]; then echo "kind-up: $(KIND_REGISTRY) has no address on the kind network"; exit 1; fi; \
	nodes=$$(kind get nodes --name $(KIND_CLUSTER)) || exit 1; \
	for n in $$nodes; do \
		for h in localhost:$(KIND_REGISTRY_PORT) $$ip:5000; do \
			docker exec $$n mkdir -p /etc/containerd/certs.d/$$h || exit 1; \
			printf '[host."http://%s:5000"]\n' $$ip | docker exec -i $$n sh -c "cat > /etc/containerd/certs.d/$$h/hosts.toml" || exit 1; \
		done; \
	done; \
	printf '%s:5000\n' $$ip > '$(KIND_REGISTRY_FILE)'; \
	echo "kind-up: the local registry is $$ip:5000 in the cluster"
	@$(call RILL_BUILD,$(KIND_RILLS),localhost:$(KIND_REGISTRY_PORT)/rills,push)
	$(KUBECTL_KIND) wait --for=condition=Ready node --all --timeout=$(KIND_WAIT)
	@k() { $(KUBECTL_KIND) -n runnel-system "$$@"; }; \
	o() { $(KUBECTL_KIND) -n runnel-otel "$$@"; }; \
	existed=; k get deployment/runnel-operator deployment/runnel-coordinator >/dev/null 2>&1 && existed=1; \
	sink=; o get deployment/otlpsink >/dev/null 2>&1 && sink=1; \
	$(KUBECTL_KIND) apply -f deploy/base/namespace.yaml || exit 1; \
	if ! k get secret/runnel-console >/dev/null 2>&1; then \
		echo "kind-up: creating secret/runnel-console with a random token"; \
		tok=$$(openssl rand -hex 32) && [ $${#tok} -eq 64 ] || { echo "kind-up: openssl rand -hex 32 failed"; exit 1; }; \
		printf %s "$$tok" | k create secret generic runnel-console --from-file=token=/dev/stdin || exit 1; \
	fi; \
	echo "$(KUBECTL_KIND) apply -k $(KIND_OVERLAY)"; \
	$(KUBECTL_KIND) apply -k $(KIND_OVERLAY) || exit 1; \
	fail() { echo "kind-up: $$1 is not ready; pods and recent events of $$2:"; \
		$(KUBECTL_KIND) -n $$2 get pods -o wide; $(KUBECTL_KIND) -n $$2 get events --sort-by=.lastTimestamp | tail -n 40; exit 1; }; \
	if [ -n "$$existed" ]; then \
		k rollout restart deployment/minio || exit 1; \
		k rollout status deployment/minio --timeout=$(KIND_WAIT) || fail deployment/minio runnel-system; \
		k rollout restart deployment/runnel-coordinator deployment/runnel-operator || exit 1; \
		if k get deployment/runnel-console >/dev/null 2>&1; then \
			k rollout restart deployment/runnel-console || exit 1; \
			k rollout status deployment/runnel-console --timeout=$(KIND_WAIT) || fail deployment/runnel-console runnel-system; \
		fi; \
	fi; \
	if [ -n "$$sink" ]; then o rollout restart deployment/otlpsink || exit 1; fi; \
	k rollout status deployment/minio --timeout=$(KIND_WAIT) || fail deployment/minio runnel-system; \
	k rollout status deployment/runnel-operator --timeout=$(KIND_WAIT) || fail deployment/runnel-operator runnel-system; \
	k rollout status deployment/runnel-coordinator --timeout=$(KIND_WAIT) || fail deployment/runnel-coordinator runnel-system; \
	o rollout status deployment/otlpsink --timeout=$(KIND_WAIT) || fail deployment/otlpsink runnel-otel

# Loads the images into an existing cluster and restarts nothing. `make
# kind-up` on an existing cluster also reloads them and restarts MinIO (an
# empty store), the operator, the coordinator, the console and the OTLP
# receiver.
kind-load:
	$(KIND_LOAD)

# Runs the kind tests. They refuse to start unless bin/kind-kubeconfig is
# the kind cluster's (test/kind/guard.go). -count=1: the results depend on
# the cluster, so they are never cached.
# The node-loss tests are skipped here: make test-kind-nodes runs them.
# They also skip themselves unless RUNNEL_KIND_NODELOSS=1; the -skip stays
# so that a shell that exports that variable does not start 130 min of
# node kills under this target's timeout, and it keeps the output short.
# KIND_RUN, when set, is the go test -run pattern of the tests to run
# (make test-kind KIND_RUN='TestHardening|TestParams'); quoted as
# KIND_NODES_RUN is.
KIND_RUN ?=
test-kind: kind-guard
	go test -tags kind ./test/kind/ -count=1 -timeout $(KIND_TEST_TIMEOUT) -v -skip 'TestNodeLoss|TestNodeBlip' $(if $(KIND_RUN),-run '$(KIND_RUN)')

# Runs the node-loss tests (test/kind, TestNodeLoss* and TestNodeBlip*),
# which kill and restart the worker node runnel-e2e-worker, or the part of
# them KIND_NODES_RUN selects. test-kind skips them. They run only with
# RUNNEL_KIND_NODELOSS=1, which this target sets.
test-kind-nodes: kind-guard
	RUNNEL_KIND_NODELOSS=1 go test -tags kind ./test/kind/ -count=1 -timeout $(KIND_NODES_TIMEOUT) -v -run '$(KIND_NODES_RUN)'

# Runs the run history end to end (test/kind/history_test.go,
# TestHistoryEndToEnd; also part of test-kind): a 3-minute run, its Run
# deleted after the overlay's --keep-ended-runs=2m, its environment
# removed, and its records compacted (the test switches the coordinators
# to the test-only --history-compact-settle=-1h and back). About 15 min.
KIND_HISTORY_TIMEOUT ?= 30m
test-kind-history: kind-guard
	go test -tags kind ./test/kind/ -run '^TestHistoryEndToEnd$$' -count=1 -timeout $(KIND_HISTORY_TIMEOUT) -v

# Runs the cost meter end to end (test/kind/cost_test.go, TestCostOnKind;
# also part of test-kind): the kind worker labelled and priced through the
# console, a 200-second run on it and a queue of short items beside it,
# the points, the console's cost routes and the run's cost checked against
# SQL over the view cost; then the operator stopped for a little over two
# minutes, with the price list deleted meanwhile, for a gap and an
# unpriced minute. About 10 min.
KIND_COST_TIMEOUT ?= 25m
test-kind-cost: kind-guard
	go test -tags kind ./test/kind/ -run '^TestCostOnKind$$' -count=1 -timeout $(KIND_COST_TIMEOUT) -v

# Runs the engine hardening end to end (test/kind/hardening_test.go,
# TestHardening; also part of test-kind): two rill images built by the
# test and pushed to the local registry, the one outside the strict schema
# subset refused at scan and install; sensitive config values masked in
# the run view, the runs list and the stored record; params nested 33 deep
# refused at start; and conditional Bundle object writes. About 1 min.
KIND_HARDENING_TIMEOUT ?= 20m
test-kind-hardening: kind-guard
	go test -tags kind ./test/kind/ -run '^TestHardening$$' -count=1 -timeout $(KIND_HARDENING_TIMEOUT) -v

# Runs the credential compatibility matrix (test/kind/credentials_test.go,
# TestCredentialCompat, about 12 minutes): the broker switched to its test
# build with 2-minute credentials, six clients fetching through their SDKs
# for 8 minutes. It needs the images of make kind-up KIND_COMPAT=1;
# test-kind skips it (it runs only with RUNNEL_KIND_COMPAT=1, which this
# target sets).
KIND_COMPAT_TIMEOUT ?= 30m
test-kind-credentials: kind-guard
	RUNNEL_KIND_COMPAT=1 go test -tags kind ./test/kind/ -run '^TestCredentialCompat$$' -count=1 -timeout $(KIND_COMPAT_TIMEOUT) -v

# Runs the measurement of the embedding example (examples/embed,
# TestEmbedMeasure): twelve runs of 20 000 records, about 80 minutes.
# RUNNEL_KIND_MEASURE_RECORDS=1000 makes a short smoke run.
KIND_MEASURE_TIMEOUT ?= 180m
measure-kind: kind-guard
	RUNNEL_KIND_MEASURE=1 go test -tags kind ./test/kind/ -run '^TestEmbedMeasure$$' -count=1 -timeout $(KIND_MEASURE_TIMEOUT) -v

# Runs the soak (test/kind/soak_test.go, TestSoak; design done criterion
# 11): SOAK_BYTES (a quantity, default 32Gi) at SOAK_RATE per second
# through the trimmed soak pipeline under deletions, its bucket held to
# 8 GiB by the test itself, which aborts beyond it. Not part of test-kind.
# SOAK_RATE defaults to 8Mi, the pace proven on a kind node in a shared
# 8 GB VM; 32Mi is the pace for a machine with memory to spare.
# KIND_SOAK_TIMEOUT covers the test's own deadline at the default pace
# (3 × bytes/rate + 10 min: 3 h 35 min for 32 GiB at 8 MiB/s) and its
# set-up. It refuses to start unless the kind node's file system has at
# least KIND_SOAK_MIN_FREE_GB GiB free: the dev MinIO keeps its data there,
# and that disk is shared.
KIND_SOAK_TIMEOUT    ?= 4h
SOAK_BYTES           ?= 32Gi
SOAK_RATE            ?= 8Mi
KIND_SOAK_MIN_FREE_GB = 20
soak-kind: kind-guard
	@free=$$(docker exec $(KIND_NODE) df -Pk / | awk 'NR==2 {print int($$4/1048576)}'); \
	if [ -z "$$free" ] || [ "$$free" -lt $(KIND_SOAK_MIN_FREE_GB) ]; then \
		echo "soak-kind: the kind node has $${free:-unknown} GiB free, fewer than $(KIND_SOAK_MIN_FREE_GB): not starting"; exit 1; \
	fi; echo "soak-kind: the kind node has $$free GiB free"
	RUNNEL_KIND_SOAK=1 RUNNEL_SOAK_BYTES=$(SOAK_BYTES) RUNNEL_SOAK_RATE=$(SOAK_RATE) \
		go test -tags kind ./test/kind/ -run '^TestSoak$$' -count=1 -timeout $(KIND_SOAK_TIMEOUT) -v

kind-down:
	kind delete cluster --name $(KIND_CLUSTER) --kubeconfig '$(KIND_KUBECONFIG)'
	rm -f '$(KIND_KUBECONFIG)'
	@if docker inspect $(KIND_REGISTRY) >/dev/null 2>&1; then docker rm -f $(KIND_REGISTRY) >/dev/null; fi
	rm -f '$(KIND_REGISTRY_FILE)'
