# Deploying Runnel

Runnel was developed under the working name mflow; the older records in
`docs/measurements/` use that name.

This directory holds the manifests of Runnel, as kustomize directories:

- `base`: the CRDs (`Pipeline`, `Run`, `Queue`, `Project`, `Bundle`,
  `NodeClass`, `RillRegistry`, `Rill`, `Credential`), the namespace `runnel-system`, the operator, the
  coordinator, the console, the credential broker, their RBAC, the ClusterRoles a project binds to read streams and to use
  queues, the admission policies for the coordinator's Leases and for the
  console's namespaces and writes, and the NetworkPolicies. It ships no object-store
  settings.
- `project`: the two RoleBindings (to ClusterRoles of `base`) that, together
  with a label, make a namespace an environment by hand (see "Enrol a
  namespace"); the console does the same for a Project's environments.
- `dev`: the base plus a MinIO with public credentials, for local test
  clusters only (see `dev/README.md`). Its MinIO has no resource requests
  (BestEffort), so on a small machine whose memory runs short it is the
  first process the kernel kills; the kind soak lost its store that way.
  Its data (an `emptyDir`) survives a container restart, so a kill costs
  availability, not data. Under heavy deletion its disk use runs ahead of
  what the bucket holds: deleted objects wait in MinIO's trash
  (`.minio.sys/tmp/.trash`) until it purges them, up to 4.3 GB in the
  32 GiB soak while the bucket held at most 0.26 GiB. On a small test machine give it a memory request
  and an equal memory limit (the kind test overlay does).
- `monitoring`: an optional kustomize component with `PodMonitor` objects
  for clusters that run the Prometheus operator (see "Metrics" below).

## Requirements

- Kubernetes 1.30 or later. The base contains five
  `ValidatingAdmissionPolicies` with their bindings:
  `runnel-coordinator-leases`, which confines the coordinator's writes in
  `runnel-system` to its own membership Leases,
  `runnel-console-namespace-guard` and `runnel-console-scope`, which keep
  the console to its environment namespaces (see "Projects and
  environments"), `runnel-operator-pull-secrets`, which keeps the
  operator's Secret writes in environment namespaces to its copies of
  registry pull secrets, and `runnel-run-pods`, which keeps the making of
  pods of Runs to the operator (see "Credential broker"); the `admissionregistration.k8s.io/v1` API they use is
  served from 1.30 on. Environment namespaces also rely on Pod Security
  admission (Kubernetes 1.25 or later, on by default), which enforces the
  baseline standard the console labels them with.
- A CNI that enforces NetworkPolicy. The base denies all ingress to pods in
  `runnel-system` and admits only project pods, the operator and the
  console to the coordinator, project pods to the broker's port 8443, and
  scrapers to the metrics ports. On a CNI that does not
  enforce policies, every pod of the cluster can reach the coordinator's
  ports 8044 and 8045 and the broker's port 8443 (each request still needs
  a valid token), the
  coordinator's metrics port 8046, the broker's metrics port 9090 and the
  operator's metrics port 8080 and
  health port 8081, which serve plain HTTP without authentication; with
  `dev`, every pod can also reach MinIO, whose credentials are public.
- An object store: a Google Cloud Storage bucket (see "Google Cloud
  Storage" below, which also says what GCS needs instead of the S3 points
  here), or an S3-compatible object store that implements conditional create
  (`If-None-Match: *`): AWS S3 or a recent MinIO. The coordinator checks it
  at start-up and refuses to start without it. Every store call is bounded:
  30 s per attempt (`--store-timeout`), twice that for a whole call with
  its retries (for a listing: for each page, not for the whole listing),
  and 5 s to connect, 10 s for the TLS handshake and 15 s for
  the response headers; see `docs/guide/operations.md`. Its listings must
  never omit a key that exists (strong list-after-write consistency, as
  S3 gives): every deletion rule rests on it. Versioning must be off on
  the bucket (never enabled, or suspended with no noncurrent versions
  kept), or a lifecycle rule must expire noncurrent versions and delete
  markers: every deletion is by key only, so on a versioned bucket
  retention and trimming report success while every byte stays stored as
  a noncurrent version and the bucket grows without bound (seen as a
  bucket that grows while `runnel_coordinator_deleted_bytes_total` does).
  Batch deletion (`DeleteObjects`) is optional; without it deletions are
  slower and stop at a key the store refuses; the operations guide, "What
  the store must support", says more.

## Install

To try Runnel on one machine that has only Docker, use `runnel up`: see
[Runnel on your machine](../docs/guide/local.md). This section installs it on
a cluster you have.

The command-line tool installs Runnel with your kubeconfig:

```sh
# an S3-compatible store; the credentials go into the Secret runnel-storage
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \
  runnel install --context my-cluster --s3-bucket my-runnel-bucket --s3-region eu-west-1
# a GCS bucket (do the steps of "Google Cloud Storage" below first)
runnel install --context my-cluster --gcs-bucket BUCKET
# a development cluster: the MinIO of deploy/dev, public credentials
runnel install --context kind-dev --dev-minio --registry "" --tag dev
```

It server-side applies the objects of `deploy/base` (embedded in the
binary, field manager `runnel-install`) with the images
`<--registry>/runnel-<name>:<--tag>` (default `ghcr.io/runnel-stream` and
the CLI's version), the `--shim-image` and
`--applier-image` arguments included, adds the storage objects, creates
the Secret `runnel-console` with a random token unless it exists, and waits
up to `--wait` (5m) for the Deployments (and, with
`--worker-node-selector`, the coordinators on those machines). The coordinator's pod template
carries a fingerprint of the storage ConfigMap's data and of the storage
Secret's UID and resourceVersion (`runnel.stream/storage`), so a change of
storage rolls its pods, which read the storage only when they start. It
never deletes anything (except the Secret `runnel-platform` when asked
with `--platform-disconnect`, see "Connecting to a platform", and the
DaemonSet `runnel-coordinator-worker` when installed without
`--worker-node-selector`) and refuses to install over a newer Runnel (the
highest `runnel.stream/version` of the operator, coordinator and console
Deployments). It does nothing when the hash of the rendered manifests
(`runnel.stream/manifest-hash`) matches the cluster's and the console's
token Secret exists: that check compares only what it would apply, not the
cluster's objects, so new S3 credentials alone (their values are not
hashed), or hand edits or deletions of the ConfigMap or Secret
`runnel-storage`, need `--reapply`. Objects another tool applied with different values fail with
a conflict; `--force-conflicts` takes them over. Without `--context` it
uses the kubeconfig's current context only after `--yes` or a "y" typed on
the terminal. After changing anything under `deploy/`, run `make
install-manifests`; `make manifests-check` fails while the embedded copy is
stale.

Last, it writes the RillRegistry `starter` (`url: ghcr.io/runnel-stream`,
`repositories:` the starter rills of `rills/`) and installs the basic
rills `router`, `devnull`, `random`, `inline` and `mock` at the versions
the CLI was built with (`internal/install/rills.json`, generated from
`rills/*/descriptor.json` by `go generate ./internal/install`). It does so
on every run, the up-to-date one included, and an installed version is
left as it is. When the registry cannot be reached, the install still
succeeds (exit 0) after one line, `starter rills not installed: <reason>;
run 'runnel install' again later or install them from the console`.
`--no-rills` writes no registry and installs nothing; a registry
`starter` with another url is left alone, with that warning. See
[the rills guide](../docs/guide/rills.md).

Then open the console: see "Open the console" below.

### Advanced: install with kustomize

`runnel install` is the supported way. If you keep your cluster's objects in
kustomize overlays of your own, this section installs Runnel with
kustomize instead, on an S3-compatible store; for a GCS bucket, read
"Google Cloud Storage" below too.

The base expects two objects in `runnel-system`, both named `runnel-storage`:
a ConfigMap with the keys `endpoint`, `bucket`, `region` and `pathStyle`,
and a Secret with the keys `accessKeyID` and `secretAccessKey`. Only the
coordinator reads them. Provide them, and your image names, in an overlay
of your own:

```yaml
# kustomization.yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - <path to this repository>/deploy/base
  - storage.yaml
images:
  - name: runnel-operator
    newName: registry.example.com/runnel/operator
    newTag: v0.1.0
  - name: runnel-coordinator
    newName: registry.example.com/runnel/coordinator
    newTag: v0.1.0
  - name: runnel-console
    newName: registry.example.com/runnel/console
    newTag: v0.1.0
patches:
  # The shim image is an argument of the operator, and the applier image an
  # argument of the console, not images of a Deployment, so the images list
  # above does not change them.
  - target:
      kind: Deployment
      name: runnel-operator
    patch: |-
      - op: test
        path: /spec/template/spec/containers/0/args/0
        value: --shim-image=runnel-shim:dev
      - op: replace
        path: /spec/template/spec/containers/0/args/0
        value: --shim-image=registry.example.com/runnel/shim:v0.1.0
  - target:
      kind: Deployment
      name: runnel-console
    patch: |-
      - op: test
        path: /spec/template/spec/containers/0/args/0
        value: --applier-image=runnel-applier:dev
      - op: replace
        path: /spec/template/spec/containers/0/args/0
        value: --applier-image=registry.example.com/runnel/applier:v0.1.0
```

```yaml
# storage.yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: runnel-storage
  namespace: runnel-system
data:
  endpoint: ""            # empty for AWS S3, otherwise the store's URL
  bucket: my-runnel-bucket
  region: eu-west-1
  pathStyle: "false"      # "true" for MinIO and most other stores
---
apiVersion: v1
kind: Secret
metadata:
  name: runnel-storage
  namespace: runnel-system
type: Opaque
stringData:
  accessKeyID: <access key>
  secretAccessKey: <secret key>
```

The console's pod also needs the Secret `runnel-console` in
`runnel-system`, key `token`, which the base does not make (it holds the
bearer token `runnel console` uses; see "Open the console"). Without it the
console's pod does not start. Create it once, with 32 random bytes in hex,
after the namespace exists:

```sh
kubectl apply -f <path to this repository>/deploy/base/namespace.yaml
openssl rand -hex 32 | tr -d '\n' | \
  kubectl -n runnel-system create secret generic runnel-console --from-file=token=/dev/stdin
```

Then apply your overlay:

```sh
kubectl apply -k <your overlay>
```

`kubectl apply -k deploy/base` alone also installs everything, but the
coordinator's pods do not start until the ConfigMap and the Secret
`runnel-storage` exist.

The base names five images, `runnel-operator:dev`, `runnel-coordinator:dev`,
`runnel-shim:dev`, `runnel-console:dev` and `runnel-applier:dev`, as
`make images` tags them; push all five to your registry and name them in
your overlay as above. `make images` also builds
`runnel-cli:dev`, the command-line tool `runnel` (see "Queues"), which no
Deployment uses. The console's browser UI is built by the Dockerfile's
`web` stage (Node, inside the build) and embedded in `runnel-console`; a
plain `go build` embeds a placeholder page instead (`make web` builds the
UI locally, see `web/README.md`). The coordinator's pods
wait in `ContainerCreating` until the operator has written their serving
certificate (Secret `runnel-coordinator-tls`), so on a fresh install the
operator becomes ready first. The coordinator runs two replicas by default;
`runnel install --coordinator-replicas N` (1 to 10) sets another number.
`--coordinator-replicas 1` suits a cluster of a single small node. With one
replica, a restart of the coordinator (a node drain, a crash, a lost node)
is a short outage: runs wait until it is back, their shims reconnect, and
nothing is lost, as the data is in the object store. With one replica the
coordinator is replaced rather than surged (`maxSurge: 0`,
`maxUnavailable: 1`), so an upgrade has a short gap but needs no room for
a second pod. Give the flag on every `runnel install`; one without it puts
the two replicas and the surge back.

`--coordinator-memory-request Q` and `--coordinator-memory-limit Q` set
each coordinator's memory request (default 768Mi) and limit (default 2Gi,
at least 64Mi); the coordinator's own `--memory-limit` follows the
container's limit. The request is what the scheduler reserves on the node;
the limit caps what a coordinator may use under load, and big streams need
more (see "Scale the coordinator"). On a single small node, such as one
e2-small, `--coordinator-replicas 1 --coordinator-memory-request 256Mi
--coordinator-memory-limit 1Gi` leaves room for Runnel's other pods. Like the replicas, give them on every install.

Runnel's own pods have a PriorityClass of value 1000000, so the scheduler
places them before waiting pods of a lower priority, such as pipeline pods.
`deploy/base` ships two classes and every install applies both:

- `runnel-services`: the operator, the coordinator Deployment, the console,
  the broker, each environment's applier and the development MinIO. They
  evict no other pod (`preemptionPolicy: Never`). One that finds no room stays
  `Pending` until there is some, for example a coordinator replica added on a
  machine full of pipeline pods.
- `runnel-worker-coordinator`: the coordinators of `--worker-node-selector`
  (below). Each belongs on one machine, so the scheduler evicts pods of a
  lower priority there when it finds no room.

Pods of equal priority never evict each other, so Runnel's pods do not, and
the system machines need room for all of them. The first upgrade from a
version without the classes is the exception: until the old pods, which have
no priority, are replaced, a worker coordinator on the same machine can evict
them. A PriorityClass is cluster-scoped, so whoever runs `runnel install`
needs the right to create and patch `priorityclasses` (`scheduling.k8s.io`),
as for the other cluster-scoped objects. An installation that is removed
leaves them behind unless you delete them:
`kubectl delete priorityclass runnel-services runnel-worker-coordinator`.

`--worker-node-selector K=V` (repeatable) names the machines pipelines run
on. Every row of a Run passes through its coordinator, so with this flag a
coordinator runs on each of those machines, as the DaemonSet
`runnel-coordinator-worker`, and the data stays off the machine of the
operator and the console. Use it when pipelines have a pool of their own:
their load then cannot take down the machines that run the operator and the
console. `--worker-toleration K=V:EFFECT` (repeatable,
only with the selector) lets these coordinators onto tainted machines:

```sh
runnel install --context my-cluster --gcs-bucket BUCKET \
  --system-node-selector pool=system \
  --worker-node-selector pool=spot --worker-toleration spot=true:NoSchedule
```

A label that differs between your worker pools takes a list: with
`--worker-node-selector pool=a,b,c` a coordinator runs on every machine whose
label `pool` is `a`, `b` or `c`. Given more than once, the flag names the
machines that fulfil all of them, each with a key of its own.

The Deployment `runnel-coordinator` then becomes one small base coordinator
beside the operator (512Mi). It keeps the queue API and the sweeps working
while there is no worker machine, and it owns a Run only while no worker
coordinator is there. Each worker coordinator's memory request equals its
limit, 2Gi or what `--coordinator-memory-limit` gives.
`--coordinator-replicas` and `--coordinator-memory-request` are ignored with
a warning. Give the two flags on every `runnel install`: one without them
removes the DaemonSet and puts the Deployment's replicas back. What this
costs is in `docs/guide/operations.md`, "Coordinators on the worker
machines".

`--pull-deadline D` (at least `1m`) sets the operator's `--pull-deadline`:
how long a node's image may keep failing to pull, counted from its first
failed pull, before the Run fails (default 5 minutes). Raise it, for example
to `30m`, for images of many gigabytes. Give it on every `runnel install`;
one without it puts the default back.

`--image-mirror FROM=TO` (repeatable) sets the operator's `--image-mirror`:
node images under the registry path FROM are pulled from TO, where you
copied them, e.g. to Artifact Registry for GKE image streaming. Give it on
every `runnel install`; one without it removes the mirror. See "Pulling node
images from a mirror" in `docs/guide/operations.md`.

To move such an installation to `runnel install` later, run it once with
`--force-conflicts`: it takes over the fields `kubectl apply` set.

## Open the console

```sh
runnel console --context my-cluster
```

It reads the console's token from the Secret `runnel-system/runnel-console`
with your kubeconfig, port-forwards to the console's pod and serves the
console on `127.0.0.1` (a free port; `--port` picks one). It prints a
link:

```text
Opening the console of context my-cluster (cluster https://…)
Console: http://127.0.0.1:53817/?key=…
The link works once, within 10 minutes. Ctrl-C stops runnel console.
Press Enter for a new link.
```

Open it in a browser: type or paste it into the address bar, click it in
the terminal, or let `--open` open it for you. Do not open it from another
web page (webmail, a chat web app, a ticket): such a click arrives with
`Sec-Fetch-Site: cross-site` and is refused with "forbidden: cross-site
request". The key in the link
works once: the browser trades it for a session cookie and the key leaves
the address bar. Press Enter in the terminal for a new link (another
browser, or one that lost the cookie). The console works while `runnel
console` runs; Ctrl-C ends it, and the cookie stops working.

The cookie is HttpOnly and SameSite=Strict, but browsers do not scope
cookies by port: while `runnel console` runs, other servers you open on
`127.0.0.1` or `localhost`, on any port, also receive it. Do not run local
servers you do not trust alongside it.

Your kubeconfig user needs to read that Secret, list pods and create a
port-forward (`pods/portforward`) in `runnel-system`; nothing more. Errors
name what is missing: no Secret means Runnel's console is not installed
(run `runnel install`); no ready pod means it has not started yet. What
each screen shows, and how the console is protected, is in
`docs/guide/console.md`.

### Coding agents

`runnel mcp` gives a coding agent the console's tools over stdio, with
the same kubeconfig access as `runnel console`:

```sh
claude mcp add runnel -- runnel mcp --context my-cluster
```

What the tools do, the rules they keep (writes only through the Bundle,
no Secrets, dev environments only) and their limits are in
`docs/guide/agents.md`.

## Connecting to a platform

A Runnel platform (such as `https://app.runnel.stream`) can reach the
console of a cluster without a port-forward: the console dials out to it
and keeps a tunnel open, so the cluster needs outbound HTTPS only, no
inbound port. Ask the platform for an enrolment token for the cluster,
then pass it to `runnel install` with the storage flags you install with:

```sh
runnel install --context my-cluster --gcs-bucket BUCKET \
  --platform https://app.runnel.stream --platform-token TOKEN
```

```text
connected to platform https://app.runnel.stream as cluster my-cluster-1
```

`runnel install` sends the token once, in an `Authorization: Bearer`
header to `POST <platform>/agent/enrol` (with the CLI's version in
`X-Runnel-Console-Version`), and gets back the cluster's name on the
platform and a credential. It writes the Secret
`runnel-system/runnel-platform` (keys `url`, `cluster`, `credential`),
replacing one already there, and the console's leader dials the platform
with that credential. The token works once and expires: a refused token
fails the install with `platform refused the enrolment token: 401 …` and
leaves the Secret as it was; ask the platform for a new token. Neither the
token nor the credential is printed, and neither goes in a URL. The token
does sit on the command line, in your shell's history and, while the
command runs, in the process list; it is useless once the install has used
it.

`--platform` must be `https://` with no path, query or user info
(`http://` is accepted only for a loopback host, for tests). The request
times out after 30 s and does not follow redirects.

Later installs without the platform flags keep the connection and print
the line above. To enrol again (a new credential, or another platform),
run with a new token. To disconnect, delete the Secret:

```sh
runnel install --context my-cluster --gcs-bucket BUCKET --platform-disconnect
```

The console reads only this Secret, by name (`get`, no `list` or
`watch`), and stops dialing once it is gone. Revoke the cluster on the
platform as well: deleting the Secret does not revoke the credential.

## Google Cloud Storage

The coordinator can keep the streams in a GCS bucket instead of an S3
store: the flag `--gcs-bucket` in place of the four `--s3-*` flags. It
talks to GCS through Google's client and authenticates with Application
Default Credentials; on GKE these come from Workload Identity Federation
for GKE, so there is no key and no Secret `runnel-storage`. The component
`deploy/gcs` makes that change to the coordinator's Deployment. The steps
below use `PROJECT_ID`, `PROJECT_NUMBER`, `REGION` and `BUCKET` for your
values.

1. Create the bucket in the cluster's region, with uniform bucket-level
   access and soft delete off:

   ```sh
   gcloud storage buckets create gs://BUCKET --location=REGION \
       --uniform-bucket-level-access --soft-delete-duration=0
   ```

   Leave Object Versioning off (it is off unless someone turns it on;
   `gcloud storage buckets update gs://BUCKET --no-versioning` turns it
   off). Every deletion is by key. With versioning on, a deleted object
   stays stored as a noncurrent version, and the bucket grows without bound
   while `runnel_coordinator_deleted_bytes_total` does, as "Requirements"
   says of S3. With soft delete on (7 days by default on a new bucket), a
   deleted object stays stored, and billed, for the retention period, so the
   extra storage levels off at about that period's deletions. Turn both
   off. Uniform bucket-level access is also required: GCS rejects workload
   identities on buckets with fine-grained ACLs.

2. Grant the coordinator's Kubernetes service account,
   `runnel-coordinator` in `runnel-system`, the role
   `roles/storage.objectUser` on the bucket:

   ```sh
   gcloud storage buckets add-iam-policy-binding gs://BUCKET \
       --role=roles/storage.objectUser \
       --member=principal://iam.googleapis.com/projects/PROJECT_NUMBER/locations/global/workloadIdentityPools/PROJECT_ID.svc.id.goog/subject/ns/runnel-system/sa/runnel-coordinator \
       --condition=None
   ```

   The coordinator needs object permissions only. It checks that the
   bucket exists by listing one object, not by reading the bucket's
   metadata, so it needs no `storage.buckets.get`; do not add a
   bucket-level role. The binding names the service account directly, so
   it needs no annotation and no IAM service account.

   Workload Identity Federation must be on for the cluster
   (`--workload-pool=PROJECT_ID.svc.id.goog`) and for the node pools that
   run the coordinator (`--workload-metadata=GKE_METADATA`); Autopilot
   clusters always have it. On a node pool without it, the pod gets the
   node's service account instead, and the coordinator is denied (or, worse,
   gets whatever that account may do).

3. With `runnel install --gcs-bucket BUCKET`, skip this step: it applies
   the coordinator as the component below patches it, and the ConfigMap.
   With kustomize, add the component to your overlay (see "Advanced:
   install with kustomize") and give the ConfigMap `runnel-storage` only
   the key `bucket`; leave out the Secret:

   ```yaml
   # kustomization.yaml
   apiVersion: kustomize.config.k8s.io/v1beta1
   kind: Kustomization
   resources:
     - <path to this repository>/deploy/base
     - storage.yaml
   components:
     - <path to this repository>/deploy/gcs
   # images and patches as in "Advanced: install with kustomize"
   ```

   ```yaml
   # storage.yaml
   apiVersion: v1
   kind: ConfigMap
   metadata:
     name: runnel-storage
     namespace: runnel-system
   data:
     bucket: BUCKET
   ```

   The component replaces the coordinator's `--s3-endpoint` argument with
   `--gcs-bucket=$(GCS_BUCKET)` and removes the other three `--s3-*`
   arguments, the `S3_*` variables and the two `AWS_*` variables. The
   arguments before it keep their positions; the later ones move up by
   three, so a patch of your own that addresses a coordinator argument
   after `--tls-dir` by index must count without the S3 arguments. Each of
   its steps tests the value it changes, so if the base changes under it
   the render fails rather than removing the wrong entry.

4. Check the coordinator's log. If it cannot find Application Default
   Credentials it exits at once, with `objstore: gcs client: …`, without
   waiting `--store-wait`; the pod restarts. A missing bucket or a denied
   request is retried for `--store-wait` (2 minutes), as on S3, and logged
   once per reason:

   ```text
   object store not ready (access denied), retrying for up to 2m0s: …
   object store not ready (bucket does not exist), retrying for up to 2m0s: …
   ```

   `access denied` means the binding of step 2 is missing, names another
   namespace or service account, or the node pool lacks
   `GKE_METADATA`; a bucket name that exists in another project you have
   no rights on also reads as denied. `bucket does not exist` means the
   name in `runnel-storage` is wrong or the bucket is not made yet. If the
   wait runs out, the coordinator logs `probing the object store: …` and
   exits.

5. Store calls are bounded as on S3 by `--store-timeout`, except that
   nothing bounds a single attempt: there is no 5 s connect, 10 s TLS or
   15 s response header limit, so a stalled attempt can use the whole bound
   of a call, twice `--store-timeout`, before it fails.

6. Do not reach GCS through its S3 interoperability endpoint
   (`--s3-endpoint=https://storage.googleapis.com`). GCS ignores the
   conditional create (`If-None-Match: *`) there, so the coordinator's
   start-up check fails and it refuses to start (`object store does not
   support conditional create …`). Use `--gcs-bucket`.

## Enrol a namespace

The operator and the coordinator have no rights in a namespace until it is
enrolled; an enrolled namespace is an *environment*. A Run in a namespace
that is not enrolled stays Pending, with a message that says what is
missing, and gets no pods and no Events.

The rights live in two ClusterRoles that `deploy/base` ships and binds to
nobody: `runnel-environment-operator` (node pods, the run ConfigMaps,
emitting and listing Events, creating and deleting Runs) and `runnel-environment-coordinator`
(reading pods). Enrolment binds them in the namespace and labels it. By
hand that is two commands; apply the RoleBindings first, then the label:

```sh
kubectl apply -n team-a -k deploy/project
kubectl label namespace team-a runnel.stream/environment=enabled
```

`deploy/project` holds only the two RoleBindings, `runnel-operator` and
`runnel-coordinator`; they carry no namespace, and `-n` places them. The
other order works too, but when the label comes first the operator finds no
access: for two minutes after it first sees the label it looks again every
3 seconds (a Run there says the namespace `is being enrolled`), then only
every 30 seconds.

The label also opens the coordinator's ports to the namespace's pods
(NetworkPolicy `coordinator` in `runnel-system`). The CA bundle, the
ConfigMap `runnel-ca`, appears in the namespace at the operator's next
certificate pass (within 10 minutes) or when the first run there starts,
whichever comes first. Runs are refused
in `runnel-system`, `kube-system`, `kube-public` and `kube-node-lease`
whatever their labels (operator flag `--deny-namespace`).

To withdraw a namespace, remove the label or delete the RoleBindings of
`deploy/project`. Running runs there are then left alone, with a message
saying their pods are not supervised. Removing the label also closes the
coordinator's ports to the namespace's pods. If only the RoleBindings are
removed and the operator writes nothing in the namespace, it may take it 5
to 10 minutes to notice.

## Projects and environments

`runnel-console` (Deployment in `runnel-system`, one replica; its replicas
elect a leader through the Lease `runnel-console`) runs the project
controller. A `Project` is cluster-scoped and lists environments; for each
one the console makes, in order and each step idempotent:

1. the namespace `<project>-<environment>` (or the environment's
   `namespace`), labelled `runnel.stream/owner-project` and
   `runnel.stream/owner-environment`, and enforcing the baseline Pod Security Standard
   (`pod-security.kubernetes.io/enforce: baseline`, `enforce-version:
   latest`). If that label is weakened or removed, the console sets it
   back; `restricted` is left in place.
   It only ever creates a namespace: one that exists without this project's
   and environment's owner labels is never adopted, changed or deleted, and
   the environment is `Failed` with a message naming it;
2. nine RoleBindings there, each named `<ClusterRole>.runnel-console`
   (below);
3. the ServiceAccount and Deployment `runnel-applier` (image from the
   console's `--applier-image`, `runnel-applier:dev` here), which applies
   the namespace's Bundle. The ServiceAccount sets
   `automountServiceAccountToken: false` and only the applier's pods ask
   for its token, so a pipeline node that names `serviceAccountName:
   runnel-applier` runs without it;
4. the label `runnel.stream/environment=enabled` on the namespace, only
   once every RoleBinding of step 2 was applied, so the operator finds its
   access when the label tells it to look; removed, it is put back;
5. an empty `Bundle` named `runnel` (the only name the CRD accepts), if
   there is none.

The environment is `Ready` once the namespace carries that label and the
applier has an available replica.

An environment removed from the spec (or every environment of a deleted
Project) goes in order: its Bundle is emptied, the console waits until the
applier has pruned its Queues and every Run has ended, and only then
deletes the namespace. The Project keeps its finalizer until its
environment namespaces are gone.

The console never stops a Run on its own, so a Run that does not end (one
waiting for a GPU node that never comes, say) holds the removal up for as
long as it lives. While an environment is `Removing`, the console's UI
lists its live Runs with a Stop button and "Stop all runs", and the API
(`POST /api/envs/<project>/<env>/runs/<run>/stop`) and the MCP tool
`stop_run` stop one: each sets the Run's `spec.cancel`, the operator stops
its pods, and the Run ends `Cancelled`. Stopping works in a `Ready`
environment too.

### The ClusterRoles

The console binds nine ClusterRoles in each environment namespace, never
cluster-wide, and holds `bind` on exactly these names rather than their
rights. Each RoleBinding is named after its ClusterRole followed by
`.runnel-console` (`runnel-stream-reader.runnel-console`, …):

| ClusterRole | Bound to | Grants in the namespace |
|---|---|---|
| `runnel-environment-operator` | `runnel-operator` | node pods, run ConfigMaps, emitting and listing Events, creating and deleting Runs |
| `runnel-environment-coordinator` | `runnel-coordinator` | reading pods |
| `runnel-pull-secret-reader` | `runnel-operator` | reading Secrets (image pull secrets) |
| `runnel-pull-secret-writer` | `runnel-operator` | creating and updating its `runnel-pull-*` copies of registry pull secrets for rill nodes, and no other Secret (policy `runnel-operator-pull-secrets`) |
| `runnel-applier` | `runnel-applier` (the namespace's own) | writing Pipelines and Queues, reading the Bundle, writing its status |
| `runnel-console-secrets` | `runnel-console` | creating, updating and deleting Secrets, never reading them |
| `runnel-console-reader` | `runnel-console` | listing pods and reading their logs (node logs) |
| `runnel-stream-reader` | `runnel-console` | reading the streams of Runs through the coordinator (stream samples) |
| `runnel-queue-pusher` | `runnel-console` | pushing items to Queues and reading them through the coordinator |

In an environment namespace, RoleBinding names ending in `.runnel-console`
are reserved for the console: it applies them, taking their subjects over,
and the scope policy lets it make no other. A RoleBinding you make there
yourself, named after the ClusterRole as the sections below show
(`runnel-stream-reader`, `runnel-queue-pusher`,
`runnel-pull-secret-reader`), is never touched. A console of an earlier
version named its RoleBindings after the ClusterRole alone; it deletes
those once it has made the new ones, but only those carrying its
environment's `runnel.stream/owner-project` and
`runnel.stream/owner-environment` labels.

The console's own ClusterRole `runnel-console` holds only what the project
controller and the console's API call (see the comments in
`base/console.yaml`); its Role in `runnel-system` covers leader election.
It reads Pipelines, Queues and Runs cluster-wide, because its live views
watch them; it creates Runs (starting a run) and patches them (stopping
one: a JSON patch that adds `spec.cancel`; it holds neither update nor
`runs/status`); it lists pods and reads their logs only in environment
namespaces, through `runnel-console-reader`.

The console calls the coordinator's read and queue APIs (stream samples,
queue pushes) at `https://runnel-coordinator.runnel-system.svc:8045`
(`--coordinator-url`) as its own service account, like any other client:
a projected token of the audience `runnel-coordinator` (one hour, renewed
by the kubelet, read again for every request) and the CA bundle of the
ConfigMap `runnel-ca` in `runnel-system`, both in the volume of its UI
token (`/var/run/runnel-console`). The ConfigMap is optional, so the
console starts before the operator has published it; those calls fail
until it is there. The coordinator authorises it through the two
RoleBindings above, so it can read and push only in its environments. The
console also calls the coordinator's `progress` route
(`GET /v1/namespaces/{ns}/runs/{uid}/progress`), which admits the
console's and the operator's service accounts alone. Its body is the run's
status as the operator reads it: each node's counters, attempt,
connection state, last errors and program metrics. The console passes
only byte counters and batch counts on to the browser. A caller's token
is checked at most once per 30 s on this route. The NetworkPolicy
`coordinator` admits the console's pods on 8045.

### The namespace guard

RBAC cannot limit namespace deletion to the namespaces the console made,
and the owner labels would prove nothing if anyone could set them. The
ValidatingAdmissionPolicy `runnel-console-namespace-guard` (with its
binding of the same name, `base/console-guard.yaml`), enforced by the API
server, has two rules:

1. The console's service account may update or delete a Namespace only if
   it is labelled `runnel.stream/owner-project`, and may not weaken Pod
   Security there: its namespaces enforce `baseline` or `restricted`.
2. Every other principal may not create a Namespace carrying
   `runnel.stream/owner-project` or `runnel.stream/owner-environment`, nor
   add, change or remove either label. This includes cluster admins. An
   admin who must fix the labels deletes the binding for the time being
   and applies it again afterwards:

   ```sh
   kubectl delete validatingadmissionpolicybinding runnel-console-namespace-guard
   kubectl label namespace cinelabs-dev runnel.stream/owner-environment=dev --overwrite
   kubectl apply -k deploy/base   # or your overlay
   ```

Rule 2 also covers updates through the `status` and `finalize`
subresources. Deleting a namespace is not affected for anyone but the
console, and Kubernetes' namespace controller, which changes no labels,
still completes deletions. The policy evaluates only the console's requests
and those whose Namespace carries an owner label (`matchConditions`), so
it never stands in the way of other namespace writes.

A second policy, `runnel-console-scope` (`base/console-scope.yaml`),
confines the console's own writes, which RBAC grants cluster-wide:
RoleBindings, ServiceAccounts, Deployments, Bundles and Secrets (writes)
and Runs (creates and patches) only in namespaces labelled
`runnel.stream/owner-project`; only the nine RoleBindings of the
table above, each named `<ClusterRole>.runnel-console` with its fixed
subject; and
only the applier's Deployment (named and running as `runnel-applier`, one
container, no init containers, no volumes, no `envFrom`, no `env` entry
from a Secret and no `imagePullSecrets`, so it cannot be made to read a
Secret of the namespace; no host namespaces, no privileged containers,
privilege escalation or added capabilities). It relies on the namespace
guard: only the guard keeps anyone else from labelling a namespace
`runnel.stream/owner-project`, so the scope policy is worth nothing without
it. The console also checks for the scope policy and logs `console scope
policy runnel-console-scope not installed: the console's writes are not
confined to its namespaces` while it is missing.

Both policies name the console's account
`system:serviceaccount:runnel-system:runnel-console`. An overlay that
installs the console in another namespace must patch them; unpatched, the
console's labelled namespace creates are refused, and it changes nothing.

The console checks at start and every five minutes that the policy and its
binding exist (and that the binding denies). While either is missing it
logs `namespace guard runnel-console-namespace-guard not installed:
leftover namespaces are found only from project status`, and it removes
only the namespaces a Project's status names (or its spec, while the
Project is being deleted), never namespaces found by their labels.

### Manual enrolment

Projects are optional. A namespace can still be enrolled by hand with
`deploy/project` (see "Enrol a namespace"); the console never touches a
namespace without its owner labels, so such namespaces and project
environments live side by side.

## Node classes on GKE

A `NodeClass` (cluster-scoped, written by the installation's admin) names
a placement for pipeline pods: a `nodeSelector` and `tolerations` added to
each pod's own (the pipeline node's key wins on conflict), and default
`resources` merged under the node's own, per resource name across
requests and limits (a name the node sets in either is the node's alone;
for any other name the class's request and limit both apply). An environment names its default class (`nodeClass` of
the Project's environment); a Pipeline node may name another
(`spec.nodes[].nodeClass`), which wins. With neither, the pod is placed as
before. The operator resolves the class when the Run starts and freezes it
in the Run's status, so changing a class later changes only later runs. A
class that does not exist fails the run: `node "<id>": node class "<name>"
does not exist`. Pipelines written through the console (the API and
`runnel mcp`) may not set a raw `nodeSelector` or `tolerations`; they name
a class. Pipelines applied with kubectl keep the raw fields. Coding agents
see the classes with `list_node_classes`.

Runnel creates no machines and calls no cloud API. On GKE the nodes come
from **node auto-provisioning** (or custom compute classes), which turns a
pending pod's selector and tolerations into a node pool. A NodeClass for
a GKE custom compute class selects `cloud.google.com/compute-class:
<name>` instead. Turn node auto-provisioning on for the cluster with
limits on CPU, memory and GPUs (the limits cap what it may create).
There is no cluster-wide spot switch: a class gets spot VMs by selecting
`cloud.google.com/gke-spot: "true"`, and node auto-provisioning then adds
the `cloud.google.com/gke-spot` NoSchedule taint to the pool, as the pod
tolerates it. Runnel's own pods (console, operator, coordinators) carry
no tolerations by default, so they stay off the tainted spot pools;
`--worker-node-selector` with `--worker-toleration` puts coordinators there
on purpose (see "Install").

To keep Runnel's own pods on a node pool of their own (say one labelled
`runnel.stream/system=true` and tainted
`runnel.stream/system=true:NoSchedule`), give `runnel install` the pool's
label and a toleration of its taint:

```sh
runnel install --context my-cluster --gcs-bucket BUCKET \
  --system-node-selector runnel.stream/system=true \
  --system-toleration runnel.stream/system=true:NoSchedule
```

Both flags repeat. `--system-node-selector key=value` adds to the pods'
`nodeSelector`; `--system-toleration key=value:Effect` (or `key:Effect`
for any value) adds a toleration, Effect one of `NoSchedule`,
`PreferNoSchedule` and `NoExecute`. They place the console, the operator,
the coordinator Deployment (and the dev MinIO with `--dev-minio`), and, passed on to
the console as `--applier-node-selector` and `--applier-toleration`, each
environment's applier. Pipeline pods are not affected: node classes place
them. Run the same flags on every `runnel install`; one without them takes
the placement away again.
The flags need images of this CLI's version or later: an older `--tag`
has a console that does not know `--applier-node-selector` and
`--applier-toleration` and refuses to start.

Two classes for a start, one for CPU work on spot VMs and one for a single
NVIDIA L4 GPU on spot:

```yaml
apiVersion: runnel.stream/v1alpha1
kind: NodeClass
metadata:
  name: spot
spec:
  description: Spot VMs for CPU work; can be taken back at any moment
  nodeSelector:
    cloud.google.com/gke-spot: "true"
  tolerations:
    - key: cloud.google.com/gke-spot
      operator: Equal
      value: "true"
      effect: NoSchedule
---
apiVersion: runnel.stream/v1alpha1
kind: NodeClass
metadata:
  name: gpu-l4-spot
spec:
  description: One NVIDIA L4 GPU on a spot VM; can be taken back at any moment
  nodeSelector:
    cloud.google.com/gke-spot: "true"
    cloud.google.com/gke-accelerator: nvidia-l4
  tolerations:
    - key: cloud.google.com/gke-spot
      operator: Equal
      value: "true"
      effect: NoSchedule
    - key: nvidia.com/gpu
      operator: Exists
      effect: NoSchedule
  resources:
    limits:
      nvidia.com/gpu: 1
```

On recent GKE versions, node auto-provisioning installs the GPU driver on
the GPU nodes it creates; `cloud.google.com/gke-gpu-driver-version` in the
class's `nodeSelector` pins or forces it (check your GKE version's docs).

```sh
kubectl apply -f nodeclasses.yaml
kubectl get nodeclasses
```

What to expect:

- **The first run on an empty pool waits for a node**, about 1 to 2
  minutes while GKE creates it (a GPU node may take longer). That is
  not a failure: the run is `Running`, and the node's status message
  reads `waiting for a node (class "<name>"): ...` until the pod is
  scheduled.
- **GPU quota is the Google Cloud project's.** Node auto-provisioning
  creates a GPU node only within the project's GPU quota for that region
  (spot GPUs have their own quota, such as `PREEMPTIBLE_NVIDIA_L4_GPUS`)
  and the cluster's GPU limit; without
  quota the pod stays pending and the run waits. Check the quota before
  the first GPU run.
- **A queue's `itemTimeout` counts the time spent waiting for a node.** It
  runs from the Run's creation, so on a class that scales from zero keep
  it well above the cold-start time (minutes, more for GPU nodes) plus the
  item's work.
- A resource name the node sets itself, in `requests` or `limits`, is
  the node's alone: the class adds neither request nor limit for it.
  The `gpu-l4-spot` class above sets only `limits` for the GPU; the API
  server then sets the request equal to the limit.
- A merged request above its limit, or a request for an extended
  resource (such as `nvidia.com/gpu`) or hugepages without an equal
  limit, fails the run at start, as the API server would refuse every
  pod.

Spot VMs can be taken back at any moment; how Runnel recovers is in the
operations guide, "Running on preemptible nodes". The tolerations it
recommends for `node.kubernetes.io/unreachable` and
`node.kubernetes.io/not-ready` (with a short `tolerationSeconds`) belong
in the class, since a Pipeline written through the console cannot set
tolerations itself.

## Grant access to image pull secrets

The operator reads a node's image pull secrets to resolve its image, and
it has no access to Secrets by default. A run whose pipeline names a pull
secret fails, without retrying, unless its namespace grants the operator
`get` on that Secret. To grant the named Secrets
only (here `regcred`):

```sh
kubectl -n team-a create role runnel-pull-secrets --verb=get --resource=secrets --resource-name=regcred
kubectl -n team-a create rolebinding runnel-pull-secrets --role=runnel-pull-secrets --serviceaccount=runnel-system:runnel-operator
```

Repeat `--resource-name` for more Secrets. Alternatively, bind the
ClusterRole `runnel-pull-secret-reader`, which lets the operator read every
Secret of the namespace:

```sh
kubectl -n team-a create rolebinding runnel-pull-secret-reader --clusterrole=runnel-pull-secret-reader --serviceaccount=runnel-system:runnel-operator
```

## Read streams

The coordinator's read API serves the streams and checkpoints of a Run to
whoever may `get` the subresource `runs/streams` of that Run. The
ClusterRole `runnel-stream-reader` grants it and is bound to nobody; a
project binds it in its own namespace, to a group, a user or a service
account:

```sh
kubectl -n team-a create rolebinding runnel-stream-reader --clusterrole=runnel-stream-reader --group=team-a-analysts
kubectl -n team-a create rolebinding runnel-stream-reader-ci --clusterrole=runnel-stream-reader --serviceaccount=team-a:reader
```

The binding lets its subjects read every stream of every Run of that
namespace.

Each coordinator replica serves a bounded number of reads at once (32 in
all, 8 per namespace, and 16 token reviews, which requests with the same
token, namespace and run share), and gives a slow reader 30 seconds per
write; beyond that it answers `503` with `Retry-After: 1`, and a client
should wait that long and retry.

The API accepts only tokens of the audience `runnel-coordinator`; a token of
the API server's default audience is refused. For a service account:

```sh
kubectl -n team-a create serviceaccount reader   # if it does not exist yet
TOKEN=$(kubectl -n team-a create token reader --audience runnel-coordinator)
```

The coordinator's certificate is signed by the operator's CA. The bundle
is in the ConfigMap `runnel-ca`, key `ca.crt`, in every enrolled namespace
and in `runnel-system`:

```sh
kubectl -n team-a get configmap runnel-ca -o jsonpath='{.data.ca\.crt}' > ca.crt
```

The certificate is valid only for the names of the coordinator's Service
(`runnel-coordinator`, `runnel-coordinator.runnel-system`,
`runnel-coordinator.runnel-system.svc` and
`runnel-coordinator.runnel-system.svc.cluster.local`), not for an IP address
or `localhost`.

From a pod in an enrolled namespace, call the Service by name; the
NetworkPolicy admits pods of enrolled namespaces only. Inside the pod,
mount the ConfigMap `runnel-ca` of the pod's own namespace for `ca.crt`, and
use a token of audience `runnel-coordinator`: a projected service account
token volume with that audience, or one made with `kubectl create token`:

```sh
curl --cacert ca.crt -H "Authorization: Bearer $TOKEN" \
  https://runnel-coordinator.runnel-system.svc:8045/read/v1/namespaces/team-a/runs/my-run/streams
```

From outside the cluster, forward the port (in `runnel-system` this needs
`get` on services, `get` and `list` on pods and `create` on
`pods/portforward`, or forward a coordinator pod's port, which needs no
right on services) and make curl resolve the Service
name to the forwarded port, so that the name it verifies is one the
certificate holds:

```sh
kubectl -n runnel-system port-forward service/runnel-coordinator 8045:8045
curl --cacert ca.crt --resolve runnel-coordinator.runnel-system.svc:8045:127.0.0.1 \
  -H "Authorization: Bearer $TOKEN" \
  https://runnel-coordinator.runnel-system.svc:8045/read/v1/namespaces/team-a/runs/my-run/streams
```

The routes, all `GET`, under `/read/v1/namespaces/{namespace}/runs/{run}`
(`run` is the Run's name or its UID; once Runs are deleted their names are
reused, and a name means the newest run of that name in the namespace):

| Path | Answer |
|---|---|
| `/streams` | JSON: every stream of the run, with node, port, mode, length, released offset, whether it is sealed, and `trimmed`, where the stream now begins (0: untrimmed) |
| `/streams/{node}/{port}?offset=N&limit=M` | the bytes from `N` up to `N+M` or the released offset, whichever is lower; headers `Runnel-Released` and `Runnel-Sealed`; 416 when `N` is beyond the released offset; 410 with `{"trimmed": T}` when `N` is below the stream's trim point `T` (its bytes below were consumed and deleted, `retention.trimConsumed`), unless `N` lies in the kept head: the first `retention.recordBytes` of the port stay and are served, and an answer that begins there ends where the head ends |
| `/nodes/{node}/checkpoints` | JSON: the node's checkpoint sequence numbers; while the run is in progress the coordinator deletes old ones, keeping the one recovery would resume from, those above it, the 16 below it and the one with the highest sequence number (between two cleanup passes one more below can show) |
| `/nodes/{node}/checkpoints/{seq}` | the stored checkpoint |

The ports of a parallel node are listed with the mode `parallel` and read
like any other stream; such a node has no checkpoints.

`limit` defaults to 1 MiB and is cut to 16 MiB. The API does not follow a
live stream: a client polls and reads on from the released offset. Any
coordinator replica answers. Access reviews are cached for 10 seconds, so a
removed binding takes up to that long to take effect. A Run deleted from
the cluster is found, for the console's service account alone
(`--console-user`, `system:serviceaccount:runnel-system:runnel-console`),
by the topology of its newest full run record in the history; for anyone
else it is `404`, as namespace names are reused and today's RoleBindings
say nothing about a former namespace's runs. The lookup asks
`history/index/` (by UID when the run is named by a UID, then by name).
Records written before the index existed are indexed once by the replica
that compacts (`history/index/complete` marks it done); until then they
are scanned for, day by day, back `--history-lookback` (400 days). A
lookup makes at most 2000 store calls (past them `503`, logged), at most
4 run at once per replica, and answers are kept for 30 seconds. Once a
finished run's objects are deleted, every route answers `404`, as for an
unknown run. When its namespace is gone (a removed environment), the
console may still read its streams; nobody else can, as no RoleBinding is
left.

The console reads the run history through four more routes, under
`/read/v1/history/`, allowed for the console's service account alone
(`403` for anyone else): `list?prefix=history/…&after=KEY` (JSON
`{"objects":[{"key","size"}],"next"}`, 1000 keys a page, each relative to
the bucket prefix), `object?key=history/…` (the bytes; `422` past 72 MiB),
`logs/{namespace}/{uid}/{node}?attempt&slot&after&limit` (JSON `{"lines",
"next"}`) and `samples/{namespace}/{uid}/{node}?attempt&slot&after&limit`.
A key or prefix outside `history/`, or with a `..` element, is `400`.

The broker posts its mint audits to `POST /v1/history/mints`, allowed for
the broker's service account alone (`--broker-user`); a NetworkPolicy
rule lets the broker's pods reach the coordinator on 8045. The run
history's flags (what is kept, the layout and the views are in
`docs/guide/history.md`):

| Flag | Of | Default | Meaning |
|---|---|---|---|
| `--history-compact-interval` | coordinator | `1h` | how often the replica holding the Lease `runnel-history-compactor` compacts each closed hour of run records and mints into Parquet and deletes that hour's JSON, and, until it has succeeded once, indexes the records written before the history index; `0` never does |
| `--history-lookback` | coordinator | `9600h` (400 days) | how far back, day by day, the lookup of a run gone from Kubernetes scans for its records while the history index is not complete |
| `--broker-user` | coordinator | `system:serviceaccount:runnel-system:runnel-broker` | the only user allowed to post mint audits to the API with `--kube` |
| `--console-user` | coordinator | `system:serviceaccount:runnel-system:runnel-console` | with `--kube`: the only user allowed on the read API's history routes, and to read the streams of a namespace that no longer exists; it and `--operator-user` are the only users allowed to read a run's progress |
| `--query-url` | console | `http://127.0.0.1:8091` | the sidecar `runnel-query` (`http://host:port`, the pod's loopback) answering the runs list, run lookups, `run-stats` and SQL |
| `--keep-ended-runs` | operator | `24h` | how long after its end a plain Run (not a Queue's) is deleted, and only once its final record is in the run history; `0` never deletes one |

## Scale the coordinator

How you scale depends on where the coordinators run. With
`--worker-node-selector` there is one on each machine that runs pipelines, so
their number follows the machines and `--coordinator-replicas` is ignored;
see the operations guide, "Coordinators on the worker machines". Without it
they are the replicas of a Deployment, two by default, and you set the
number:

```sh
runnel install --context my-cluster --gcs-bucket BUCKET --coordinator-replicas 3
```

(`kubectl -n runnel-system scale deployment/runnel-coordinator --replicas=3`
works too, until the next `runnel install` applies its own number again.)

Each replica holds a Lease in `runnel-system`, named after its pod;
the live Leases are the membership, and each run is owned by one member:

```sh
kubectl -n runnel-system get leases -l runnel.stream/coordinator-member=true
```

Runs in progress keep running while replicas join and leave. A replica
that leaves deletes its Lease and closes the sessions of its runs; a run
whose owner changes is handed over: its shims reconnect through the
Service, are redirected to the new owner if they reach another replica,
and resend what was not yet acknowledged. No node pod is restarted and no
attempt is lost. A node's progress can stall for about 10 seconds, and up
to 17 seconds, while a membership change settles, as measured on
`Run.status` (a dial to a departed replica fails within 2 s, plus reconnect
backoff, redirects from a replica whose view has not caught up yet, and
status rationing); see `docs/measurements/2026-plan-3.md`.

**Memory.** Each coordinator of the default layout requests 768Mi and is
limited to 2Gi (on worker machines both are 1Gi, and 512Mi for the base
coordinator);
`--memory-limit` passes the container's limit to the process, whose Go
collector keeps the heap under 90 % of it, and `--segment-cache-bytes`
(`256Mi`) is the budget of its one cache of segments. The limit is soft:
live memory above it gets the container killed. What a coordinator holds
grows with the streams it writes and the readers that lag. The shipped
values are known to fit a coordinator with a few busy streams and known
not to fit the one larger load measured (32 streams); the formula and the
measurements are in the operations guide, "Coordinator memory". Watch
resident memory against the limit, and raise the limit or, in the default
layout, run more replicas before it nears it.

The Deployment updates with `maxSurge: 1` and `maxUnavailable: 0`, so a
new replica joins before an old one leaves (`runnel install
--coordinator-replicas 1` turns this round: the one pod leaves, then its
successor starts), and gives each pod 30 seconds
to leave (deleting its Lease, at most 3 seconds; handing its runs over, at
most 10; shutting down, at most 10). No PodDisruptionBudget is shipped; add
one if your cluster drains nodes and runs two or more replicas. With one
replica, a budget with `minAvailable: 1` (or `maxUnavailable: 0`) blocks
every drain of its node; leave it out. The DaemonSet of the worker
coordinators updates with `maxSurge: 0` and `maxUnavailable: 1`: on one
machine after another the old pod leaves and then its successor starts, so a
full machine needs no room for a second one.

A replica that cannot reach the API server keeps its last view of the
membership and keeps serving its sessions; see the spec, section 7,
"Coordinator scaling", for what a partial partition costs.

## Parallel nodes

A node that declares `parallel` runs as several replica pods that take
batches of its input (see `docs/guide/parallel-nodes.md`). The operator
scales them itself, from the backlog the coordinator reports; node
replicas need no KEDA and no other component. Three flags tune them:

| Flag | Of | Default | Meaning |
|---|---|---|---|
| `--batch-age` | coordinator | `1s` | how long the oldest released input of a parallel node waits before a batch shorter than its `batchBytes` is cut; positive |
| `--batch-lease-grace` | coordinator | `30s` | how long a batch stays leased after its replica's session ended, and how long a coordinator that loaded a run holds back every cut, uncommitted batch (unless the replica holding it claims it or a pod failure is charged to it); positive |
| `--batch-refresh` | coordinator | `15s` | how long a parallel node may commit nothing in this replica, while it is not done, before its batch records are read from the store again, to learn what another replica that also held the run committed; `0` never does |
| `--scale-down-delay` | operator | `60s` | how long the desired number of replicas of a parallel node must stay lower before replicas are removed; `0` removes them at once; a negative value is refused |

The base sets `--batch-age=1s` and `--batch-lease-grace=30s` on the
coordinator explicitly, so that they are easy to find and change; it does
not set `--scale-down-delay`.

The lease grace is also how long a parallel node's ordered output can wait
after a coordinator restart or a hand-over, behind a batch whose replica
does not come back. Raising it gives slow reconnects more time; lowering it
hands such batches out sooner, at the price of repeating work a replica
might still have finished.

Sizing: while the object store stalls, a coordinator can hold up to
`maxReplicas` × output ports × 16 MiB of unflushed output per parallel
node (16 MiB is the producer window of each port of each batch being
worked on; with `--memory-limit`, which the install sets, a port has 3 MiB and
the rest only while the memory budget has room: docs/guide/operations.md, "The
memory budget"). A read API request on a parallel node's output port builds the
port's offset index from its release records while it holds one of the
read slots, so its cost grows with the number of batches the port has.

## Retention

A run's objects are kept unless its pipeline sets `retention.afterEnd`
(retention policies that delete from the bucket come later). With
`afterEnd` (`0` deletes at the next sweep) they are deleted that long
after the run ends, counted from the later of the Run's `status.completionTime` and the
operator's first attempt to release the run (normally seconds after the
end; later when, for example, its namespace was not ready), and recorded
in `status.retention.deleteAfter` before the release. A `deleteAfter`
already there, such as a later one written to keep the data longer, is
never replaced. The coordinators delete them; each namespace is swept by
the replica its name hashes to in the membership.

| Flag | Of | Default | Meaning |
|---|---|---|---|
| `--retention-sweep` | coordinator | `10m` | how often the objects of the runs that are due are deleted; `0` never does |
| `--retention-adopt` | coordinator | `24h` | how often run directories in the store that nobody reported as ended (a Run deleted while it ran, a run that ended before this version) are given an `ended` object (due, or kept), and how long a Run must have been absent, on two sweeps in a row, before its directory is; `0` never does |
| `--retention-default` | coordinator | `168h` | how long such an unreported run is kept after the sweep found it, when its Run is terminal, its spec sets `retention.afterEnd` and it records no `deleteAfter` (every other unreported run is kept); positive |
| `--trim-interval` | coordinator | `1m` | how often a run's old checkpoints are deleted and, for a pipeline with `retention.trimConsumed`, the consumed input of its streams is trimmed (only while every coordinator announces this version, for the settle period); `0` never does |
| `--trim-settle` | coordinator | the computed default | how long every coordinator must have announced this version before old checkpoints are deleted or input is trimmed; `0` for the default, the larger of `2m` and the Lease duration + `30s` + twice `--store-timeout`; a lower value is logged as safe only where every coordinator is of this version (before rolling the coordinators back past this version: set `--trim-interval=0`, then let the runs with `retention.trimConsumed` finish or stop them; see the operations guide, "Upgrades") |

Whose clock decides: the operator computes `deleteAfter`, and the sweeping
coordinator compares it with its own clock, so a coordinator whose clock
runs ahead deletes a finished run's data early by that much. Keep the
nodes' clocks synchronised (NTP). A due run whose Run no longer exists is
deleted only by a sweep at least one sweep interval (and at least a
minute) after the first that found it so, and only once an uncached read
of the API server confirms that no Run of that UID exists. A Run deleted
while it was running is released without an `ended` object: the slow
sweep finds its data and keeps it with the run's history (the operations
guide, "A run's retention").

The base sets the first four explicitly. A sweep never deletes the objects
of a Run that exists and is not in a terminal phase, whatever the store
says, nor those of a run the sweeping coordinator holds in memory: it logs
the refusal and counts it
(`runnel_coordinator_retention_runs_total{result="refused"}`). After the
deletion the read API answers `404` for the run. The coordinator needs no
permission for this beyond reading Runs, which it has.

With `retention.trimConsumed: true` the consumed beginning of a run's
streams, and the records of its parallel nodes' released batches, are
deleted while it runs, except the first `retention.recordBytes` (default
`256Mi`, `0` none) of every output port, kept as the run's recorded data;
`status.nodes[].ports[].trimmed` shows where each port now begins. Which streams can be trimmed, and what a pipeline must
look like to stay small, are in `docs/guide/large-data.md`; what stops
trimming, and the alerts worth having, in `docs/guide/operations.md`.
**Before rolling the coordinators back past this version**, set
`--trim-interval=0` on every coordinator and wait for the rollout, then let
the runs with `retention.trimConsumed` finish or stop them, and only then
roll back: the previous version cannot serve a trimmed run (the operations
guide, "Rolling the coordinators back past this version").

**Runs that ended before this version are kept.** An `ended` object
written by an earlier version cannot say whether the run's spec set
`afterEnd`, so it is kept, and so is every run directory the slow sweep
finds without one; a run still running at the upgrade follows its frozen
spec. Upgrade the operator and the coordinators together: an earlier
coordinator refuses this operator's release of a kept run until it is
upgraded. Details: the operations guide, "Runs that ended before this
version are kept".

## Queues

A `Queue` in an enrolled namespace starts one Run of its pipeline per item
pushed to it; the guide is `docs/guide/queues.md`, and what an operator
of the platform needs (flags, metrics, sizing) is in
`docs/guide/operations.md`, "Queues". The CRD is part of `base`; the
coordinator serves the queue API on its API port 8045, under
`/queue/v1/namespaces/{namespace}/queues/{queue}`.

**The two ClusterRoles**, bound to nobody, grant the subresource
`queues/items`:

| ClusterRole | Verbs | Allows |
|---|---|---|
| `runnel-queue-pusher` | `create`, `get` | push items, read the counts, list and read items |
| `runnel-queue-admin` | `create`, `get`, `update`, `delete` | also requeue and drop |

A project binds them in its own namespace; a binding covers every Queue of
the namespace. Callers authenticate as for the read API, with a token of
the audience `runnel-coordinator`, which only a service account can have:

```sh
kubectl -n team-a create serviceaccount queue-user
kubectl -n team-a create rolebinding queue-user --clusterrole=runnel-queue-admin --serviceaccount=team-a:queue-user
```

A pipeline node that pushes (the `runnel` tool run as a node) uses its
pod's own token, so the node's service account needs `runnel-queue-pusher`.
Access reviews are cached for 10 seconds, as for the read API.

**The `cli` image.** `runnel-cli:dev` (Dockerfile target `cli`) holds the
`runnel` binary at `/usr/local/bin/runnel`, its entrypoint, on a distroless
base (not at `/runnel`, where the operator mounts a node pod's shared
volume). People run it from a workstation (`go build ./cmd/runnel` works as
well); a pipeline node runs it with
`command: ["/usr/local/bin/runnel", "queue", "push", …]`.
Push it to your registry like the other images.

**The flags.**

| Flag | Of | Default | Meaning |
|---|---|---|---|
| `--queue-sweep` | coordinator | `10m` | how often the queue storage is swept: done, failed and dropped items whose `keepFinished` has passed are deleted every pass; every sixth pass, the first included, the index is also repaired and the storage of deleted Queues removed; `0` never does |
| `--queue-requests` | coordinator | `32` | most requests of the queue API doing store work at once in a replica; more are answered `503` with `Retry-After: 1` |
| `--queue-requests-namespace` | coordinator | `8` | the same, for one namespace |
| `--queue-poll` | operator | `2s` | how often a Queue with a free slot is asked for work (one second longer per 100 Queues, at most a minute); at least `100ms` |
| `--queue-concurrency` | operator | `4` | Queues dispatched at once |

The coordinator flags need `--kube`, which the base sets. The base sets
none of these five. Pushes can hold about `--queue-requests` × 3 × 8 MiB
of a coordinator's memory (768 MiB with the defaults), on top of what its
runs need. With `--worker-node-selector`, `runnel install` sets
`--queue-requests=8` (192 MiB of pushes) on the base coordinator, which has
512Mi; the operations guide, "Sizing queues", has the arithmetic.

### Upgrading to queues

1. **Apply `deploy/base`** (or your overlay of it). It adds the `Queue`
   CRD and the two ClusterRoles, and gives the coordinator's ClusterRole
   `get`, `list` and `watch` on `queues`, and the operator's `queues`,
   `queues/status` and `queues/finalizers`. Apply it before, or together
   with, the new coordinator and operator.

   - **The CRD must come first for the coordinator.** A coordinator of
     this version started while the `Queue` kind is unknown to the API
     server exits at once with code 1 (`kube: run cache: no matches for
     kind "Queue" in version "runnel.stream/v1alpha1"`): it registers its
     Queue informer before it starts, and that needs the kind. Kubernetes
     restarts it until the CRD exists. With the CRD but without its new
     rules it keeps serving runs and answers `503` on the queue API
     (`TestQueueAPIWaitsForQueues` in `cmd/runnel-coordinator`, on
     envtest).
   - **An operator of this version without the CRD or its new rules runs
     Runs as before and does not dispatch queues.** It becomes ready and
     reconciles Runs; its log says `queues are not dispatched: the Queue
     kind is not served (the Queue CRD is missing); apply deploy/base` or
     `queues are not dispatched: the operator may not list queues (its
     ClusterRole lacks queues); apply deploy/base` at start and then once
     a minute. It checks every 10 seconds (one list of at most one
     Queue), and starts the dispatcher, without a restart, once the CRD
     and the rights are there. `/readyz` covers Pipelines, Runs and the
     enrolled namespaces until then, and Queues too once the dispatcher
     has started. Rights revoked after that leave the Queue watch
     retrying and logging; Runs go on, and the operator does not exit.
     (`TestStartsWithoutQueueAccess` in `cmd/runnel-operator`, on envtest:
     no CRD, then the CRD without the rights, past a shortened cache sync
     timeout, then the rights granted and a Queue's item getting its Run,
     then the rights revoked.)
2. **Apply `deploy/project` again in every enrolled namespace**:

   ```sh
   kubectl apply -n team-a -k deploy/project
   ```

   The operator's Role there gained `create` and `delete` on `runs` (the
   dispatcher creates a Run per item and deletes the Runs of a Queue being
   deleted). Until a namespace has it, a Queue there shows `Ready` false,
   reason `NoAccess`, with the message `the operator may not create Runs
   in namespace team-a: apply deploy/project again`, as soon as it has an
   item to start; it tries again every 30 seconds, and its items wait.
   Nothing fails meanwhile, and Runs that are not a queue's are not
   affected.

## Credential broker

The Deployment `runnel-broker` (two replicas, a PodDisruptionBudget that
keeps one up) gives the pods of nodes that declare a credential need
short-lived credentials: a node pod presents a projected token of audience
`runnel-broker` on `POST /v1/mint`, and the broker mints from the
`Credential` the Run froze for that node, if the Run's project is granted
it. It reads pods, Runs, namespaces and Credentials with `get` only,
straight from the API server, and the Credentials' Secrets in
`runnel-credentials` only; it writes the Credentials' status (last mint,
last failure). Every mint is logged (`credential mint run=... outcome=...`)
and counted, by kind and outcome, on its metrics endpoint.

Its flags (`cmd/runnel-broker`):

| Flag | Default | Meaning |
|---|---|---|
| `--listen` | `:8443` | address serving `POST /v1/mint` and `GET /healthz` |
| `--metrics` | `:9090` | Prometheus text format on `/metrics`, plain HTTP; empty turns it off |
| `--tls-dir` | | directory holding `tls.crt` and `tls.key`, reloaded when they change; the base mounts `runnel-broker-tls` at `/var/run/secrets/runnel-tls` |
| `--plaintext` | `false` | serve HTTP; tests only (see "Turn TLS off"); one of `--tls-dir` and `--plaintext` is required |
| `--max-in-flight` | `64` | mints served at once; more are answered 503 with `Retry-After: 1` (each costs a TokenReview before the caller is known) |
| `--kubeconfig` | | kubeconfig instead of the in-cluster config |
| `--kube-api-qps`, `--kube-api-burst` | as the operator's | client-side limit of API requests |
| `--coordinator-url` | | the coordinator's API, where every mint's audit is sent for the run history (`https://`, or `http://` for a coordinator without TLS); empty: the audit line only. The base sets `https://runnel-coordinator.runnel-system.svc:8045` |
| `--coordinator-token-file` | `/var/run/runnel-broker/coordinator-token` | the broker's projected token of the audience `runnel-coordinator` (the base projects it, renewed by the kubelet), read for every request |
| `--ca-file` | `/var/run/runnel-broker/ca/ca.crt` | the CA bundle the coordinator's certificate is checked against (the base projects the ConfigMap `runnel-ca`, optional), read for every connection; empty: the system's roots |

What nodes see, the audit line, the metric, what happens while the
broker is down and the trust boundaries are in `docs/guide/credentials.md`.
The image `runnel-broker` has no test mode; the test build that mints
made-up short-lived credentials (`--fake-ttl`, Dockerfile target
`broker-fake`) exists for the compatibility matrix on kind only (see
"Running the tests").

Its server bounds every request: 10 s to read the headers, 15 s to read
the whole request, 45 s to write the answer (a source may take 30 s; a
mint's own deadline is 40 s, so the caller gets an answer before the
connection is cut), 2 min for an idle connection and 16 KiB of headers.

The operator tells node pods where the broker is with its flag
`--broker-addr` (default `https://runnel-broker.runnel-system.svc:8443`,
and `http://runnel-broker.runnel-system.svc:8443` with `--tls=false`): it
must be `https` with `--tls` and `http` with `--tls=false`. Node pods
verify the broker with the CA bundle they verify the coordinator with
(`RUNNEL_CA_FILE`), under the host name of `--broker-addr`, which must be
one of the broker certificate's names (see "Certificates"). An overlay
that moves the broker must change both.

The admission policy `runnel-run-pods` keeps pods of Runs to the
operator, in environment namespaces. A pod is a pod of a Run when it has an
owner reference to a Run or the label `runnel.stream/run-uid`: the broker
and the coordinator take a pod's Run from them. For anyone but the
operator it refuses creating such a pod, giving a pod either or changing
its owner reference to a Run, and, on a pod of a Run, changing any
`runnel.stream/*` label, changing the image of any container or init
container, and adding ephemeral containers (`kubectl debug`). Other
updates are admitted, and so is dropping owner references alone (the
garbage collector does it when it orphans a pod; such a pod gets nothing
from the broker). The kind test overlay also exempts kind's admin user,
`kubernetes-admin`, as whom the kind tests forge such pods on purpose to
test the coordinator's own checks.

`pods/exec` (and `pods/attach`, `pods/portforward`) into a pod of a Run is
a trust boundary the policy does not cover: an exec is not an object
write. Whoever may exec into such a pod can read its projected tokens,
`/var/run/secrets/runnel/broker/token` among them, and so mint the
node's credentials until the token expires (at most an hour) and the pod
ends, and read what the shim has cached. Grant exec in environment
namespaces only to those who may hold the credentials those namespaces'
pipelines use; Runnel's roles grant it to nobody.

## Metrics

The coordinator serves its metrics on port 8046 (`--metrics-listen`,
default `:8046`; empty turns it off), the operator on port 8080
(`--metrics-bind-address`) and the broker on port 9090 (`--metrics`), all
at `/metrics` in Prometheus text format,
plain HTTP without authentication, even where the other ports serve TLS.
All three pod templates carry the annotations `prometheus.io/scrape: "true"`,
`prometheus.io/port` and `prometheus.io/path`, and each pod is scraped on
its own: no Service exposes the metrics ports.

The series carry namespace, pipeline and node names and byte counts of
every project, so the ports are for the cluster's operators, not for
project users. The NetworkPolicies of the base admit only the pods of
namespaces labelled `runnel.stream/scrape=enabled`, on 8046 (coordinator),
8080 (operator) and 9090 (broker). Label the namespace your Prometheus runs in:

```sh
kubectl label namespace monitoring runnel.stream/scrape=enabled
```

On a CNI that does not enforce NetworkPolicy any pod can read them.

With the Prometheus operator, add the component `deploy/monitoring` to
your overlay; it adds a `PodMonitor` for each Deployment, in
`runnel-system`, on the container port named `metrics`. Your Prometheus must
select PodMonitors in `runnel-system`.

```yaml
# kustomization.yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - <your overlay or deploy/dev>
components:
  - <path to this repository>/deploy/monitoring
```

A run's spans are kept with its history in the object store, with or
without a collector: the coordinator's `session` spans, and the operator's
`run` and `node attempt` spans, which the operator sends to the
coordinator to write. When the standard variable
`OTEL_EXPORTER_OTLP_ENDPOINT` is set on the coordinator or the operator
(the base URL of an OTLP/HTTP receiver, such as an OpenTelemetry
collector; OTLP over gRPC is not supported), the same metrics, and traces,
are also pushed there; nothing is pushed to a collector otherwise.
`--trace-ratio` (default `1`, both processes) is the fraction of traces
sampled, decided by a hash of the trace id (the Run's UID), so both
processes sample the same runs; builds before plan 5's final fixes
sampled none below 0.5 and all from 0.75. An unreachable endpoint costs a log line per failed export (see
the operations guide).

Every metric, with its labels and meaning, the alerts worth having,
traces and how to find the trace of a Run, and the order of upgrades are
in `docs/guide/operations.md`; a test keeps its list of metrics equal to
what the code registers. In short: the coordinator serves process series
(`runnel_coordinator_*`, `runnel_store_request_duration_seconds`) and the
series of streams, nodes and parallel nodes (`runnel_stream_*`,
`runnel_node_*`, `runnel_batch*`), labelled `namespace`, `pipeline` and
`node` but not by run unless `--metrics-run-label` is set; the operator
serves `runnel_runs`, `runnel_node_restarts_total`, `runnel_replicas` and
`runnel_operator_*` beside controller-runtime's own. A restart with reason
`oom` needs the container runtime to report `OOMKilled`; a memory kill it
reports as exit 137 with reason `Error` is labelled `exit`.

A node's program reaches the same endpoint through its `metric` messages
(`{"runnel":"metric","name":…,"value":…,"kind":…}` on stderr), as three
fixed metrics of the coordinator; no metric is ever named after what a pod
sends:

| Series | Kind | Labels | Meaning |
|---|---|---|---|
| `runnel_ext_counter_total` | counter | `namespace`, `pipeline`, `node`, `name` | the messages of kind `counter`, summed |
| `runnel_ext_gauge` | gauge | `namespace`, `pipeline`, `node`, `name` | the messages of kind `gauge`: the last value reported |
| `runnel_ext_dropped_total` | counter | `namespace`, `pipeline`, `node` | values not kept: a name beyond the node's 64, or an unusable kind, value or name |

`name` is the message's name lower-cased, every other byte than
`[a-z0-9_]` made `_`, cut to 64 bytes; at most 64 names are kept per
namespace, pipeline and node. The shim sends what it summed every 10 s
and when its session ends in order, so the counters are exact across a
graceful replacement of a pod and lose at most 10 s of values when a pod
is killed outright.

Every series carries the label `otel_scope_name`: `runnel.stream/runnel` for
the process series, `runnel.stream/namespace/<namespace>` for those of a
namespace. Each namespace's series live on instruments of their own, so
`--metrics-series-limit` (default `2000`, at least `100`; a flag of both
processes) bounds the series
of one metric per namespace: a namespace beyond it has its further series
counted in that metric's single series `otel_metric_overflow="true"` of its
own scope, and no other namespace is affected.

## Certificates

The operator is the certificate authority; cert-manager is not needed. It
keeps the CA in the Secret `runnel-ca`, the coordinator's serving
certificate in the Secret `runnel-coordinator-tls` and the credential
broker's in the Secret `runnel-broker-tls`, all in `runnel-system`, and
publishes the CA bundle as the ConfigMap `runnel-ca`. Each serving
certificate has its own key and names its own Service only
(`runnel-broker`, `runnel-broker.runnel-system`,
`runnel-broker.runnel-system.svc` and `.svc.cluster.local` for the broker),
so neither server can present the other's name. Its flags:

| Flag | Default | Meaning |
|---|---|---|
| `--ca-validity` | `8760h` | validity of a CA certificate; a new CA is made at half of it |
| `--ca-propagation` | `1h` | how long a new CA is in the bundle before it signs; below half of `--ca-validity` |
| `--cert-validity` | `720h` | validity of each serving certificate; it is renewed at half of it |

Every certificate is valid from 5 minutes before it is issued. The
operator checks the certificates every 10 minutes. Rotation: a new CA is
published in the bundle for `--ca-propagation` before it signs anything,
and a CA that stopped signing stays in the bundle until it expires, so
every certificate in use verifies against every bundle a client may hold.
The coordinator and the broker reload the certificate when the mounted
Secret changes, and node pods read the bundle again for every connection.

To force a new CA, for example after the CA key was exposed, delete the
Secret `runnel-ca`:

```sh
kubectl -n runnel-system delete secret runnel-ca
kubectl -n runnel-system rollout restart deployment/runnel-operator   # optional: act now instead of within 10 minutes
```

The operator then makes a new CA, publishes a bundle that holds only the
new CA and issues new serving certificates. The old CA is not trusted from
then on. Connections that are already open stay open; a new connection
succeeds once the new bundle has reached the client's mounted ConfigMap and
the new certificate has reached the coordinator's mounted Secret, after
the kubelet's usual delay for updating mounted ConfigMaps and Secrets.
Until the coordinator serves the new certificate, the operator's calls to
it fail and are retried. Node pods retry until then and need
no restart.

## Turn TLS off

For tests only. The flags change together: the operator's `--tls=false`
(it then runs no CA and gives node pods no bundle) with an `http`
`--coordinator-url`, the coordinator's `--plaintext` in place of
`--tls-dir`, and the broker's `--plaintext` in place of `--tls-dir`. The
operator's `--broker-addr` then defaults to
`http://runnel-broker.runnel-system.svc:8443`; an `https` one is refused
with `--tls=false` (node pods would have no bundle to verify it with), as an
`http` one is with `--tls`. Without TLS the projected tokens and the
minted credentials cross the network in the clear. Run one coordinator replica: the operator's API client follows
a redirect to the replica that owns a run only over TLS, so with several
plaintext replicas its requests for runs owned by another replica fail.
The operator's `--redirect-allow` lets node shims follow plaintext
redirects to the addresses it lists, but does not change the operator's
client; several plaintext replicas are supported only in the local test
harness, which has no operator. An overlay:

```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - <your overlay or deploy/dev>
patches:
  - target:
      kind: Deployment
      name: runnel-operator
    patch: |-
      - op: test
        path: /spec/template/spec/containers/0/args/2
        value: --coordinator-url=https://runnel-coordinator.runnel-system.svc:8045
      - op: replace
        path: /spec/template/spec/containers/0/args/2
        value: --coordinator-url=http://runnel-coordinator.runnel-system.svc:8045
      - op: add
        path: /spec/template/spec/containers/0/args/-
        value: --tls=false
  - target:
      kind: Deployment
      name: runnel-coordinator
    patch: |-
      - op: replace
        path: /spec/replicas
        value: 1
      - op: test
        path: /spec/template/spec/containers/0/args/3
        value: --tls-dir=/var/run/secrets/runnel-tls
      - op: replace
        path: /spec/template/spec/containers/0/args/3
        value: --plaintext
      - op: replace
        path: /spec/template/spec/containers/0/readinessProbe/httpGet/scheme
        value: HTTP
      - op: remove
        path: /spec/template/spec/containers/0/volumeMounts
      - op: remove
        path: /spec/template/spec/volumes
  - target:
      kind: Deployment
      name: runnel-broker
    patch: |-
      - op: test
        path: /spec/template/spec/containers/0/args/2
        value: --tls-dir=/var/run/secrets/runnel-tls
      - op: replace
        path: /spec/template/spec/containers/0/args/2
        value: --plaintext
      - op: replace
        path: /spec/template/spec/containers/0/readinessProbe/httpGet/scheme
        value: HTTP
      - op: replace
        path: /spec/template/spec/containers/0/livenessProbe/httpGet/scheme
        value: HTTP
      - op: test
        path: /spec/template/spec/containers/0/args/4
        value: --coordinator-url=https://runnel-coordinator.runnel-system.svc:8045
      - op: replace
        path: /spec/template/spec/containers/0/args/4
        value: --coordinator-url=http://runnel-coordinator.runnel-system.svc:8045
      - op: test
        path: /spec/template/spec/containers/0/volumeMounts/0/name
        value: tls
      - op: remove
        path: /spec/template/spec/containers/0/volumeMounts/0
      - op: test
        path: /spec/template/spec/volumes/0/name
        value: tls
      - op: remove
        path: /spec/template/spec/volumes/0
  - target:
      kind: Deployment
      name: runnel-console
    patch: |-
      - op: test
        path: /spec/template/spec/containers/0/args/2
        value: --coordinator-url=https://runnel-coordinator.runnel-system.svc:8045
      - op: replace
        path: /spec/template/spec/containers/0/args/2
        value: --coordinator-url=http://runnel-coordinator.runnel-system.svc:8045
```

The certificate volumes must go: without TLS the operator never writes the
Secrets `runnel-coordinator-tls` and `runnel-broker-tls`, and a pod that
mounts one never starts. The broker keeps its projected coordinator token
(its CA bundle is optional and stays absent), and sends its mint audits
over `http`. A
TLS client cannot talk to a plaintext coordinator or broker, nor a
plaintext client to a TLS one, so the operator, the console (its stream
samples and queue pushes), the coordinator and the broker must agree.

## Publish the images

`make images-push` builds the seven images an install uses (operator,
coordinator, console, applier, shim, broker and query) for linux/amd64 and
linux/arm64 and pushes them to `ghcr.io/runnel-stream`:

```sh
docker login ghcr.io    # an account that may write packages of runnel-stream
make images-push IMAGES_VERSION=0.1.0
```

Each is tagged `runnel-<name>:0.1.0` and `runnel-<name>:<short commit>`.
It needs `docker buildx`. It refuses to run without `IMAGES_VERSION`, with
a leading `v` in it, and with uncommitted or untracked files in the
working tree; `make -n` with the same arguments makes the same checks and
prints the commands without running them. It stops at the first failure,
and running it again is safe. It overwrites a version that was pushed
before, so give each release a new one. The version is the one of the CLI
that will install the images: a CLI released as `v0.1.0` asks for the tag
`0.1.0`.

A new package on ghcr is private: make each of the seven public once, in
its package settings on GitHub, or `runnel up` cannot pull it.

## Running the tests

`make test` runs the local suite (`go test ./...`); `make test-s3` runs it
against the MinIO that `make minio` starts, which the tests that start
coordinators need (they skip without it). `make test-kind` runs the
cluster suite on the kind cluster `runnel-e2e` (`make kind-up` creates it),
and `make soak-kind` the soak, which is not part of `test-kind`. The
cluster has two nodes (`test/kind/kind-config.yaml`): the control-plane,
which runs the system and the test pipelines (it registers without
kubeadm's NoSchedule taint, and `make kind-up` removes that taint should
it be there), and the worker
`runnel-e2e-worker`, labelled `runnel.stream/pool=spot` and tainted
`runnel.stream/spot=true:NoSchedule`, which only the node-loss tests use: they
kill it and start it again. They take about 130 min in all, so they run
only with `RUNNEL_KIND_NODELOSS=1` (a plain `go test -tags kind
./test/kind/` skips them): `make test-kind` skips them and `make
test-kind-nodes` sets the variable and runs them, all or the part
`KIND_NODES_RUN` selects (`make test-kind-nodes
KIND_NODES_RUN='TestNodeLossRecovery/replay'`). A cluster created before
the worker existed has only one node, and kind cannot add one to a
running cluster: `make kind-up` refuses it with `the
cluster has no worker node`, and `make kind-down kind-up` recreates it
once. `make kind-up` waits for both nodes to be Ready. It also runs a
local registry for the cluster, the Docker container
`runnel-e2e-registry` (registry:2 on `127.0.0.1:5001`, joined to the kind
network; `make kind-down` removes it), pushes the rills `devnull` and
`random` to it as `localhost:5001/rills/<name>:<version>`, tells the nodes'
containerd to reach it over plain HTTP, and writes its address in the
cluster to `bin/kind-registry` for `TestRillPipelineE2E`. The credential
compatibility matrix (`TestCredentialCompat`, about 12 minutes) needs two more images, the broker's test build and the clients'
image (Python with boto3 and google-auth, AWS CLI v2, the gcloud CLI; about
1 GB), which `make kind-up KIND_COMPAT=1` builds and loads; it runs only
with `RUNNEL_KIND_COMPAT=1`, so `make test-kind` skips it, and `make
test-kind-credentials` sets the variable and runs it. It switches the
cluster's broker to the test build and back; a run killed in between
leaves the test build in place until the next run of the matrix, or
`make kind-up`, restores it. A node-loss test
that ended without its cleanups (a `go test` timeout, or an interrupt)
can leave the worker's container stopped: the next node-loss test starts
it again, but until it runs `make kind-up` and `make kind-load` fail
(with Docker's own error from `docker exec`, or the worker not Ready):
run `docker start runnel-e2e-worker`. Such a test also
leaves its namespaces behind, `e2e-testnodeloss…` or `e2e-testnodeblip…`,
whose Runs would restart on the worker once it runs again and share it
with later tests. Delete them:

```sh
kubectl --kubeconfig bin/kind-kubeconfig --context kind-runnel-e2e get ns -o name \
  | grep -E '^namespace/e2e-testnode(loss|blip)' \
  | xargs -r kubectl --kubeconfig bin/kind-kubeconfig --context kind-runnel-e2e delete
```

A worker the node-loss tests could not bring back (its address changed on restart,
or its Node did not return after a repair) fails every later node-loss
test of the same `go test` at once with `make kind-down kind-up`. The long
forms and knobs, all read from the environment (the `make` variables are
passed on the command line, `make soak-kind SOAK_BYTES=8Gi`):

| Variable | Read by | Default | What it does |
|---|---|---|---|
| `TEST_TIMEOUT` | `make test`, `make test-s3` | `20m` | the per-package time limit of the local suite |
| `RUNNEL_TEST_S3_ENDPOINT` | the local suite | unset: the tests that need a store skip | the MinIO the tests use; `make test-s3` sets `http://127.0.0.1:9000` |
| `RUNNEL_TRIMCHAOS_FULL` | `test/trimchaos`, `TestTrimUnderChaos` | unset: 1 GiB at 16 MiB/s | any value: the long form, 4 GiB at 32 MiB/s; it refuses to start with less than 50 GiB free where the local MinIO keeps its data (`bin/minio-data`, or `RUNNEL_TRIMCHAOS_DATA_DIR`) |
| `RUNNEL_PARALLEL_TRIM_FULL` | `test/parallel`, `TestParallelTrim` | unset: 128 MiB | any value: the full form, 1 GiB and more replica kills |
| `RUNNEL_MODEL_SEEDS` | `internal/coord`, `TestModelTrimCleanupRecovery` | `500` seeds of 120 steps (a few seconds) | the number of seeds; a failure names its seed and step |
| `KIND_TEST_TIMEOUT` | `make test-kind` | `90m` | the time limit of the cluster suite (without the node-loss tests) |
| `KIND_NODES_TIMEOUT` | `make test-kind-nodes` | `180m` | the time limit of the node-loss tests |
| `KIND_NODES_RUN` | `make test-kind-nodes` | `TestNodeLoss\|TestNodeBlip` | the `go test -run` pattern: which node-loss tests run; passed in single quotes, so no `'` in it, and `$$` for a `$` |
| `RUNNEL_KIND_NODELOSS` | `test/kind`, `TestNodeLoss*`, `TestNodeBlip` | unset: skipped | `1` runs the node-loss tests; `make test-kind-nodes` sets it |
| `KIND_COMPAT` | `make kind-up`, `make images` | unset | `1` also builds (and `kind-up` loads) the images `runnel-broker-fake:dev` and `runnel-compat:dev` of the credential compatibility matrix |
| `KIND_COMPAT_TIMEOUT` | `make test-kind-credentials` | `30m` | the time limit of the credential compatibility matrix |
| `RUNNEL_KIND_COMPAT` | `test/kind`, `TestCredentialCompat` | unset: skipped | `1` runs the credential compatibility matrix; `make test-kind-credentials` sets it |
| `RUNNEL_KIND_SOAK` | `test/kind`, `TestSoak` | unset: skipped | `1` runs the soak; `make soak-kind` sets it |
| `SOAK_BYTES` | `make soak-kind` (as `RUNNEL_SOAK_BYTES`) | `32Gi` | the soak's size, a quantity |
| `SOAK_RATE` | `make soak-kind` (as `RUNNEL_SOAK_RATE`) | `8Mi` | the soak's source pace per second, a quantity; `32Mi` needs a machine with memory to spare |
| `KIND_SOAK_TIMEOUT` | `make soak-kind` | `4h` | the soak's time limit; it covers the test's own deadline at the default pace (3 × bytes/rate + 10 min) and its set-up |
| `RUNNEL_LOCALUP_TAG` | `test/localup` (build tag `localup`) | unset: the test fails | the tag of the published images `runnel up` installs |
| `RUNNEL_KIND_DUMP_DIR` | `test/kind`, the soaks | unset | a directory where a failed soak also writes the whole listing of its run's objects and the coordinators' whole logs |
| `RUNNEL_KIND_SOAK_FORCE_FAIL` | `test/kind`, the soaks | unset | `1` fails the soak on purpose after its first hand-over, to see the failure path and its evidence; a debugging knob |

The end-to-end test of `runnel up` (`test/localup`) is in none of the
`make` targets. It creates the local cluster `runnel-local` in this
machine's Docker with published images, runs `random` → `devnull` in it,
stops and starts it, looks the run up in the history, and deletes the
cluster:

```sh
RUNNEL_LOCALUP_TAG=0.1.0 go test -tags localup ./test/localup/ -count=1 -v -timeout 45m
```

It fails without `RUNNEL_LOCALUP_TAG` (the tag of the images), with a
shorter `-timeout`, and when a container `runnel-local-control-plane`
exists already: it does not touch a cluster it did not make. Ctrl-C ends
it with its cleanup; if it was killed, `runnel down --delete-data` deletes
what it left.

`RUNNEL_CHAOS_SEED` (`test/trimchaos`) and `RUNNEL_KIND_CHAOS_SEED`
(`test/kind`) pin a chaos test's random choices; each such test logs its
seed. `make soak-kind` also refuses to start with less than 20 GiB free on
the kind node.

The cluster suite needs memory on the kind node. `TestCoordinatorScaling`
runs three coordinators beside the test MinIO (memory request 1Gi); on a
node with too little memory to spare the node stops answering for minutes
and the test fails with `TLS handshake timeout` from the API server. That
is the machine, not the product: seen 2026-11-22 on a Docker VM of 7.9 GB
that other containers shared (under 1 GB available), with every other test
of the suite passing. Rerun it alone once the VM has about 2 GB free:
`go test -tags kind ./test/kind/ -run '^TestCoordinatorScaling$' -count=1 -v`.
