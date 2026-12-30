# Credentials

A node that calls Google Cloud or AWS, or needs a static token, gets its
credentials from Runnel instead of from keys in the Pipeline. A person
makes a **Credential** once (a service-account key, an AWS role, a set of
static values) and grants it to projects; a node **declares what it
needs**; when a Run starts, the operator picks one Credential per kind for
each node and freezes the choice; the node's pod asks the **credential
broker** for short-lived credentials minted from it, and the program finds
them the way its SDK always looks for credentials. Long-lived material
never reaches a pod, except static values, which do not expire.

This guide is for both sides: people who write Pipelines and rills, and
the people who run Runnel (the last sections). Installing the broker is in
`deploy/README.md`, "Credential broker".

Contents:

- [Kinds and sources](#kinds-and-sources)
- [Making a Credential and granting it](#making-a-credential-and-granting-it)
- [How a node declares what it needs](#how-a-node-declares-what-it-needs)
- [Defaults and warnings](#defaults-and-warnings)
- [What the program sees](#what-the-program-sees), with [notes per SDK](#notes-per-sdk)
- [The compatibility matrix](#the-compatibility-matrix)
- [Limits](#limits)
- [Trust boundaries](#trust-boundaries)
- [Operating the broker](#operating-the-broker)

## Kinds and sources

A Credential is cluster-scoped, named by a DNS label, and has one kind
(which never changes) and one source:

| Kind | Source | Material (the Secret's keys) | What a node gets |
|---|---|---|---|
| `gcp` | `gcp-key` | `key.json`: a service-account key file | an access token of that service account, about 1 h, with the need's scopes |
| `gcp` | `gcp-impersonate` | `key.json`, or nothing: then the broker's own identity | an access token of `source.serviceAccount`, impersonated, 1 h, with the need's scopes |
| `aws` | `aws-keys` | `accessKeyId`, `secretAccessKey` | a session token from GetSessionToken, 1 h, **not** narrowed (see [Defaults and warnings](#defaults-and-warnings)) |
| `aws` | `aws-assume-role` | `accessKeyId`, `secretAccessKey` | an AssumeRole session of `source.roleARN` (with `source.externalID` if set), 1 h, narrowed by a session policy from the need's permissions |
| `static` | `static` | any keys, 512 KiB in all | the values themselves, as files; they do not expire |

`source.region` picks the AWS STS region (`us-east-1` when unset). Plain AWS
keys are never handed to a pod: `aws-keys` gives session tokens only.

## Making a Credential and granting it

Credentials are made through the console's API (`PUT
api/credentials/{name}`, then `PUT api/credentials/{name}/material`; see
`docs/guide/console.md`, "Credentials"), or from a terminal with your
kubeconfig:

```sh
runnel credential create gcp-analytics --kind gcp --source gcp-key \
  --project analytics --default-for analytics \
  --from-file key.json=./analytics-sa.json
runnel credential create aws-reports --kind aws --source aws-assume-role \
  --role-arn arn:aws:iam::123456789012:role/reports --region eu-west-1 \
  --project analytics \
  --from-file accessKeyId=./id --from-file secretAccessKey=./secret
runnel credential rotate gcp-analytics --from-file key.json=./new-sa.json
runnel credential list
runnel credential delete aws-reports   # refused while a live Run uses it
```

- `projects` are the projects whose Runs may use the Credential; a Run of
  any other project is refused, at apply and at every mint.
- `defaultFor` (projects of `projects`) makes it the Credential a node of
  that project gets for its kind when the node names none. At most one
  default per kind per project is useful: with two, a node that names
  neither is refused at apply.

**Static values are written once per pod.** The shim writes a `static`
Credential's values into the pod once, at its first successful mint, and
never mints them again: `runnel credential rotate` and removing a project
from `projects` take effect for new pods only, and a running pod keeps the
values it was given. To revoke static values at once, stop or delete the
Runs that use them (and rotate the values at their issuer). gcp and aws
credentials are minted again before they expire, so for them a rotation
or a removed grant takes effect at the next mint.

**The material is written only by the console or `runnel credential`.**
Both write it as the Secret `cred-<name>` in the namespace
`runnel-credentials`, owned by the Credential, and never read it back; only
the broker reads it. A Secret made there by hand, or left by an earlier
Credential of the same name, is not the Credential's: the broker refuses
to mint from it, with `credential "<name>": material was not written for
this credential` in the mint's answer, the node's log and the Credential's
`lastFailure`. Write the material again through the console or `runnel
credential rotate`.

Agents (`runnel mcp`) see Credentials by name only (`list_credentials`:
name, kind, source, grants, defaults, status, warning) and name them in a
node's `credentials`; no tool creates, changes, deletes or reads one.

## How a node declares what it needs

A node declares its needs, one per kind, in the shape of a rill
descriptor's `needs`; a rill node inherits its rill's and may narrow or add
to them (an entry of a kind the rill declares replaces its scopes,
permissions and `optional`). It may name the Credential for a kind in
`credentials`:

```yaml
nodes:
  - id: export
    image: registry.example.com/team/export:1.4.0
    command: [export]
    recovery: replay
    outputs: [output]
    needs:
      - kind: gcp
        name: BigQuery
        scopes: [https://www.googleapis.com/auth/bigquery.readonly]
      - kind: aws
        name: reports bucket
        permissions:
          actions: [s3:PutObject]
          resources: [arn:aws:s3:::reports/*]
    credentials:
      aws: aws-reports        # gcp: the project's default
```

For each need the operator takes the Credential `credentials` names for
the kind, else the project's default for the kind; an `optional` need
without either gets nothing. An optional `aws` need that lists no actions
also gets nothing when the project's default assumes a role. The choice
must be of the need's kind and granted to the Run's project. Otherwise
the Pipeline is invalid at apply, with messages such as

```
node "export": needs a gcp credential: name one or set a default for project "analytics"
node "export": credential "aws-reports" is not granted to project "analytics"
node "export": aws credential "aws-reports" assumes a role: list the permissions the node needs
node "export": names a static credential but does not need one
```

A node that does not want its project's default for an optional need names
none: `credentials: {gcp: ""}`. A need that is not optional still fails
without a Credential. What the empty name does and does not promise:

- **Write the quotes.** `gcp:` or `gcp: null` is not an empty name. Written
  directly to the API server (a create, a merge patch), it is dropped
  without an error, and the node gets the project's default. A Pipeline
  written through the console or `runnel mcp` is not applied instead, and
  the answer says why.
- **Runnel mints nothing for that kind.** That does not mean the program
  has no cloud identity: it may still find the cluster's own (instance
  metadata, variables injected into the pod) if the cluster lets pods reach
  it. Block that in the cluster if it matters. The storage of the `js` and
  `pytorch` rills never asks the machine's metadata server; it does use an
  identity that the pod's environment names. The `gcs-*` and `s3-*` rills
  use whatever their SDK finds, so do not make their need optional to
  refuse it.
- **It needs an operator that knows it.** An older one gives the default:
  see [Upgrades](operations.md#upgrades) before the first use and before a
  rollback.

The choice is **frozen when the Run starts**: changing a node's
`credentials` or a project's default later affects new Runs only. The
grant is not frozen: removing a project from a Credential's `projects`
refuses the Run's next mint (the node's log says why), and the program
fails only once the credential it holds expires. Static values are not
minted again: they are written once per pod, so a rotation or a removed
grant reaches new pods only; stop or delete the Run to revoke them at once.

## Defaults and warnings

What a need leaves out is filled in broadly, and the console says so: a
Pipeline written through the Bundle (console, `runnel mcp`) comes back with
a warning in `validMessage`.

| The need | What the node gets | Warning |
|---|---|---|
| `aws` with `actions` and no `resources` | a session policy allowing those actions on `Resource: "*"` | `its aws permissions name actions but no resources: the session allows all resources for these actions` |
| `aws` with `actions` and the resource `"*"` | the same: those actions on every resource | `its aws permissions name the resource "*": the session allows all resources for these actions` |
| `aws` without `permissions`, on `aws-assume-role` | refused at apply; an `optional` need gets nothing when the Credential is only the project's default | (an error, above); none when skipped |
| `gcp` without `scopes` | the scope `https://www.googleapis.com/auth/cloud-platform` | `its gcp need names no scopes: it gets the full cloud-platform scope` |
| any `aws` need, on `aws-keys` | an unscoped session token: plain keys cannot be narrowed | the Credential's own warning, `plain keys: sessions cannot be narrowed to the node's permissions`, in the console's `GET api/credentials` and in `list_credentials` |

Permissions narrow an AssumeRole session; they cannot widen it beyond what
the role allows. Name resources and scopes, and prefer `aws-assume-role`
to `aws-keys`.

## What the program sees

Nothing in the Pipeline holds a key. The shim (Runnel's process in every
node pod) asks the broker for each of the node's credentials before it
starts the program, waiting for the first answer, and again before each
expiry: 5 minutes before, or half the lifetime if that is shorter. It
serves what it holds on a loopback address of the pod, in the forms the
SDKs read by default, and as files:

| Kind | Where the program finds it |
|---|---|
| `aws` | the container credentials endpoint: `AWS_CONTAINER_CREDENTIALS_FULL_URI` (`http://127.0.0.1:<port>/…`) with `AWS_CONTAINER_AUTHORIZATION_TOKEN`, which every AWS SDK and the AWS CLI read in their default chain. The file `/runnel/tokens/aws` holds the same keys in `credential_process` form: `credential_process = cat /runnel/tokens/aws` in an AWS config file works too |
| `gcp` | a stand-in for the GCE metadata server: `GCE_METADATA_HOST`, `GCE_METADATA_IP` and `GCE_METADATA_ROOT` (the name the gcloud CLI reads) point at the shim, which answers the service-account, token, email, scopes and project-id paths the Google client libraries and gcloud read for application default credentials. `project/numeric-project-id` answers the placeholder `0`, not the project's number (the broker does not know it): gcloud reads it only to tell that it runs on GCE. The file `/runnel/tokens/gcp` holds the bare access token |
| `static` | the files `/runnel/credentials/<credential>/<key>`, one per value |

A node with an `aws` credential should act as that Credential, so the shim
takes from the program's environment the variables that would come before
it. These are the ones Runnel knows of, for the AWS SDKs for Go, Python
(botocore), JavaScript and Java and for the AWS CLI:

- static keys: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
  `AWS_SESSION_TOKEN`, `AWS_CREDENTIAL_EXPIRATION`, and the old names
  `AWS_ACCESS_KEY`, `AWS_SECRET_KEY` and `AWS_SECURITY_TOKEN`;
- the web identity a cluster may inject into pods:
  `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_ARN`, `AWS_ROLE_SESSION_NAME`;
- profiles and key files: `AWS_PROFILE`, `AWS_DEFAULT_PROFILE`,
  `AWS_CREDENTIAL_FILE`, `AWS_SHARED_CREDENTIALS_FILE` and `BOTO_CONFIG`;
  the last two are set to `/dev/null`, so that the image's
  `~/.aws/credentials` and boto's `/etc/boto.cfg` and `~/.boto` are not
  read either. `gsutil` also reads `BOTO_CONFIG`, so on a node with an `aws`
  credential it ignores its boto config file;
- another container endpoint: `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` and
  `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`; the shim's own two variables
  above replace those a cluster injects (EKS Pod Identity);
- the Bedrock API key `AWS_BEARER_TOKEN_BEDROCK`.

That includes those the node's own `env` sets; the node's log names the
ones removed or replaced, never their values. To use keys of your own, give
the node no `aws` credential (`credentials: {aws: ""}` where the need is
optional).

`AWS_CONFIG_FILE` stays, for settings such as the region. Put the settings
in `[default]`; a named profile is not selected. What such a file, or the
image's `~/.aws/config`, says about credentials (keys, `credential_process`,
`role_arn`) still comes before the Credential.

For `gcp` the shim replaces its own variables above and removes nothing
else: `GOOGLE_APPLICATION_CREDENTIALS`, when the node sets it, is used
instead of the Credential.

That is the rule for a program of your own (`python`, `shell`, an image).
The ready-made rills for S3, Cloud Storage and BigQuery, and `js`, are
stricter, because the node's `env` is written by whoever edits the Pipeline
and the Credential is the operator's. When the node has an `aws`
credential they use no other `AWS_` variable than the region
(`AWS_REGION`, `AWS_DEFAULT_REGION`) and the retry settings: not
`AWS_ENDPOINT_URL` or `AWS_ENDPOINT_URL_S3`, not `AWS_CONFIG_FILE`, not
`AWS_CA_BUNDLE`. When it has a `gcp` credential they do not use
`GOOGLE_APPLICATION_CREDENTIALS`, an emulator's variable such as
`STORAGE_EMULATOR_HOST`, or `GOOGLE_CLOUD_UNIVERSE_DOMAIN`. With either
they trust only the certificate authorities of their image, not
`SSL_CERT_FILE` or `SSL_CERT_DIR`. The node's log
names the variables that were not used. Without a credential of that kind
the variables hold: that is how a node reaches MinIO or another
S3-compatible store with keys of its own. `sqs` and `pubsub` take nothing
but the Credential.

Files are replaced atomically and readable by the program's user only; a
token file whose credential expired is removed.

If the broker cannot be reached, or refuses, the shim keeps serving the
credential it holds until that expires, and tries again (from 1 s,
doubling to 30 s; a refusal waits 30 s). Once it has expired the endpoints
answer `503` and the program's SDK reports an error; the reason is in the
node's log as `credential <kind>: <reason>` (once per change of reason,
and `credential <kind>: minted again` when it recovers). An expired
credential is never served.

### Notes per SDK

- **boto3 / botocore** (and the AWS CLI, which uses botocore) refresh
  container credentials 15 minutes before expiry (advisory) and 10 minutes
  before (mandatory), while the shim mints a new one 5 minutes before.
  Within that window every botocore call that needs credentials asks the
  shim's endpoint again and gets the same credential until the shim has
  minted. These are local calls, answered from the shim's cache: expected,
  and harmless.
- **AWS SDK for Go v2, Java, JavaScript**: the default chain's container
  provider; they cache the credentials and ask the shim again near or at
  their expiry.
- **AWS SDK for Go v2** refreshes 5 minutes before expiry (its cache's
  `ExpiryWindow`, the same as the shim's margin), so near expiry it may
  ask the shim's endpoint on every call until the shim has minted:
  expected, and harmless. (The `Expires` it reports is moved earlier by
  that window.)
- **google-auth (Python), golang.org/x/oauth2/google, cloud.google.com/go,
  Java**: application default credentials find the metadata stand-in
  through `GCE_METADATA_HOST`; they refresh as on GCE.
- **gcloud CLI**: finds the metadata stand-in through `GCE_METADATA_ROOT`
  and takes the placeholder numeric project id as proof it runs on GCE.
  It is part of the compatibility matrix below; until the matrix has
  passed on a cluster, treat it as unverified. `gcloud
  --access-token-file=/runnel/tokens/gcp …` works without the stand-in.
- **DuckDB** (the `duckdb` rill): the rill reads the node's credentials
  from the shim and installs them as DuckDB secrets, refreshing them
  between statements. A statement may keep the credential it started
  with, so each statement must finish within that credential's remaining
  lifetime (AWS: at most about 55 minutes, as the secret is replaced
  5 minutes before expiry; GCP: about an hour); split a longer one.

## The compatibility matrix

`test/kind/credentials_test.go` (`TestCredentialCompat`) proves the forms
above against real clients. The broker runs its test build (Dockerfile
target `broker-fake`, build tag `brokerfake`; never in a release image)
with `--fake-ttl=2m`: it mints made-up credentials that expire after
2 minutes, each with a serial. Six clients, each a node of one Run, fetch
their node's credentials every 20 s for 8 minutes through their default
chain:

| Client | Call |
|---|---|
| boto3 | `Session().get_credentials().get_frozen_credentials()` |
| AWS CLI v2 | `aws configure export-credentials` |
| AWS SDK for Go v2 | `config.LoadDefaultConfig`, then `Credentials.Retrieve` |
| google-auth | `google.auth.default()`, then `refresh` |
| gcloud | `gcloud auth print-access-token` |
| golang.org/x/oauth2/google | `google.FindDefaultCredentials`, then `TokenSource.Token()` |

Each must see at least 4 different credentials (three forced expiries or
more), never a failed fetch and never an expired credential, and every
mint must be audited. The clients' image is the Dockerfile target `compat`
(test/compat), with the clients' releases current at build time. To run
it (about 12 minutes, after the images of about 1 GB are built and
loaded):

```sh
make kind-up KIND_COMPAT=1
make test-kind-credentials
```

The test switches the kind cluster's broker to the test build and back.

## Limits

- One Credential per kind per node, so at most one gcp, one aws and one
  static credential. A program that needs two AWS accounts runs as two
  nodes.
- Plain AWS keys (`aws-keys`) give unscoped session tokens: whatever the
  keys may do, the node may do. Use `aws-assume-role` to narrow.
- AWS sessions and impersonated GCP tokens last an hour; a `gcp-key`
  token is about an hour (Google sets it). A Run lasts as long as it
  likes: the shim refreshes before each expiry.
- DuckDB reaches clouds through the `duckdb` rill only, with the limit per
  statement above.
- OAuth credentials of a user (a person's Google or GitHub sign-in) are
  not a kind yet.
- A Pipeline holds at most 1000 nodes (the bound keeps the API server's
  cost estimate of the per-node credential rules within its budget).

## Trust boundaries

What the broker gives a node, anything that runs as or inside that node's
pod can use:

- **exec, attach and port-forward into a Run's pod.** Whoever may
  `kubectl exec` (or attach, or port-forward) into a pod of a Run can read
  its projected broker token, `/var/run/secrets/runnel/broker/token`, and
  mint the node's credentials until the token expires (at most an hour) or
  the pod ends, and read what the shim holds. Runnel's roles grant exec to
  nobody; grant it in environment namespaces only to those who may hold
  the credentials of the pipelines there (`deploy/README.md`, "Credential
  broker").
- **The metadata stand-in serves the whole pod.** The shim listens on the
  pod's loopback address, which every container of the pod shares: a
  sidecar can read the gcp token as the program can. (The AWS endpoint
  asks for `AWS_CONTAINER_AUTHORIZATION_TOKEN`, which only the program's
  environment holds, unless the pod shares its process namespace.)
- **DuckDB SQL can read the node's credentials.** The `duckdb` rill
  reads them from the shim, and a query can read what the node holds (the
  token files under `/runnel/tokens`, the environment). Whoever writes
  the rill's SQL can see the node's credentials: grant such a node only
  credentials its SQL's author may hold.
- **The code of a `python` node can read the node's credentials.** Whoever
  writes it can see them, and so can the packages it installs, when they
  are installed and when they are imported: grant such a node only
  credentials its author may hold, and install only packages you trust.
  The same goes for the script of a `shell` node, which installs nothing.
  The code of a `js` node cannot read a token, but its `storage`
  calls act with the node's credentials: grant such a node only what its
  author may use.
- **Whoever writes a Pipeline** in a project can use every Credential
  granted to that project, through any node: grants are per project, not
  per person or per Pipeline.
- **`gcp-impersonate` without material uses the broker's own Google
  identity.** Whatever service accounts that identity may impersonate,
  every console user can hand to any project, by making a Credential that
  names one as `source.serviceAccount`. Give the broker's identity no
  impersonation rights (`roles/iam.serviceAccountTokenCreator`) unless
  that is intended, and then only on the service accounts meant for it.

## Operating the broker

The broker is the Deployment `runnel-broker` in `runnel-system`; its
flags, RBAC, TLS and admission policy are in `deploy/README.md`, "Credential
broker".

**Audit.** Every mint request, granted or not, is one line in the broker's
log:

```
credential mint run=<namespace/run> node=<node> credential=<name> kind=<gcp|aws|static> expires=<RFC 3339> outcome=<ok|refused:<reason>|error:<reason>>
```

Fields not known when a request was refused are `-` (an unknown token
has no run). Granted mints are logged at Info, others at Warn. Requests
refused before the broker knows who asks (a bad body, a token not
accepted) are logged at most once a second; the next line written says
how many were not. The reason
never holds material: errors of a source are redacted of the Secret's
values. The Credential's status keeps `lastMint` and the last failure
(`lastFailure`, `lastFailureTime`), written at most about once a minute
per credential, and shown by the console's API, `list_credentials` and
`runnel credential list`.

**In the run history.** Every mint the broker answers is also kept with
the run history: one row of the `mints` view
(`{ts, namespace, run, node, credential, kind, expiry, outcome}`, the
same fields and outcome as the audit line; never material), which
`query_history` and the console's SQL read, for example
`SELECT * FROM mints WHERE outcome <> 'ok' ORDER BY ts DESC`. The broker
sends them to the coordinator in batches (every 10 seconds, or 100 at a
time), as its own service account, with a projected token and the
operator's CA bundle (`--coordinator-url`, `deploy/README.md`). A mint
never waits for this and never fails because of it: the audits of ok
mints wait in a queue of 1000, those of refused and failed mints in their
own queue of 100, and past them, or when the coordinator does not take a
batch, are dropped and counted
(`runnel_broker_mints_dropped_total{reason}`) and logged. A request
refused before the broker knows who asks (a body it cannot read, a token
it does not accept) is not kept in the history at all: it is counted in
`runnel_broker_mint_refusals_total{reason}`, and its audit line is
written at most once a second, so a flood of them neither pushes real
audits out nor fills the log. A batch whose
fate is unknown (a timeout, an error answer) is not sent again, since the
coordinator would keep it twice; only a batch whose connection could not
be made is tried again, 3 times in all. The audit line above is written
either way, so the broker's log stays the complete record. See
[Run history](history.md).

**Metrics.** `runnel_broker_mints_total{kind, outcome}`,
`runnel_broker_mints_dropped_total{reason}` and
`runnel_broker_mint_refusals_total{reason}`, on port 9090
(`docs/guide/operations.md`, "Metrics reference", with an alert on
refused and failing mints).

**When the broker is down or a source fails.** Running programs keep the
credential they hold until it expires (up to an hour after the last mint;
the shim refreshes 5 minutes before expiry, so a broker outage shorter
than that costs nothing). After that the program's SDK gets `503` and the
node's log says `credential <kind>: <reason>`; the shim keeps trying and
serves the new credential as soon as one is minted. A new pod's shim
waits for its first mint attempt (at most about 60 s) before the program
starts; if that attempt fails, the program starts anyway, the credential
endpoints answer `503` until a mint succeeds, and the node's log says
why. Two replicas and a
PodDisruptionBudget keep one broker up through node drains and rollouts.

**TLS off.** With the operator's `--tls=false` the broker must run with
`--plaintext` instead of `--tls-dir`, and the operator's `--broker-addr`
is then `http://runnel-broker.runnel-system.svc:8443` (its default with
`--tls=false`; an `https` address is refused). Tokens and credentials then
cross the network in the clear: for tests only (`deploy/README.md`, "Turn
TLS off").
