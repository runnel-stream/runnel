# Alerts

A Notifier posts to a webhook when a Run ends: a Slack line, or a signed
JSON body for your own receiver. By default it reports Runs that failed;
it can report Runs that succeeded as well. Each Run is reported at most
once per Notifier, but delivery is at least once: a receiver may see the
same delivery twice and should drop the repeat.

This guide is for people who want to be told when a pipeline fails.
Installing Runnel and enrolling a namespace are in `deploy/README.md`.
What an operator of the platform needs to know (who does what, the
rights, the egress rules and their flags, upgrading) is in
`docs/guide/operations.md`, "Alerts (Notifiers)".

Contents:

- [What is reported](#what-is-reported)
- [Declaring a notifier](#declaring-a-notifier): [the Secret](#the-secret-first), [the fields](#the-fields)
- [The JSON body](#the-json-body), [headers](#headers) and [verifying the signature](#verifying-the-signature)
- [The Slack line](#the-slack-line)
- [Tries, waits and at-least-once](#tries-waits-and-at-least-once)
- [Status](#status) and [what `Ready` says](#what-ready-says)
- [Where a notifier may post](#where-a-notifier-may-post)
- [Send test](#send-test)
- [Pause, change and delete](#pause-change-and-delete)
- [The console and agents](#the-console-and-agents)
- [What to know](#what-to-know)

## What is reported

A Notifier reports the Runs of its own namespace (environment) that end
as follows:

| The Run | Reported as |
|---|---|
| a top-level Run (no `parentRun`) that ends `Failed`, a failure at start included | `failed` |
| a top-level Run that ends `Succeeded` | `succeeded`, when the Notifier asks for it |
| a top-level Run that ends `Cancelled`, by a person or for any other reason | never |
| a queue item's Run, once the item has failed for good: its last attempt ended `Failed`, or was cancelled for the item timeout (`itemTimeout`) | `failed` (a timed-out attempt's payload shows phase `Cancelled`) |
| a queue item's Run, once the item is done | `succeeded`, when the Notifier asks for it |
| a queue item's attempt that will be retried | never |
| a queue item's Run that a person cancelled | never |
| a Run started by another Run (it has a `parentRun`) | never |

The queue dispatcher decides when a queue item has ended for good. It
then marks that last Run with the annotation
`runnel.stream/queue-item-state`, set to `done` or `failed`. A Run of a
queue without that mark is never reported. That includes an attempt the
queue will retry, and a Run carrying the queue's label that the queue
never accepted, such as one made by hand.

Which Notifiers serve a Run is decided once, at the operator's first pass
over the Run after it ended. A Notifier serves the Run when all of these
hold:

- it is in the Run's namespace;
- it was made no later than the Run's end (`status.completionTime`);
- the event is in its `events`;
- the Run's pipeline is in its `pipelines`, or `pipelines` is empty.

The operator writes the Notifiers that serve a Run into the Run as soon
as it sees the Run end, before any try, and a busy operator does not
delay this. It never tries to report a Run that it first sees more than
**1 hour** after the Run ended. After an operator outage shorter than
that, the Runs that ended during it are still reported. Older Runs are
not, so a receiver never gets a flood of late reports: their entries are
written `Skipped` with `the run ended more than 1h before the operator
saw it: not reported`, the operator logs one line, and the Run gets one
Warning event, `NotReportedLate`, once. A Run that has its entries is
tried until they end, however long that takes. A Notifier made after a
Run ended never reports it, so making a Notifier never sends old Runs.

At most **32** Notifiers serve one Run, the first 32 by name. If more
match, the Run gets one Warning event, `TooManyNotifiers`, and the others
send nothing for it.

## Declaring a notifier

### The Secret first

The webhook URL is a secret: a Slack incoming-webhook URL lets anyone
post to the channel. So the URL never goes into the Notifier, the Bundle,
a status, an event or a log. It goes into a Secret that a person sets in
the console: on the Secrets tab, or with
`PUT /api/envs/<project>/<env>/secrets/<name>`. The keys are:

| Key | Holds |
|---|---|
| `url` (or the name in `secretRef.urlKey`) | the webhook URL: `https`, a host, any port, no user or password, at most 2048 bytes; spaces around it are trimmed |
| the name in `secretRef.signingKey` (optional, `json` only) | the HMAC secret the body is signed with |

The console makes such a Secret with type `Opaque` and the label
`runnel.stream/managed-by=runnel-console`. The operator uses only a
Secret with that label and type `Opaque`; any other makes the Notifier
not Ready (`SecretNotFromConsole`). Service-account-token and
docker-config Secrets are refused by their type. The label is what marks
a Secret as usable, and no admission rule guards it: anyone who may
create or patch Secrets in the environment namespace can put it on an
`Opaque` Secret. The value of such a Secret is then used only as a
webhook URL or HMAC key and is never shown: statuses, events and logs
name the host of an https URL at most. The operator reads the Secret at
each send and keeps nothing.

### The notifier

`format` and `secretRef.name` are required. The other values below are
the defaults:

```yaml
apiVersion: runnel.stream/v1alpha1
kind: Notifier
metadata:
  name: ops                       # a DNS label of at most 63 characters
  namespace: team-a
spec:
  format: json                    # json or slack
  events: [failed]                # failed, succeeded or both
  pipelines: []                   # empty: every pipeline of the environment
  secretRef:
    name: ops-webhook             # a Secret set in the console
    urlKey: url
    signingKey: key               # json only; no default: unsigned without it
  suspend: false
```

In a Runnel project environment, write the Notifier into the
environment's Bundle: use the console's Alerts tab, or the agents'
`apply_notifier`. The environment's applier then applies it, as it does
Pipelines, Queues and Schedules.

```sh
kubectl get notif -n team-a
```

```
NAME   FORMAT   EVENTS       SUSPEND   DELIVERED   FAILED   AGE
ops    json     ["failed"]   false     12          0        3d
```

`notif` is the short name.

### The fields

| Field | Type | Default | Limits and meaning |
|---|---|---|---|
| `format` | `slack` or `json` | none | required; [the Slack line](#the-slack-line) or [the JSON body](#the-json-body) |
| `events` | list of `failed`, `succeeded` | `[failed]` | one or both, each once |
| `pipelines` | list of names | empty | at most 100 Pipeline names; empty means every pipeline of the environment. A name that does not exist matches nothing |
| `secretRef.name` | string | none | required; a Secret set in the console, in the same namespace |
| `secretRef.urlKey` | string | `url` | the key of the URL in the Secret |
| `secretRef.signingKey` | string | none | the key of the HMAC secret; `json` only (refused with `slack`) |
| `suspend` | bool | `false` | `true`: nothing is reported, and the Runs that end meanwhile are never reported, not even after a resume |

A Notifier written through the Bundle is checked before it is stored.
The write is refused when:

- the Secret was not set in the console (recorded in the Bundle's
  `runnel.stream/console-secrets`);
- `spec` or `spec.secretRef` holds a field outside the table above;
- any string anywhere in the object contains `://`, wherever it is (a
  value, a label, an annotation, a key). The answer is `a webhook URL
  goes in a Secret set in the console, never in the Bundle`, and it never
  repeats the string;
- a `pipelines` item is not a valid Pipeline name;
- a key name is not a valid Secret key;
- `signingKey` is set with `format: slack`;
- the object carries the annotation `runnel.stream/test-delivery`.

The applier refuses an object with a URL in it too, and drops the test
annotation from what it applies.

## The JSON body

`format: json` posts this body (`Content-Type: application/json`):

```json
{
  "version": 1,
  "event": "failed",
  "project": "shop",
  "environment": "prod",
  "run": {
    "name": "orders-1765962000",
    "uid": "7c0e5b8e-3a43-4bbf-9d0e-8f1b2a6c9e11",
    "pipeline": "orders",
    "phase": "Failed",
    "message": "node load failed: exit code 1",
    "startedAt": "2026-12-17T09:00:00Z",
    "finishedAt": "2026-12-17T09:03:12Z",
    "startedVia": "cron",
    "schedule": "nightly"
  },
  "failedNodes": [
    {"id": "load", "message": "exit code 1: connection refused"}
  ]
}
```

| Field | Meaning |
|---|---|
| `version` | `1` |
| `event` | `failed`, `succeeded` or `test` |
| `project`, `environment` | the console project and environment of the namespace, from its labels `runnel.stream/owner-project` and `runnel.stream/owner-environment`; empty in a namespace not made by the console |
| `run.name`, `run.uid` | the Run |
| `run.pipeline` | its pipeline |
| `run.phase` | `Failed`, `Succeeded`, or `Cancelled` for a queue item whose last attempt timed out |
| `run.message` | the Run's message, cut to 2000 characters |
| `run.startedAt` | `status.startTime`, else the Run's creation; RFC 3339 in UTC |
| `run.finishedAt` | `status.completionTime`; RFC 3339 in UTC |
| `run.startedVia` | `console`, `mcp`, `cli`, `queue`, `run`, `kubectl` or `cron`, as in the run history |
| `run.schedule` | the Schedule, for a `cron` run; left out otherwise |
| `run.queue`, `run.item` | the queue and the item's key, for a queue item's Run; left out otherwise |
| `failedNodes` | the nodes that ended `Failed`, in the pipeline's order: `id` and `message` (cut to 2000 characters). At most 20; never null (`[]` when none) |
| `moreFailedNodes` | how many failed nodes there were beyond the first 20; left out when 0 |

A [test delivery](#send-test) has `event: test`, no `run` and
`failedNodes: []`.

### Headers

| Header | Value |
|---|---|
| `Content-Type` | `application/json` (also for Slack) |
| `User-Agent` | `runnel-notifier/1` |
| `X-Runnel-Event` | `failed`, `succeeded` or `test` |
| `X-Runnel-Delivery` | the same on every try of one Run to one Notifier: the first 32 hex characters of SHA-256 of `<run uid>/<notifier uid>`. For a test, `test-<token>` |
| `X-Runnel-Signature` | `sha256=<hex>`: the lower-case hex HMAC-SHA256 of the raw body under the signing key. Only when the Notifier has a `signingKey` |

### Verifying the signature

Compute the HMAC over the raw body exactly as it was received, before
any JSON parsing, and compare it in constant time:

```go
func valid(key, body []byte, header string) bool {
	mac := hmac.New(sha256.New, key)
	mac.Write(body)
	want := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(want), []byte(header))
}
```

```python
import hashlib, hmac

def valid(key: bytes, body: bytes, header: str) -> bool:
    want = "sha256=" + hmac.new(key, body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(want, header)
```

To check a saved body by hand (not a constant-time compare):

```sh
echo "sha256=$(openssl dgst -sha256 -hmac "$KEY" -r body.json | cut -d' ' -f1)"
```

The signature proves who sent the body, not when it was sent. Use
`X-Runnel-Delivery` to drop repeats. You can also reject a body whose
`run.finishedAt` is older than you accept.

## The Slack line

`format: slack` posts `{"text": "<one line>"}`, as an incoming webhook
expects:

```
Run orders-1765962000 of orders in shop/prod failed: node load failed: exit code 1
Run orders-1765962000 of orders in shop/prod succeeded
Runnel test delivery from shop/prod (notifier chat)
```

The run message is cut to 2000 characters. The line is made safe so that
a Run's message cannot mention a channel or make a link:

- newlines, tabs and other control characters become spaces, and so do
  line and paragraph separators and invisible formatting characters;
- `&`, `<` and `>` become `&amp;`, `&lt;` and `&gt;`.

A Slack body is never signed.

## Tries, waits and at-least-once

The operator's elected leader sends the deliveries, after the Run has
ended. A delivery never changes a Run's outcome and never holds it up.

- **Five tries**, each with a 10 s timeout from connect to last byte.
  The waits between tries are 10 s, 30 s, 2 m and 10 m, rounded up to
  the whole second (so 10 to 11 s, and so on). The tries and the next try
  time are kept on the Run, so an operator restart picks up where it
  left off.
- **Retried**:
  - network errors and timeouts;
  - answers `408`, `425`, `429` and `5xx`;
  - a Notifier that is not Ready because of something a person can fix
    within the waits: a missing Secret or key, a Secret not set in the
    console, or no access to Secrets.
- **Given up at once**:
  - any other answer, `3xx` included (redirects are not followed);
  - an address that is [refused](#where-a-notifier-may-post);
  - a URL that is not acceptable (`BadURL`).
- **After giving up**:
  - the Run's entry becomes `Failed`;
  - the Notifier's `lastDelivery` says not delivered, and its `failed`
    count grows by one;
  - the Notifier gets a Warning event `DeliveryFailed`: `run <run>: not
    delivered after <n> tries: <message>`.
- **At least once.** Each try is sent first and recorded after. If the
  operator crashes between the two, that one try is sent again, with the
  same `X-Runnel-Delivery`. A receiver that must act only once should
  remember the `X-Runnel-Delivery` values it has seen. A `Delivered`
  entry is never sent again.
- **Pending tries stop** when the Notifier, before the next try, is:
  - suspended: the entry becomes `Skipped` with `notifier suspended`;
  - deleted, or deleted and made again under the same name (a new UID):
    `notifier deleted`;
  - changed so that it no longer asks for this Run's event or pipeline:
    `notifier no longer serves this run`.
- **Each environment has its own share.** Up to 4 tries of one
  namespace's Runs are in flight at once. While they are, its other
  Runs with due tries wait in line, in the order they came, and each try
  that ends lets the next Run in line go; they do not poll, and the
  operator's workers never wait for a receiver. So many Notifiers that
  point at a slow receiver, or one that accepts connections and never
  answers, slow only the reports of their own environment, never those
  of another.
- **The Warning does not wait for the count.** `DeliveryFailed` is
  emitted once the entry is recorded `Failed` on the Run. The count and
  `lastDelivery` on the Notifier are written after it, retried, and
  written again by later passes over the Run if those writes keep
  failing (a write refused as forbidden or invalid is dropped, with one
  log line). These never hold up the Run's other entries. An operator
  restart before then loses that count, never the Warning.

## Status

The operator alone writes `status`:

| Field | Meaning |
|---|---|
| condition `Ready` | whether the Notifier can deliver; see below |
| `lastDelivery` | the last final outcome of a Run's delivery or of a test: `time`, `run` (empty for a test), `event`, `delivered`, `httpStatus` (when there was an answer) and `message` |
| `lastTest` | the last test delivery: `token`, `time`, `delivered`, `httpStatus`, `message` |
| `delivered`, `failed` | Runs delivered and Runs given up on. Tests count in neither, nor do `Skipped` entries |
| `observedGeneration` | the generation the operator last checked |

Each ended Run that a Notifier serves shows where its report stands in
`status.notifications`, one entry per Notifier, at most 32:

| Field | Meaning |
|---|---|
| `notifier`, `notifierUID` | the Notifier when the entry was written |
| `event` | `failed` or `succeeded` |
| `state` | `Pending` (tries remain), `Delivered` (answered 2xx), `Failed` (given up) or `Skipped` (see above) |
| `tries` | the tries made |
| `nextTryTime` | while `Pending`: when the next try is due |
| `httpStatus` | the last answer, when there was one |
| `message` | the last failure, or why the entry was skipped |

```sh
kubectl get run orders-1765962000 -n team-a -o jsonpath='{.status.notifications}'
```

Messages name the host at most, never the URL. A failed try reads, for
example, `hooks.slack.com answered 503`, `<host>: redirect not followed
(302)`, or `<host>: ` followed by one fixed phrase:

- `timed out after 10s`
- `connection refused`
- `connection reset`
- `DNS: no such host`
- `DNS lookup failed`
- `TLS: certificate not trusted`
- `TLS: certificate is not valid for this host`
- `TLS handshake failed`
- `bad response from the server`
- `request failed`
- `cancelled`
- `the request cannot be made`
- `the body cannot be made`

Other messages:

- **A refused address** reads `host <host>: address <ip> is not public`,
  or `host <host>: address is not acceptable` when the address could not
  be read.
- **A try made while the Notifier is not Ready** carries the `Ready`
  message (see [below](#what-ready-says)), without the test-only
  suffix: `Secret ops-webhook not found in this environment; set it in
  the console`, `Secret ops-webhook has no key url`, `Secret ops-webhook
  was not set in the console`, `Secret ops-webhook was not set in the
  console (its type is kubernetes.io/dockerconfigjson, not Opaque)`,
  `the operator may not read Secrets here (runnel-pull-secret-reader is
  not bound)`, or `Secret "a/b" cannot exist: its name is not a valid
  Secret name (…)`. These are retried. `the URL in Secret ops-webhook
  key url: <reason>` gives up at once.
- **A URL refused when the try is made** reads the reason alone, with no
  host: `the URL is not https`, `the URL's host is not a plain name or
  address`, and the other `BadURL` endings below.
- **A `Skipped` entry** reads `notifier suspended`, `notifier deleted`,
  `notifier no longer serves this run`, or `the run ended more than 1h
  before the operator saw it: not reported`.

No text the receiver sends ends up in a status, an event or a log.

Events on the Notifier (`kubectl describe notif ops`), action `Notify`:

- `DeliveryFailed` (Warning): a Run's delivery was given up on (emitted
  even when the count on the Notifier could not be written yet);
- `TestDelivered` (Normal): a test delivery got through;
- `TestFailed` (Warning): a test delivery did not.

On a Run: `TooManyNotifiers` (Warning), and `NotReportedLate`
(Warning): the Run was first seen more than 1 hour after its end, so its
Notifiers are not sent to (`run <run> ended at <time>, more than 1h
before the operator saw it: its <n> Notifiers are not sent to`).

### What `Ready` says

`Ready` is checked when the Notifier changes and once a minute: Secrets
are not watched, so a fixed Secret shows within a minute. The check reads
the Secret but resolves no DNS; addresses are checked at each connect. A
suspended Notifier with a good Secret is Ready. A Ready Notifier's
message is `the Secret and its URL are acceptable`.

| Reason | Message (examples) | What to do |
|---|---|---|
| `Ready` | `the Secret and its URL are acceptable` | nothing |
| `NotEnrolled` | `namespace "team-a" is not enrolled: …`, or `… is labelled but the operator has no access there …` | enrol the namespace (`deploy/README.md`); in a project environment, check that `runnel-console` runs |
| `NoAccess` | `the operator may not read Secrets here (runnel-pull-secret-reader is not bound)` | bind `runnel-pull-secret-reader` to the operator in the namespace. The console does this in every environment it makes; a namespace enrolled by hand must do it itself (`docs/guide/operations.md`, "The rights of notifiers") |
| `SecretNotFound` | `Secret ops-webhook not found in this environment; set it in the console`, or `Secret "a/b" cannot exist: its name is not a valid Secret name (…)` | create the Secret in the console, or fix `secretRef.name` |
| `SecretNotFromConsole` | `Secret ops-webhook was not set in the console`, or `… (its type is kubernetes.io/dockerconfigjson, not Opaque)` | set the Secret in the console. A Secret without the console's label, or not `Opaque`, is not used |
| `URLKeyMissing` | `Secret ops-webhook has no key url` | add the key to the Secret, or fix `secretRef.urlKey` |
| `SigningKeyMissing` | `Secret ops-webhook has no key key` | add the signing key to the Secret, or fix `secretRef.signingKey` |
| `BadURL` | `the URL in Secret ops-webhook key url: the URL is not https`. Other endings: `the URL is empty`, `the URL cannot be parsed`, `the URL has no host`, `the URL's host is not a plain name or address` (a host that is not an address must be ASCII letters, digits, `-` and `.`: write an international name in its `xn--` form), `the URL may not hold a user or password`, `the URL is longer than 2048 bytes`, `host localhost is not public`, `address 10.0.0.1 is not public` | put an acceptable URL in the Secret. At this check, `localhost`, names under `.localhost` and address literals that would be refused are refused already; a name is checked only when it is dialled |

While an operator runs with the test-only flag (see
`docs/guide/operations.md`), every `Ready` message ends with
` (any address allowed: test-only flag)`.

## Where a notifier may post

A Notifier must never be a way to make the operator call services
inside the cluster or the cloud metadata service. So:

- **Only `https`.** The certificate is checked against the system roots,
  with TLS 1.2 or later.
- **Only public addresses.** The host is resolved and the operator checks
  the exact address it is about to connect to, after DNS, for every
  address it tries. A second DNS answer cannot move the connection
  elsewhere. Refused are:
  - IPv4: `0.0.0.0/8`, `10.0.0.0/8`, `100.64.0.0/10`, `127.0.0.0/8`,
    `169.254.0.0/16` (with `169.254.169.254`), `172.16.0.0/12`,
    `192.0.0.0/24`, `192.0.2.0/24`, `192.168.0.0/16`, `198.18.0.0/15`,
    `198.51.100.0/24`, `203.0.113.0/24`, `224.0.0.0/4`, `240.0.0.0/4`
    (with `255.255.255.255`), and the cloud addresses `168.63.129.16`
    (Azure) and `100.100.100.200` (Alibaba Cloud);
  - IPv6: `::`, `::1`, `100::/64`, `2001::/32` (Teredo), `2001:db8::/32`,
    `64:ff9b:1::/48`, `fc00::/7` (with `fd00:ec2::254` and
    `fd20:ce::254`), `fe80::/10`, `fec0::/10`, `ff00::/8`, and any IPv6
    address outside global unicast `2000::/3`;
  - an IPv4 address hidden in IPv6. IPv4-mapped (`::ffff:0:0/96`),
    NAT64 (`64:ff9b::/96`), IPv4-compatible (`::/96`) and 6to4
    (`2002::/16`) addresses are decoded and checked as the IPv4 address
    they hold;
  - the ranges the platform operator adds with `--notify-refuse-cidr`:
    the cluster's own ranges that are publicly routable (see below).
- **No redirects.** A `3xx` gives up at once (`redirect not followed`).
- **No proxy.** `HTTPS_PROXY` and the like are ignored.
- **Bounded answers.** At most 4 KiB of the answer's body is read, then
  dropped; headers are capped at 16 KiB.

**Clusters with public addresses inside.** The built-in list refuses
private ranges. On an IPv6 or dual-stack cluster, or one that uses
public IPv4 ranges for pods or Services, those pod and Service addresses
are not refused until the platform operator lists them with
`--notify-refuse-cidr` (`docs/guide/operations.md`, "Egress of
notifiers").

There are no in-cluster receivers. To send to a service inside the
cluster, expose it on a public https address.

## Send test

The console's Alerts tab has **Send test** on each row, and the route is
`POST /api/envs/<project>/<env>/notifiers/<name>/test`. The console
cannot read Secrets, so it does not send the test itself. It marks the
Notifier with the annotation `runnel.stream/test-delivery`, the
operator makes one try (no retries), and the console waits up to 15 s
for the result:

| Answer | When |
|---|---|
| `200` `{"delivered", "httpStatus", "message", "time"}` | the operator answered this test. A Notifier that is not Ready answers `delivered: false` with its `Ready` message |
| `202` `{"pending": true}` | no answer within 15 s. The mark stays, and the result shows later in `lastDelivery` (event `test`) |
| `404` | no such Notifier in this environment, or one not made through the Bundle |
| `409` | the environment is not ready; or a test of this Notifier is already waiting (one caller at a time); or a newer test replaced this one |
| `429` | four tests are already waiting on this console replica |

The operator sends at most one test per 5 s per Notifier, counted from
the last test sent even when its result could not be written yet, and
one test of an environment at a time: a second waits until the first is
answered. A test is sent outside the operator's workers, so a receiver
that never answers holds up only its own environment's tests, never the
`Ready` checks or tests of another. A test posts
[the test body](#the-json-body) (Slack: `Runnel test delivery from …`)
with `X-Runnel-Delivery: test-<token>`. It writes `lastTest` and
`lastDelivery`, counts in neither `delivered` nor `failed`, and emits
`TestDelivered` or `TestFailed`. A suspended Notifier can be tested.

## Pause, change and delete

- **Pause**: set `suspend: true`. Nothing is reported; pending tries are
  skipped at their next turn. **Resume**: set `suspend: false`. Runs
  that ended while it was paused are never reported.
- **Change**: every field can be changed at any time. A change applies
  to the Runs that end after the operator sees it. A narrowed `events`
  or `pipelines` also skips the pending tries it no longer matches. A
  new Secret or URL is read at the next try.
- **Delete**: its future reports stop, and its pending tries are skipped
  (`notifier deleted`). Its Secret stays; delete that in the console. A
  Notifier made again under the same name is a new Notifier: it reports
  only Runs that end after it was made.

In a project environment, change a Notifier in its Bundle (the console's
Pause, Resume, Edit and Delete do): the applier puts back what the Bundle
holds.

## The console and agents

- **The console**: the Alerts tab of an environment lists, makes, edits,
  pauses, resumes, tests and deletes Notifiers
  (`docs/guide/console.md`, "Alerts"). The environment view
  (`GET /api/envs/<project>/<env>`) holds `notifiers`, each with its
  fields, `ready`, `message`, `lastDelivery` and counts. It names the
  Secret and its keys, never their values.
- **Agents** (MCP): `apply_notifier`, `delete_notifier` and
  `list_notifiers`; `get_environment` shows them too
  (`docs/guide/agents.md`). An agent never asks for the URL and no tool
  sends a test.

## What to know

- **No email**, and no notice of a skipped or missed Schedule fire. A
  Schedule's Run that fails is reported like any other top-level Run.
- **No log of every try.** A Run's entry keeps the last try's outcome and
  the Notifier keeps its last final outcome. Earlier tries are not kept.
- **A Run deleted before its tries finish loses them.** The tries live
  on the Run, and the operator puts no finalizer on it. A top-level Run
  is kept `--keep-ended-runs` (24 h by default) after its end, much
  longer than the tries take (about 14 minutes for all five). A queue
  item's Run is kept only for its Queue's `spec.keepRuns` (24 h by
  default), which may be set to minutes or `0`. When alerts matter, keep
  `keepRuns` at 15 minutes or more. A Run deleted by hand while
  `Pending` is not reported further either.
- **An environment being removed sends no more alerts.** Its Notifiers
  are pruned with its Bundle, so Runs that end during the removal are not
  reported.
- **At least once, not exactly once.** Deduplicate on `X-Runnel-Delivery`.
- **At most 1 hour late.** Runs that ended more than an hour before the
  operator first saw them ended (after a longer outage, or a queue mark
  set late) are not reported; each gets `Skipped` entries and one
  `NotReportedLate` Warning.
- **A slow receiver slows only its own environment.** See "Each
  environment has its own share" above.
- **A queue item's timed-out last attempt is reported as `failed`** with
  phase `Cancelled`; a Run a person cancels never is.
- **Created after the end, never reported.** A Notifier reports only Runs
  that end after it was made, so a new Notifier sends no backlog.
