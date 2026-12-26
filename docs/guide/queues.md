# Queues

A queue runs a list of work items through a pipeline. Each item is a
small JSON object. The queue starts one Run of its pipeline per item, with
the item as the Run's parameters, never more than a set number at once,
retries the items whose runs fail, sets aside the ones that keep failing,
and can tell at any moment what is waiting, running, done and failed, and
why.

This guide is for people who have a list of things to process: a file of
video links, a set of documents, a batch of prompts. Installing Runnel and
enrolling a namespace are in `deploy/README.md`; what an operator of the
platform needs to know about queues (flags, metrics, sizing) is in
`docs/guide/operations.md`, "Queues".
A small working example is in `examples/queue/`.

Contents:

- [Declaring a queue](#declaring-a-queue), [what `Ready` says](#what-ready-says), [pausing](#pausing)
- [Pushing items](#pushing-items): [the HTTP API](#the-http-api), [the `runnel` tool from a workstation](#the-runnel-tool-from-a-workstation), [the tool as a pipeline node](#the-tool-as-a-pipeline-node)
- [Keys, and pushing the whole list again](#keys-and-pushing-the-whole-list-again), [limits](#limits)
- [The life of an item](#the-life-of-an-item), [the Run of an attempt](#the-run-of-an-attempt)
- [The report](#the-report)
- [Requeue and drop](#requeue-and-drop)
- [What "one run at a time per item" covers](#what-one-run-at-a-time-per-item-covers)
- [Access](#access)
- [Sizing and delays](#sizing-and-delays)
- [Known limits](#known-limits)

## Declaring a queue

A `Queue` lives in an enrolled namespace (an environment), beside the pipeline it
runs. Every field is optional; the values below are the defaults, except
`pipelineRef`, which has none, and `maxConcurrent`, set here to 8:

```yaml
apiVersion: runnel.stream/v1alpha1
kind: Queue
metadata:
  name: videos               # a DNS label of at most 63 characters
  namespace: team-a
spec:
  pipelineRef: {name: face-motion}   # every item starts a Run of this pipeline; none: items wait
  maxConcurrent: 8                   # runs in progress at once; 0 pauses; default 1, at most 1000
  maxAttempts: 3                     # runs an item gets before it is set aside; 1 to 100
  retryBackoff: {min: 10s, max: 10m} # wait before the next attempt: min, doubled per failure, at most max
  itemTimeout: 0s                    # a run older than this is cancelled and counts as failed; 0: no limit
  maxRestarts: 3                     # copied to every Run: restarts per node inside one run; at most 1000
  keepFinished: 720h                 # how long a done, failed or dropped item is remembered
  keepRuns: 24h                      # how long the Run object of a finished attempt is kept
```

Durations are Go durations (`90s`, `1h30m`; not `7d`), not negative.
`retryBackoff.max` must not be less than `min`. Every field can be changed
at any time; a change applies to attempts that start after it. A run in
progress keeps the pipeline spec it froze at its start, as every Run does.

```sh
kubectl get mq -n team-a
```

```
NAME     PIPELINE      WAITING   RUNNING   DONE   FAILED   AGE
videos   face-motion   41        8         1190   3        2d
```

`mq` is the short name. `status` also holds `retrying` (items that failed
at least once and wait for their backoff) and `oldestWaitingSeconds` (the
age of the oldest waiting item). Dropped items are not counted in
`status`; `runnel queue stats` shows them.

Deleting a `Queue` deletes its Runs (their pods go with them) without
reporting how they ended, and, later, the coordinator deletes the queue's
items from the object store (`docs/guide/operations.md`, "Queues"). A
queue that is being deleted answers `404` (`no_queue`) on the API as soon
as the coordinator sees the deletion.

### What `Ready` says

The condition `Ready` is `True` while the queue can start runs. When it
is `False`, nothing starts, items wait, and nothing is counted as a
failure. The reason says why:

| Reason | Message (examples) | What to do |
|---|---|---|
| `NotEnrolled` | `namespace "team-a" is not enrolled: label it runnel.stream/environment=enabled and apply deploy/project (in a Runnel project environment runnel-console manages the label and these bindings and restores them: check the console instead)`, or `namespace "team-a" is labelled but the operator has no access there: apply deploy/project (in a Runnel project environment runnel-console manages the label and these bindings and restores them: check the console instead)`, or, in the first two minutes after the operator first saw the label, `namespace "team-a" is being enrolled: the operator is waiting for access (usually seconds)` | enrol the namespace (`deploy/README.md`, "Enrol a namespace"); in a project environment, check that `runnel-console` runs and that the environment is not `Failed`: the console restores the label and the bindings |
| `NoAccess` | `the operator may not create Runs in namespace team-a: apply deploy/project again (in a Runnel project environment runnel-console manages the label and these bindings and restores them: check the console instead)` | the namespace's enrolment is from before queues: `kubectl apply -n team-a -k deploy/project`; in a project environment, check `runnel-console` instead, which restores the bindings |
| `NoPipeline` | `the queue names no pipeline: items wait until spec.pipelineRef is set`, or `pipeline face-motion not found: items wait until it exists` | set `spec.pipelineRef`, or create the pipeline; dispatch starts when it appears |
| `PipelineInvalid` | `pipeline face-motion is invalid: …` | fix the pipeline; dispatch starts when it is valid |
| `CoordinatorUnavailable` | `the coordinator cannot be reached: dispatch waits; nothing is counted as a failure`, `the coordinator does not know this queue yet`, or `the coordinator sees another Queue (another UID) under this name: waiting for its view to catch up` | usually nothing: it clears by itself when the coordinator answers or its view catches up. If it lasts, the coordinator is down or lacks its rights on Queues (`deploy/README.md`, the upgrade note) |
| `RunNameTaken` | `run videos-<id>-2 for attempt 2 of item <id> cannot be created: a Run of that name belongs to another Queue of this name` (or `was not made by the dispatcher: …`, or `belongs to a previous life of the item and has not ended`) | delete, or wait for, the Run that holds the name; see "Known limits" |

`NoAccess` and `RunNameTaken` are found only when a Run is created, so a
queue shows them once it has an item to start; it then tries again every
30 s. `RunNameTaken` is also an Event on the queue (`kubectl describe mq
videos`). The other Events the dispatcher emits: `ItemTimedOut` (a run
cancelled for `itemTimeout`), `NothingToReport` (a run ended, but its
attempt was no longer in flight: nothing was recorded) and
`RunNotReported` (a Run carries the queue's labels but was not made by
the dispatcher, or was changed by hand: it is never reported, and never
deleted).

### Pausing

`maxConcurrent: 0` pauses the queue. `Ready` stays `True`. No new attempt
starts; runs in progress go on and are reported when they end; pushes are
accepted. Set it back to a positive number to go on:

```sh
kubectl patch mq videos -n team-a --type merge -p '{"spec":{"maxConcurrent":0}}'   # pause
kubectl patch mq videos -n team-a --type merge -p '{"spec":{"maxConcurrent":8}}'   # go on
```

## Pushing items

An item, as pushed, is one JSON line:

```json
{"key": "yt:dQw4w9WgXcQ", "params": {"link": "https://…", "start": 30}}
```

`params` becomes the Run's `spec.params` unchanged; absent, it is `{}`.
`key` is optional (below). There are three ways to push: the HTTP API,
the `runnel` tool from a workstation, and the same tool as a node of a
pipeline. Each needs a token for the coordinator and a role in the
queue's namespace ("Access").

### The HTTP API

The coordinator serves the queue API on its API port 8045, under
`/queue/v1/namespaces/{namespace}/queues/{queue}`, where `queue` is the
Queue's name. Any coordinator replica answers. From a workstation, forward
the port and make the client verify the name the certificate holds, as
for the read API. Forwarding `service/runnel-coordinator` needs rights in
`runnel-system` (`get` on services, `get` and `list` on pods, `create` on
`pods/portforward`) that a project's users usually do not have: ask the
cluster's operators, or see `deploy/README.md`, "Read streams", for the
rights, the alternative of forwarding a coordinator pod, the CA bundle
`ca.crt` and the token:

```sh
kubectl -n runnel-system port-forward service/runnel-coordinator 8045:8045 &
TOKEN=$(kubectl -n team-a create token queue-user --audience runnel-coordinator)
curl --cacert ca.crt --resolve runnel-coordinator.runnel-system.svc:8045:127.0.0.1 \
  -H "Authorization: Bearer $TOKEN" --data-binary @items.jsonl \
  https://runnel-coordinator.runnel-system.svc:8045/queue/v1/namespaces/team-a/queues/videos/items
```

The body is JSON Lines, one item per line. The answer is `200` with one
JSON line per line of the body, in order:

```
{"id":"3f1c…","result":"created"}
{"id":"9a07…","result":"exists","state":"done"}
{"id":"","result":"error","error":"a line repeats the member \"key\" (names are matched in any letter case)"}
{"id":"c4e2…","result":"busy"}
```

| `result` | Meaning | What to do |
|---|---|---|
| `created` | a new item; it is in the object store before the answer is sent | nothing |
| `exists` | the key names an item still remembered; nothing was created; `state` is its state now | nothing; to run a failed or dropped item again, requeue it |
| `busy` | the key's old record is being cleaned up ("Known limits") | push the line again later. `busy` does not promise that nothing was created |
| `error` | with a message about the line (empty, not one JSON object of `key` and `params`, an unknown member, a member repeated in any letter case, a key or params over the limits): the line was refused. With any other message: a store call failed or the request was cut short, possibly after the item was created | fix a refused line. Push any other `error` again: like `busy`, it does not promise that nothing was created. The other lines of the request were pushed |

A request cut short (a lost answer, a timeout) can be repeated as it is
when its items have keys. An item answered `error` (other than a refused
line) or `busy` may exist already: it becomes an ordinary item later, and
a repeated push of its key answers `exists`. **A line without a key gets
a new item on every request**, so a client that sends no keys must not
re-send lines answered `error` or `busy` blindly, or the work may run
twice: send keys. The other routes:

| Request | Answer | Verb on `queues/items` |
|---|---|---|
| `POST /items` | per-line results, above | `create` |
| `GET /items?state=S&after=A&limit=N` | `{"items":[…],"next":"…"}`: a page of items in state `S` (required: `waiting`, `retrying`, `running`, `done`, `failed` or `dropped`), 100 by default, at most 1000; pass `next` as `after` for the next page | `get` |
| `GET /items/{id}` | one item with its history | `get` |
| `GET /stats` | the counts by state and the time of the oldest waiting item | `get` |
| `POST /items/{id}/requeue` | `204` | `update` |
| `DELETE /items/{id}` | `204` (drop) | `delete` |

Errors are JSON, `{"error":"…","reason":"…"}`, where `reason` is
`no_queue`, `no_item`, `wrong_state` or `conflict` when a client must tell
them apart:

| Status | When |
|---|---|
| `400` | a malformed query, or more than 1000 lines in a push |
| `401` | no bearer token, or one the coordinator does not accept |
| `403` | the caller may not use that verb on the queue's items. The check comes before the queue is looked up, so a caller without access is never told whether the queue exists |
| `404` | no such queue (`no_queue`, also for a queue being deleted), no such item (`no_item`), or a path that is not a route |
| `405` | a method the route does not take; the `Allow` header names the ones it does |
| `409` | the item is not in a state that allows this (`wrong_state`: requeue of an item that is not failed or dropped, drop of a running item), or it changed meanwhile twice (`conflict`: repeat) |
| `413` | a push body over 8 MiB |
| `503` | too many queue requests in this coordinator, an access review or the queue lookup cannot be made now, or the item's old record is being cleaned up; always with `Retry-After: 1` |
| `500` | anything else; the cause is in the coordinator's log, never in the answer |

A client should wait the `Retry-After` and repeat a `503`.

### The `runnel` tool from a workstation

The command-line tool `runnel` pushes a file of lines, waits and reports
(`go build ./cmd/runnel`, or the image `runnel-cli:dev`, whose entrypoint is
`/usr/local/bin/runnel`). `runnel help` prints its usage. The commands:

```
runnel queue push <queue> -f <file|-> [--param NAME] [--key-field FIELD | --no-keys] [--wait] [--wait-timeout D]
runnel queue stats <queue>
runnel queue list <queue> --state STATE [--limit N]
runnel queue requeue <queue> (<id>... | --all-failed)
runnel queue drop <queue> <id>...
```

From a workstation, the tool needs where the coordinator is and a token.
Every `runnel queue …` command takes the same connection flags. Only the
token can come from the environment (`RUNNEL_QUEUE_TOKEN`); there is no
variable for the coordinator or the namespace, so give `--coordinator`
and `--namespace` every time (a shell alias helps):

| Flag | Meaning |
|---|---|
| `--coordinator URL` | the queue API, for example `https://localhost:8045` through the port forward above |
| `--ca-file F` | the CA bundle (`ca.crt`); without it an https URL trusts the system's roots |
| `--server-name NAME` | the name to verify, when it is not the URL's host: `runnel-coordinator.runnel-system.svc` through a port forward |
| `--namespace NS` | the queue's namespace; required outside a pod |
| `--token-file F` | a token for the audience `runnel-coordinator`, read again for every request (or the variable `RUNNEL_QUEUE_TOKEN`) |
| `--kubeconfig F --context C --service-account SA` | mint short-lived tokens (10 minutes, renewed 2 minutes before they end) for the service account `SA` of `--namespace`, through context `C` of file `F` |
| `--local --service-account SA` | the local cluster of `runnel up`: its coordinator and CA, through a port forward the tool opens itself, and tokens minted for the service account `SA` of `--namespace` (you create it: [Access](#access)); of the other flags here only `--namespace` goes with it |

```sh
runnel queue push videos -f links.txt --param link --wait \
  --coordinator https://localhost:8045 --ca-file ca.crt \
  --server-name runnel-coordinator.runnel-system.svc --namespace team-a \
  --kubeconfig ~/.kube/config --context MY_CONTEXT --service-account queue-user
```

`--kubeconfig` and `--context` must both be named. The tool never reads a
default kubeconfig, the `KUBECONFIG` variable or a current context: it
acts only on the context you name, of the file you name, so it cannot
mint a token on the wrong cluster by accident. Minting needs your right to
create that service account's tokens (`create` on
`serviceaccounts/token`). The coordinator's address and CA are not taken
from the cluster; give `--coordinator` and `--ca-file` too. A plain
`http` URL off this machine sends the token unencrypted, and the tool
warns.

What it prints: `runnel queue stats` the counts by state and the age of
the oldest waiting item; `runnel queue list` the items in one state, with
id, key, state, tries and message. A push prints one summary line:

```
pushed 3: 2 created, 1 already there, 0 refused, 0 bad lines
```

Bad lines (empty, longer than 64 KiB, not valid) and refused items are
printed on stderr with their line numbers (the first 100 of each), and
the other lines are pushed. The tool sends at most 1000 items or 4 MiB to
a request, and a partial batch as soon as no line has come for a second.
It repeats an item answered `busy` every 2 s for 5 minutes, and one
answered `error` up to 3 more times, then reports it as refused; a whole
request answered `503` is repeated for up to 2 minutes. An item reported
as refused after `busy` or a transient `error` may still have been
created and may run: push the file again later, which answers `exists`
for such items.

Exit codes:

| Code | Meaning |
|---|---|
| 0 | all went well |
| 1 | an item failed, was dropped or was refused, a line was bad, `--wait-timeout` passed, or, with `--local`, there is no local cluster or its kubeconfig was refused |
| 2 | the command line is wrong |
| 3 | the coordinator could not be reached, or refused the caller |

### The tool as a pipeline node

The same binary, run as a node with `-f -`, pushes each line of its
input. Inside a pipeline's pod it needs no connection flag: it uses the
token the operator mounts for the shim (the pod's own service account
token, for the audience `runnel-coordinator`), the coordinator and CA the
pod is given, and the pod's namespace unless `--namespace` names another.

```yaml
apiVersion: runnel.stream/v1alpha1
kind: Pipeline
metadata: {name: list-videos, namespace: team-a}
spec:
  nodes:
    - id: list
      image: registry.example.com/list-videos:v1    # writes one link per line
      command: ["list-videos"]
      recovery: replay
      outputs: [{name: output}]
    - id: push
      image: runnel-cli:dev                          # your registry's copy
      command: ["/usr/local/bin/runnel", "queue", "push", "videos", "-f", "-", "--param", "link"]
      recovery: atomic
      serviceAccountName: queue-pusher              # bound to runnel-queue-pusher
      input: {}
      outputs: [{name: output}]
  edges:
    - {from: list, to: push}
```

- The pod's service account must hold `runnel-queue-pusher` in the queue's
  namespace ("Access"). Without `serviceAccountName` it is the
  namespace's `default` account.
- Items go out when a batch fills (1000 items or 4 MiB) or the input has
  been quiet for a second, so a slow source's items are not held back.
- Keys default to the hash of each line, so a replacement pod that reads
  its input again pushes nothing twice: the items already there answer
  `exists`. On a kind cluster, a node like this one pushed 40 lines, its
  pod was killed after 13 of them, and its second attempt left exactly 40
  items, each with exactly one Run, which ended done (`TestQueuePushNode`;
  Runs polled every 500 ms).
- Use `recovery: atomic` for the push node: that is what the cluster test
  runs. `replay` was not tried; it would likely fail the run, since the
  tool's summary on stdout differs when a replacement pushes again and a
  `replay` node must reproduce its output exactly.
- The node fails (exit 1) when a line was bad or an item was refused, as
  any node that exits non-zero, under the Run's `maxRestarts`.

## Keys, and pushing the whole list again

An item's id is derived from its key (the first 16 bytes of the key's
SHA-256, 32 hex characters), so the same key always names the same item.
The first push of a key creates the item; a later push creates nothing
and answers `exists` with the item's state. That holds for as long as the
item is remembered: until `keepFinished` after it finished or was
dropped. This is how "skip what was already done" works: push the whole
list again. A failed item stays failed when its key is pushed again;
requeue it to run it again.

Without a key an item's id is random, and every request makes a new
item. A push without keys that is repeated after a lost answer, or after
an answer `error` or `busy`, can make the items twice.

The tool chooses keys three ways:

| Flag | Key |
|---|---|
| none (default) | the SHA-256 of the line, in hex: the same line, the same item |
| `--key-field FIELD` | the top-level field `FIELD` of each line (a string, or a number as written); not with `--param` |
| `--no-keys` | a random key per line for this run of the command (`nokey-` and 32 hex characters), so the tool's own retries of a line stay one item; running the command again makes new items and repeats the work |

The report shows each failed item's key beside its id, so the default key
shows as 64 hex characters there. Use `--key-field` when the lines carry a
name you want to read in the report. A key is not an id: requeue and drop
take ids.

### Limits

| What | Limit |
|---|---|
| `params` | one JSON object of at most 64 KiB, with no member name repeated at the top level |
| `key` | at most 512 bytes of valid UTF-8 |
| one request | at most 1000 items and 8 MiB |
| the message kept of an ended attempt | 1024 bytes |
| a queue's name | a DNS label of at most 63 characters |

## The life of an item

```
pushed → waiting → running (attempt 1) ─ run succeeded → done
                        │
                        └ run failed or timed out → retrying → running (attempt 2) → …
                                                       │
                                          tries used up → failed (set aside)
```

| State | Meaning |
|---|---|
| `waiting` | pushed, or requeued, and not started |
| `retrying` | an attempt failed; the next one starts after the backoff |
| `running` | an attempt is in flight: its Run exists or is about to be created |
| `done` | one of its runs succeeded |
| `failed` | set aside, with the message of its last run |
| `dropped` | removed by a person; remembered until `keepFinished` |

What follows an attempt's end:

| The Run ended | Outcome | What follows |
|---|---|---|
| `Succeeded` | `succeeded` | done |
| `Failed` | `failed` | a retry after the backoff while tries remain, then failed |
| cancelled for `itemTimeout` | `timeout` | as `failed`; the message is the Run's, `cancelled` |
| `Failed` before any pod was created (the pipeline missing or invalid, the params do not validate, an image that cannot be resolved) | `start_failed` | failed at once: a retry cannot help |
| cancelled by a person (`spec.cancel`) | `cancelled` | failed at once, message `the run was cancelled` |
| deleted by a person | `deleted` | failed at once, message `the run was deleted` |

- The backoff before the next attempt is `retryBackoff.min` after the
  first failure, doubled per further failure, at most `max`: with the
  defaults 10 s, 20 s, 40 s, 80 s, 160 s, 320 s, then 600 s.
- `maxAttempts` counts tries since the item was pushed or last requeued.
- A node restart inside a run is the run's own business, never an attempt
  of the item. A program that fails counts against the Run's
  `maxRestarts`; a pod deleted, preempted or lost with its node does not
  count at all. Running items on preemptible nodes, and the `itemTimeout`
  that suits them, is in `docs/guide/operations.md`, "Running on
  preemptible nodes".
- To stop a running item, cancel its Run
  (`kubectl patch run RUN_NAME --type merge -p '{"spec":{"cancel":true}}'`);
  the item is set aside.
- Items start roughly in the order they were pushed; retries take their
  place by the time they are due. There are no priorities.

### The Run of an attempt

| Of the Run | Value |
|---|---|
| name | `<queue>-<item id>-<attempt>`, such as `videos-3f1c…e2-1` |
| labels | `runnel.stream/queue` (the queue's name), `runnel.stream/queue-uid`, `runnel.stream/queue-item` (the item's id); its pods carry `runnel.stream/queue-uid` and `runnel.stream/queue-item` too |
| annotations | `runnel.stream/queue-attempt` (attempts of the item so far), `runnel.stream/queue-try` (tries since the last requeue), `runnel.stream/queue-life` (which life of the key, below); `runnel.stream/queue-timeout` when it was cancelled for `itemTimeout` |
| owner | the Queue (a controller reference), so deleting the Queue deletes its Runs |
| finalizer | `runnel.stream/queue-dispatch`, removed once its ending is recorded |
| spec | the queue's pipeline, the item's params, the queue's `maxRestarts` |

The runs of one item:

```sh
kubectl get runs -n team-a -l runnel.stream/queue=videos,runnel.stream/queue-item=ITEM_ID
```

The run does not learn its item's id or attempt; it sees the params only.
A job that wants an id puts it in the params. `RUNNEL_WORK_ID`
(`docs/guide/rills.md`, "Side effects and `RUNNEL_WORK_ID`") does not
replace it: every attempt is a new Run, so its value changes with each
attempt and recognises only a restart inside one Run.

- **`itemTimeout`** counts from the Run's creation. A run older than that
  is cancelled (`spec.cancel`, and the annotation that marks a timeout);
  its end counts as a failed attempt.
- **`keepRuns`** counts from the Run's completion. The dispatcher deletes
  a finished Run that long after it ended, once its ending is recorded;
  its pods go with it. The run's data in the object store follows the
  pipeline's `retention`, as for any Run.
- **`keepFinished`** counts from the item's last ending, or its drop. The
  coordinator deletes the item's record at the first queue sweep after
  that time has passed (plus 5 s of clock tolerance); after that a push of
  its key creates a new item, a new "life" of the key.

## The report

`runnel queue push … --wait` waits until the queue has nothing waiting,
retrying or running, then prints how the items of this push ended:

```
pushed 50: 48 created, 2 already there, 0 refused, 0 bad lines
done     43
skipped  2   (already done before this push)
failed   5
dropped  0
  f283a38c9b13e3e1353eb9385d5e0d7f  clip-03  tries 3  node "work" gave up after 1 attempts (1 in a row without progress); last: exit 1
  4c4b9bcaaf1ee9f5f14d375e620d6b9d  clip-13  tries 3  node "work" gave up after 1 attempts (1 in a row without progress); last: exit 1
  …
```

- The first line is the push's summary; it counts lines (a line repeated
  in the file counts each time). The report counts items: lines repeated
  in the file are one item.
- `skipped` are items that were already done when this push found them.
  `failed` and `dropped` list each item on one line: its id (32 hex
  characters, what requeue and drop take), its key (`-` without one), its
  tries and its last message, the key and the message each cut to 200
  characters, sorted by key. A dropped item's message is `dropped`, or
  `dropped: ` and its last run's message.
- The message is the Run's `status.message`: it names the node that gave
  up and its exit code, not why (above, the message a cluster gave for a
  node `work` that exited 1, in a queue with `maxRestarts: 0`). The
  program's own output, such as the reason it failed, is in the pod's log
  (`kubectl logs`), which goes when the Run is cleaned up, `keepRuns`
  after it ended.
- The wait polls the counts every 2 s and believes an idle reading only
  11 s after the last push answer, since the counts can be up to 10 s old.
- `--wait-timeout D` stops waiting after `D`, prints what is known
  (without the `done` line) and exits 1, with
  `runnel: stopped waiting after 30m0s: the queue still has 3 waiting, 0 retrying, 0 running`
  on stderr. `0`, the default, waits as long as it takes.
- A lost coordinator does not end the wait. A poll that cannot reach the
  coordinator, or is answered with an error, is repeated, first after 2 s
  and then after a pause that doubles up to 30 s, until the coordinator
  answers, `--wait-timeout` passes or the tool is interrupted; stderr gets
  one line when the coordinator is lost (`runnel: the coordinator cannot be
  reached: …; the items keep running; asking again until it answers`),
  repeated every 5 minutes it stays lost with how long it has been, and
  one when it is back (`runnel: the coordinator answers again; waiting
  on`). A refused token (401 or 403) is repeated the same way when the
  token can be renewed (`--token-file`, which is read again for every
  request, the token of a pod, a token the tool mints); a refused token
  from `RUNNEL_QUEUE_TOKEN` cannot change and ends the wait at once with
  exit code 3 and a message that says the token was refused, that the
  items keep running, and to run `runnel queue stats <queue>`. A wait that times out while
  the coordinator is lost prints no report, only `runnel: stopped waiting
  after D; the coordinator has not answered since it was lost …`, and
  exits 1. (`TestWaitOutlastsLongOutage`, `TestWaitTokenFileRenewed`,
  `TestWaitFixedTokenRefused` in `internal/queuecli`, with a fake server
  and clock.)
- For a wait of hours, use `--token-file` with a token you renew, or
  `--kubeconfig`/`--context`/`--service-account` (the tool renews those
  tokens), or run the tool in a pod. If a wait is lost, the items keep
  running: see them with `runnel queue stats`, `runnel queue list --state
  failed`, or push the same file again with `--wait` (the items that
  finished meanwhile then show as `skipped`).
- `done` is not read from the queue: it is the items of the push less
  `skipped`, `failed` and `dropped`. An item of the push that is no longer
  in the queue when the report is made (its `keepFinished` passed and it
  expired) counts as done, whatever its end; this can only happen when
  `keepFinished` is shorter than the wait.
- The exit code is 1 when an item failed or was dropped, or the wait timed
  out.
- `--wait` remembers every item of the push (its id, key and first
  answer), so its memory grows with the push.
- On a kind cluster (`TestQueueReport`) a file of 50 lines, 10 of them
  already done and 5 always failing, gave `done 35`, `skipped 10`,
  `failed 5`, each failed item as id, key, tries and its Run's message,
  and exit code 1; a file whose items all succeeded gave exit code 0. The
  id of a failed line, given to `runnel queue requeue`, ran the item
  again.

## Requeue and drop

Both take item ids, 32 hex characters, not keys. To run a failed item
again, copy the first column of its line in the `--wait` report:

```sh
runnel queue requeue videos f283a38c9b13e3e1353eb9385d5e0d7f   # one item (plus the connection flags)
runnel queue requeue videos --all-failed                       # every failed item
runnel queue list videos --state failed                        # ids, keys, tries and messages
runnel queue drop videos 4c4b9bcaaf1ee9f5f14d375e620d6b9d
```

Given a key, the tool answers `not an item id; ids are shown by: runnel
queue list videos --state failed (or use --all-failed)`.

- **Requeue** brings back a `failed` or `dropped` item: it is waiting
  again, with a fresh allowance of `maxAttempts` tries. Any other state is
  refused (`409 wrong_state`).
- **Drop** removes an item that is not running; a running item is refused
  (cancel its Run instead). A dropped item is remembered, not deleted:
  until `keepFinished` after the drop, a push of its key answers
  `exists`, state `dropped`, and it does not run again unless requeued.
- Both are safe to repeat: a requeue of an item whose last event is a
  requeue, or a drop of a dropped item, answers success.
- Requeue needs the verb `update`, drop `delete`, which only
  `runnel-queue-admin` grants.

## What "one run at a time per item" covers

An item never has two runs in progress at once, and an item acknowledged
to its pusher (`created` or `exists`) is never lost. Precisely:

- Attempt n+1 is recorded only after attempt n's Run is in a final phase,
  or deleted. The record is a conditional create in the object store, so
  of two dispatchers that both act, one wins.
- Attempt n+1's Run is created only once no pod of an earlier attempt of
  the item is alive: every pod of the item that is neither `Succeeded`
  nor `Failed` counts, unless it is past its deletion time by more than
  30 s. Until then the attempt waits, looked at again every 2 s. On a
  kind cluster, no pod of a timed-out item's first Run was seen alive at
  or after the second Run's creation (`TestQueueItemTimeout`: pods polled
  every 500 ms, the pod last seen alive about 2 s before).

What it does not cover:

- **A failed attempt's side effects stay.** A run that failed halfway has
  written what it wrote; the next attempt starts from the beginning. Make
  the work safe to repeat per item: write outputs under a name derived
  from the item, overwrite rather than append, check for a finished output
  before doing the work.
- **A pod on a lost node** is taken as gone 30 s after its deletion time,
  as every restart in Runnel takes it, though its program may still be
  running there. The next attempt can then overlap it.
- **A Run whose finalizer someone removed by hand, and which is then
  deleted,** was never seen to end: its attempt is still in flight, and
  the dispatcher creates its Run again, under the same name, at its next
  recovery (the pass that compares the attempts the store holds in flight
  with the Runs). The attempt runs again.

## Access

Two ClusterRoles are shipped, bound to nobody:

| Role | Verbs on `queues/items` | Allows |
|---|---|---|
| `runnel-queue-pusher` | `create`, `get` | push, stats, list, read an item |
| `runnel-queue-admin` | `create`, `get`, `update`, `delete` | also requeue and drop |

A project binds them in its own namespace; a binding covers every Queue
of that namespace. A token of one project cannot push to, read or change
a queue of another, and a queue's `pipelineRef` cannot leave its
namespace. On a kind cluster (`TestQueueIsolation`), project A's token
got the same `403` on all six routes of a queue of project B and of a
queue B does not have; without a role a push got `403`; the pusher role
could push and read but not requeue or drop; the admin role could do
both.

The coordinator accepts only tokens for the audience
`runnel-coordinator`, which only a service account can get (a person's
cloud login cannot). So a project creates a service account for the
people who push, and binds a role to it:

```sh
kubectl -n team-a create serviceaccount queue-user
kubectl -n team-a create rolebinding queue-user --clusterrole=runnel-queue-admin --serviceaccount=team-a:queue-user
```

or, as a manifest, for the service account of a pipeline node that
pushes:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: queue-pusher
  namespace: team-a
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: runnel-queue-pusher
subjects:
  - kind: ServiceAccount
    name: queue-pusher
    namespace: team-a
```

People then use that account's tokens: `kubectl create token queue-user
--audience runnel-coordinator` (which needs `create` on
`serviceaccounts/token`), or the tool's `--kubeconfig --context
--service-account`, which mints them.

- The coordinator caches each access decision for 10 s, so a new binding,
  or a removed one, takes up to about 10 s to be seen.
- The tool inside a pod uses the pod's own token, which identifies the
  pod's service account; the queue API grants it what RBAC grants that
  account. A node can push only if its project bound a role to that
  account.
- Permission to create a `Queue` is as strong as permission to create
  Runs: the queue starts runs of any pipeline of the namespace. Permission
  to push is weaker: it starts runs of that queue's pipeline only, with
  params the pipeline's schema accepts.

## Sizing and delays

- **One run per item** suits work of a minute or more per item. Each item
  costs a Run, its pods and their scheduling; millions of tiny items are
  not what this version is for.
- **The design's target** is about 100 queues in a cluster and 100,000
  open items in a queue. It is a target, not a measured limit: the tests
  drained 2,000 items with 20 runs at once below kind (`test/queue`, with
  stand-in pods) and 300 items with 10 at once on a kind cluster
  (`docs/measurements/2026-plan-7.md`).
- **From push to run.** A queue with a free slot is asked for work every
  2 s (`--queue-poll` on the operator), one second longer per 100 Queues,
  at most a minute; that interval is the delay between a push and its
  run. The dispatcher starts the items of a queue one after another, each
  with several object store calls and a Run creation, at most 10 in one
  pass; a pass that started 10 while a slot is still free is followed at
  once by the next. How many per second that gives on a real bucket is not
  measured. On a one-node kind cluster
  a queue of 300 short items with `maxConcurrent` 10 drained at 0.9 items
  per second, bounded by pod start-up (`docs/measurements/2026-plan-7.md`).
  Up to 4 queues are dispatched at once (`--queue-concurrency`).
- **The counts lag.** The coordinator counts waiting, retrying and running
  items at most every 10 s and done, failed and dropped items at most
  every 5 minutes, so `stats` can be that old. `Queue.status` is written
  from those counts every 5 s while anything is waiting, retrying or
  running (1 s more per 200 Queues, at most a minute), and every 5
  minutes when the queue is idle. So `Queue.status` of an idle queue can
  lag the store by several minutes, up to about 10 (an idle write every
  5 minutes, from counts that may themselves be 5 minutes old).
  `runnel queue stats` asks the coordinator directly, so it is only as old
  as the counts; `runnel queue list` reads the queue's index, not the
  counts, and is current.

## Known limits

- **`--wait` ends when the whole queue is idle**, not when this push's
  items are done. Items pushed by others keep the wait going. On a paused
  queue (`maxConcurrent: 0`) with waiting items it waits until
  `--wait-timeout` (for ever with the default 0).
- **A key whose old record has just expired answers `busy` for a while.**
  When an item's remembered record expires (`keepFinished` after its
  end), the coordinator's sweep deletes it and leaves a marker that keeps
  a new item of that key from being acted on until the old record's
  cleanup is safely over. The marker is removed only by a sweep at least
  one gap after a sweep saw the old item gone: the gap is 2.5 minutes by
  default (derived from the coordinator's `--store-timeout`), and sweeps
  run every 10 minutes (`--queue-sweep`). Expect roughly 10 to 20 minutes
  in which a push, requeue or drop of that key answers `busy` (worked out
  from the code; not timed on a cluster). The tool
  repeats a `busy` push for 5 minutes, then reports the item as refused
  (`busy for 5 minutes`); a busy requeue or drop it repeats for 2 minutes.
  Push it again later.
- **`busy` is not a promise that nothing was created**, nor is an `error`
  that is not about the line. A push answered so, like a push whose
  answer was lost, may have created the item.
  Such an item is not acted on while the cleanup lasts, and then one of
  two things happens: a late delete of the old record removes it (it was
  never acknowledged), or it becomes an ordinary item. Either way a
  repeated push settles it: it answers `exists` and lets the item start,
  or creates the item anew. If nobody pushes again, a surviving item
  starts by itself at a sweep that repairs the index (every sixth sweep,
  once no marker of its key stands and the item is at least 10 minutes
  old): one to two hours with the default `--queue-sweep`. The practical
  rule: repeat the push, and never assume that a refused item will not
  run.
- **`maxConcurrent` can be exceeded briefly.** By one run per lease that a
  coordinator crash interrupted between recording an attempt's start and
  writing its index entry, until a later lease meets that item (rare, and
  it heals by itself); and during an operator hand-over, if two operators
  dispatch at the same moment. Both are read from the code; no test shows
  either. In the tests, one operator never exceeded it, through killed
  operator and coordinator pods on kind and injected store faults below
  kind.
- **The cleanup's safety rests on two assumptions**: that a coordinator
  process is not frozen (a suspended VM, a stopped process) for longer
  than the gap in the middle of deleting an expired item, and that the
  object store does not carry out a request long after the client gave
  up on it (every store call is bounded, `docs/guide/operations.md`, "The
  object store client"). If either fails, a delete of the old record that
  lands late could remove a new item of the same key that was pushed, and
  acknowledged, after the marker was removed: that item would be lost.
- **`keepRuns: 0` and a finalizer removed by hand.** A finished Run whose
  dispatcher finalizer a person removed is taken as reported and may be
  deleted at once, before its ending was recorded; its attempt is then
  still in flight and runs again.
- **A Run name does not contain the item's life.** When `keepRuns` is
  longer than `keepFinished` and a key is pushed again after its record
  expired, the new item's attempt 1 has the same Run name as the old
  life's attempt 1. The dispatcher deletes the old life's finished Run
  first; if that Run is still running, the queue is not `Ready`, reason
  `RunNameTaken`, until it ends.
- **Deleting a Queue reports nothing.** Its Runs are deleted without their
  endings being recorded. A Run whose attempt was leased just before the
  deletion may still be created by that pass; the next pass deletes it.
  Whatever these runs did is reported to nobody.
- **A repeated report is counted twice in the metrics.** A finish the
  dispatcher repeats after a lost answer adds to
  `runnel_queue_attempts_total` again; the item's history counts it once.
  The counts of `stats` are hints too: an index entry that is out of date
  can make them slightly off until it is repaired.
- **A failed item's message says which node gave up and its exit code,
  not why.** It is the Run's message (`node "work" gave up after 1
  attempts (1 in a row without progress); last: exit 1`); the program's
  own words are in its pod's log, which goes with the Run `keepRuns`
  after the Run ended. Read the logs before then, or have the program
  write its reason somewhere that lasts.
- **Items start roughly in push order, with no priority**, and the run
  does not learn its item's id or attempt.
