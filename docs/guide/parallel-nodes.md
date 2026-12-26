# Parallel nodes

A node of a pipeline normally runs as one pod. A node that declares
`parallel` runs as 1 to `maxReplicas` interchangeable pods, called
replicas. The coordinator cuts the node's input stream into batches, each
replica takes one batch at a time, processes it and commits its output,
and the node's output stream is the committed outputs in input order.
Downstream nodes, the read API and the run's status see an ordinary
stream.

This guide is for authors of pipelines and of the programs that run in
them.

## When a step can be parallel

A step can be parallel when its output for a record depends on that record
alone. Each record goes to one replica, in a batch with its neighbours, and
the replicas do not see each other's records. Runnel cannot check this; if
the step does not qualify, the run succeeds with wrong output.

Steps that can be parallel:

- a transformation per line: `busybox` with `command: ["tr", "a-z", "A-Z"]`
  needs no change at all;
- a model call per record: embedding, classification, an LLM call per
  prompt, scoring a recorded input for an evaluation;
- a router that sends each record to a port with `route` messages;
- a filter that drops records by looking at each one alone.

Steps that cannot:

- deduplication, aggregation, counting, sorting, joining records;
- a step that numbers its output, prints a header or a footer, or wraps
  its output in a JSON array;
- anything that depends on the order of records or on the previous record;
- CSV with a header line (the header is in one batch only), and any format
  in which a record is not one LF-terminated line.

A source (a node without input) cannot be parallel.

## Declaring a parallel node

```yaml
nodes:
  - id: embed
    image: ghcr.io/acme/embedder:1.2
    input: {mediaType: application/x-ndjson}
    parallel:
      maxReplicas: 8
      process: worker
      batchTimeout: 10m
      drainSeconds: 120
edges:
  - {from: fetch, to: embed}
```

| Field | Default | Bounds | Meaning |
|---|---|---|---|
| `maxReplicas` | none, required | 1 to 64 | the most replicas the node runs at once |
| `batchBytes` | `1Mi` | `4Ki` to `64Mi` | the size of a batch when enough input is waiting |
| `scaleAtBacklog` | 16 × `batchBytes` | at least `batchBytes` | the backlog one replica is expected to carry |
| `process` | `batch` | `batch` or `worker` | one process per batch, or one long-lived process per pod |
| `batchTimeout` | `0` (no limit) | 0, or `1s` to `24h`; counted in whole seconds, rounded up | a batch that runs longer has failed |
| `drainSeconds` | `30` | 0 to 3600 | the time a replica told to stop has to finish its batch |
| `announcesReady` | `false` | `process: worker` only | the worker announces `{"runnel":"ready"}` once loaded (the Go SDK's `NewWorker` does); see below |

The block may also come from the image's descriptor (the OCI label
`stream.runnel.descriptor`); fields set inline win, field by field. That holds
for `announcesReady` too: `announcesReady: false` inline undoes a
descriptor's `true` (for example when the pipeline runs the image with
`process: batch`, or overrides the command with a program that does not
announce), and a field left out inline keeps the descriptor's value.
`maxReplicas: 1` is allowed and gives batch recovery with a single pod.

The pipeline is rejected when:

- the node has no incoming edge, or its image is an extractor;
- the node's input media type, or the media type of the port that feeds
  it, is anything but `application/x-ndjson` or `*/*` (an input that
  declares no media type counts as `*/*`). With `*/*` you vouch that the
  data is LF-terminated lines;
- the node sets `recovery`, or its descriptor sets both `recovery` and
  `parallel`: a parallel node recovers by batch (a descriptor's `recovery`
  is ignored when you make the node parallel inline);
- another node is named `<parallel node>-r<digits>` (for example
  `embed-r2`): it would share pod names with the replicas, which are named
  `<run>-<uid8>-<node>-r<slot>-<attempt>`.

The edge into a parallel node needs room for the backlog that scaling
reacts to. Without a `lagLimit` it gets the larger of 1 GiB and
2 × `maxReplicas` × `scaleAtBacklog`; an explicit `lagLimit` below
`maxReplicas` × `scaleAtBacklog` is rejected, except `0` (unlimited). The
1 GiB in this rule is fixed; it does not follow the coordinator's
`--lag-limit`. The edges leaving a parallel node get the coordinator's
default lag limit (1 GiB unless `--lag-limit` says otherwise).

Output ports, `route` messages, `config`, params, `env`, `resources`,
`nodeSelector` and the other pod fields work as for any node. Every
replica gets the same pod spec.

## Records and batches

A record is an LF-terminated line. A batch is a byte range of the node's
input, cut by the coordinator when a replica asks for work: `batchBytes`
long when that much input is waiting, otherwise whatever is waiting once
the input has ended or the oldest waiting byte has waited about a second
(coordinator flag `--batch-age`). So under load batches are full, and a
slow endless stream still moves with a delay of about a second.

A record belongs to the batch in which its first byte lies. The replica's
shim delivers to your program every record that begins in its batch,
whole, reading past the batch's end to finish the last one. Your program
never sees part of a record. A record longer than `batchBytes` is
delivered whole by the batch in which it begins, and a batch in which no
record begins delivers nothing.

## Process modes

### `process: batch`

The default, and it needs no code. For every batch the shim starts the
node's command, writes the batch's records to its stdin and closes stdin.
The program reads to EOF, writes its output to stdout and exits. Exit 0
commits everything it wrote. A non-zero exit, or death by a signal, fails
the batch; the pod stays and asks for work again after a pause (1 second,
doubling up to 30 seconds, back to 1 second after a committed batch).

A batch in which no record begins (a record longer than `batchBytes`
covers it) starts no process: it commits empty output on every port. This
mode suits programs that start quickly.

### `process: worker`

For programs that are expensive to start, such as a model that takes
seconds to load. The shim starts the program once per pod, when the first
batch arrives, and keeps it. It writes one batch's records to the
program's stdin, which stays open, and then writes nothing more until the
program acknowledges them with a control message on stderr:

```
{"runnel":"batch","in":{"lines":300},"out":{"bytes":51234}}
```

It means: everything read from stdin so far has been processed, and its
complete output is the first `out` bytes of stdout. Both numbers count
from the start of the process, not from the start of the batch; each may
be given in `lines` or `bytes`. The shim then commits the batch and sends
the next one.

A worker may announce, on stderr, that it has finished its set-up
(loading a model, say) and is about to read its first record:

```
{"runnel":"ready"}
```

The Go SDK's `NewWorker` writes it; create the Worker once the set-up is
done. With `announcesReady: true` in the node's `parallel` block, a worker
that fails (exits non-zero, or is killed) before it is ready has failed to
start: its replica gives the batch back and exits 93, and the failure
counts against the node, not against the batch, so a model that cannot
load fails the run through the node's restart count. A worker counts as
ready once it said so or once its first batch was acknowledged. Without
the field the message is ignored and every failure is charged to the batch
the worker held.

Rules for worker authors:

- **Acknowledge last.** Write the output of the records you read, flush
  stdout, then write the acknowledgement, then read the next record. Write
  nothing to stdout between the acknowledgement and reading the next
  record: depending on timing, such output is taken for the next batch or
  fails the batch.
- An acknowledgement sent before it covers every record of the batch is
  progress and is otherwise ignored. A worker may therefore simply
  acknowledge whenever its input has run dry.
- A last record without an LF at the end of the input reaches a worker
  with an LF appended, so every record a worker reads ends with LF.
- stdin EOF means the node is done: finish and exit 0. A worker that exits
  before stdin EOF has failed, whatever its exit status.
- The first batch's time includes the time the program takes to load; keep
  that in mind when you set `batchTimeout`.
- `checkpoint` messages are ignored in this mode (and `batch` messages in
  `batch` mode).

#### A worker in Go

The Go SDK (`runnel.stream/runnel/sdk`) does the counting and acknowledging. This
is the SDK's own example, `sdk/example_test.go`; in a real node the reader
is the process's stdin and the control writer is stderr, which is what
`sdk.NewWorker(nil, nil, nil)` gives. The example writes its control line
to stdout only so that it can be compiled and checked as a Go example:

```go
// A worker-mode node that upper-cases its records. It loads what it needs
// once, then handles batch after batch; Next acknowledges each batch when
// the input runs dry, and returns false at stdin EOF, when the node is done.
func ExampleWorker() {
	in := strings.NewReader("alpha\nbeta\n")     // os.Stdin in a real node
	w := sdk.NewWorker(in, os.Stdout, os.Stdout) // nil, nil, nil: stdin, stdout, stderr
	model := bytes.ToUpper                       // loaded once, used for every record
	for {
		rec, ok := w.Next()
		if !ok {
			break
		}
		if _, err := w.Write(append(model(rec), '\n')); err != nil {
			break
		}
	}
	if err := w.Err(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	// Output:
	// ALPHA
	// BETA
	// {"runnel":"batch","in":{"lines":2},"out":{"bytes":11}}
}
```

`Next` flushes the output written with `Write` and sends the
acknowledgement before it would wait for more input. Write the output only
through `Write`, so that it is counted. A complete worker with its
pipeline, an embedding step with a stand-in model, is in `examples/embed`.

#### A worker in Python

The protocol is a few lines in any language. This worker uses the Python
standard library only:

```python
import json, os, sys

def model(record):                   # stands in for a model loaded once
    return record.upper()

lines = written = 0                  # counted from the start of the process
rest = b""                           # an incomplete record, if any
while True:
    chunk = os.read(0, 1 << 16)      # waits only when stdin has nothing
    if not chunk:                    # stdin EOF: the node is done
        sys.exit(0)
    *records, rest = (rest + chunk).split(b"\n")
    if not records:
        continue
    out = b"".join(model(r) + b"\n" for r in records)
    sys.stdout.buffer.write(out)
    sys.stdout.buffer.flush()        # the output first,
    lines, written = lines + len(records), written + len(out)
    ack = {"runnel": "batch", "in": {"lines": lines}, "out": {"bytes": written}}
    sys.stderr.write(json.dumps(ack) + "\n")
    sys.stderr.flush()               # the acknowledgement last
```

`os.read` returns what the pipe holds and blocks only when it holds
nothing, so the worker acknowledges whenever it has processed everything
it was given; an acknowledgement in the middle of a batch is progress. It
reads and writes bytes, so `written` is exact. Do not read stdin through
`sys.stdin` line by line here: its buffer hides whether more input is
waiting.

## Exactly once per batch, and side effects

Each batch's output is committed by one conditional create in the object
store and released downstream in input order (released: made visible to the
nodes that read the node's output, and to the read API). Inside the pipeline
every record's output appears exactly once.

A batch may nevertheless **run** more than once: after a failure, when a
replica is lost, when `batchTimeout` runs out, when a replica is stopped
and its batch does not finish in time, and for a few seconds while two
coordinators both hold the run. Only one run's output counts. Effects
outside stdout (an API call that changes something, an email, a write to a
database) are not undone and can repeat. Make them idempotent, or key them
so that a repeat is recognised.

In `process: batch` the program finds a key for its batch in
`RUNNEL_WORK_ID`: a batch that runs again has the same value and the same
records, and every other batch has another value. A `worker` does not get
the variable, because one process serves many batches: key its effects by
something in the record. Do not use `RUNNEL_RUN_UID` and `RUNNEL_NODE_ID` as
a key; all batches share them. The limits are in `docs/guide/rills.md`,
"Side effects and `RUNNEL_WORK_ID`".

## Time limits and hangs

The coordinator gives each batch to one replica at a time; that hand-out is
called a lease. With `batchTimeout: 0` (the default) a batch that never
finishes keeps its lease for ever. The node's output, which is released in
input order, stops at that batch, and nothing fails.
`status.nodes[].batches.oldestRunningSeconds` shows such a batch growing
older. A program that exits but leaves a child process holding its stdout
or stderr open does not hang: after 5 seconds the shim kills the child and
the batch fails with the message `the process exited (…) but left its
output open for more than 5s`. A child that closes them sooner, such as a
shell script's background job ending a moment after the script, is fine.
The 5 seconds count only while the shim is reading: output that is merely
waiting to be read, because the store is slow or the shim is reconnecting,
is not output left open.

Set `batchTimeout` for steps that can hang. A batch that runs longer has
failed, like a batch whose program crashed: it is charged one failure and
its replica is told to drop it. In `worker` mode remember that the first
batch of a pod includes the load time. On preemptible nodes, keep
`batchTimeout` longer than the recovery of a lost replica, or a batch it
held is charged a failure (`docs/guide/operations.md`, "Running on
preemptible nodes").

The shim starts your program in a process group of its own and sends
every signal to that group: when a batch is dropped, times out or a
replica stops, the processes your program started are stopped or killed
with it, and once they have ended the shim (process 1 in the container)
collects them, so that no zombie processes pile up in a replica that lives
for many batches. A program that moves its children into another process
group or session takes them out of the shim's reach: they are neither
killed nor collected.

## Stopping, scaling and `drainSeconds`

The operator scales the node from its backlog, the released input that no
committed batch covers: it wants `ceil(backlog / scaleAtBacklog)` replicas,
at least 1 and at most `maxReplicas`. A running batch counts in the
backlog whole until it commits, so the backlog falls in whole batches, and
with `scaleAtBacklog` equal to `batchBytes` the node does not scale below
the number of replicas holding a batch. It scales up at its next reading of
the coordinator's progress, and down only after the lower number has held
for the operator's `--scale-down-delay` (60 seconds by default), and removes
replicas that hold no batch first. A run starts each parallel node with one
replica, so with the defaults a second pod appears only when more than 16
MiB of input are waiting. No KEDA is involved.

A replica that is removed, evicted or drained takes no new batch, lets the
current batch finish and commit if it does within `drainSeconds`, and
exits 91, which is not counted as a failure. A batch that does not finish
in time is given back and is leased again at once to another replica. A
batch on which nothing has started yet when the stop arrives (in `batch`
mode its process is not started; in `worker` mode none of its records has
reached the worker) is given back at once, without waiting for
`drainSeconds`; only a started batch gets the drain time. After
the batch, a worker has at most 5 seconds to exit once its stdin is closed
(then it is killed), and the shim at most 5 seconds to close its session:
the replica pod's termination grace period is `drainSeconds` plus 15
seconds, so a stop never ends in a SIGKILL from the kubelet. In `worker`
mode a batch that is taken away from a worker that has already read it (it
was committed elsewhere, its `batchTimeout` ran out, or its lease lapsed)
ends the worker: the pod exits 92 and is replaced without a failure being
counted, and the new pod loads the program again.

During an upgrade from a version before plan 5, while a replica's shim or
its coordinator is still the older one, the batch is not given back: it
waits the coordinator's `--batch-lease-grace` (30 seconds by default)
before another replica gets it. Against such a coordinator a batch that
has not started is not given back at once either: it keeps the drain time,
as before.

For an expensive step, set `drainSeconds` to cover the longest batch, so
that scaling down and node drains do not throw away paid work.

## Coordinator restarts and hand-overs

When a coordinator restarts, or the run moves to another coordinator
replica, the replicas reconnect and keep their batches; no worker is
restarted. Batches whose holders do not come back are handed out again
after the coordinator's `--batch-lease-grace` (30 seconds by default), and
the node's ordered output waits behind the first such batch for that
long.

## Trimming

With `retention.trimConsumed: true` on the pipeline, a parallel node's
records are trimmed while the run goes on, and so is its input
(`docs/guide/large-data.md`; the rules in `docs/guide/operations.md`,
"Trimming consumed input"):

- **Its input** is trimmed up to one byte before the first batch that is
  not released: batches are released in input order, so a batch that hangs
  holds the trim point of the node's input (set a `batchTimeout`). After a
  coordinator restart or a hand-over, that wait can last up to
  `--batch-lease-grace` for a batch still leased by a replica that does not
  come back, on top of the settle period of a coordinator that has just
  started.
- **Its own records** (cuts, commits, parts, failure records and release
  records of released batches) are trimmed once their output lies below
  the trim point of every output port, by a marker `batches/trim/<in-start>`
  written first. The newest released batch is always kept, and a
  coordinator that loads the node reads from the highest marker on. The
  marker also records how many batches lie before it, so the node's
  committed count (`batches.committed`, and the progress that resets the
  node's failure count) survives a coordinator restart, a hand-over or an
  idle eviction after a trim.
- **Never trimmed:** the input of a parallel node that has no outputs (its
  batches leave no release records, so the store cannot show what it
  consumed), and every record of a node one of whose output ports has no
  consumer.
- Failure records of trimmed batches are deleted with them; the read API
  answers `410 Gone` below the trim point, including for the offsets of an
  old failure message.

## Failures

A failure that counts is charged to the batch the replica held:

- the shim reports that the program exited non-zero or was killed while it
  worked on the batch;
- the operator reports a replica pod that died in a way that counts, such
  as an OOM kill of the container, and the coordinator charges the batch
  that pod held;
- the batch ran longer than `batchTimeout`.

A worker is started together with its first batch, whose records are
already on its stdin. Without `announcesReady`, a worker that crashes
while starting or loading is charged to that batch, and a run that fails
on a batch with a load-time error in the message (a missing model file,
say) has a broken worker, not bad records. With `announcesReady: true`,
such a worker exits 93 before it is ready, gives its batch back and is
counted against the node (below), so the run fails with the node's
message instead and no batch is charged. Set the field for workers built
on the Go SDK; do not set it for a program that never writes
`{"runnel":"ready"}`, or every failure on a worker's first batch counts
against the node.

A counted failure of a replica that held no batch (a worker that crashed
while idle between batches, a failed shim install) is charged to the
node. The node's count resets when the number of committed batches grows,
and the node fails when it has failed more than `maxRestarts` times in a
row (`spec.maxRestarts` of the Run, default 3, at most 1000; a Run created
before that limit with a larger value behaves as 1000).

A pod's death that the operator reports after the batch the pod held was
leased again to another replica, or taken over by a newer pod of the same
slot (its lease lapsed while the report was on its way), counts on the
node, not on the batch, when the pod had stored nothing of that batch: the
batch has moved on. So a poisoned batch whose pods die before storing
anything and are replaced before their deaths are reported is bounded by
the node's count, which resets when other replicas commit, rather than by
the batch's own `maxRestarts + 1`. A pod that had already stored output or
a failure record of the batch is still charged to the batch when its death
is reported that late; together with a failure of the batch's new holder
the batch can then have one failure record more than `maxRestarts + 1`.
Both cases need a report that arrives later than `--batch-lease-grace`.

The run fails when one batch has failed more than `maxRestarts` times,
with the message

```
node <id>: the batch at input offset <n> failed <k> times: <last message>
```

for example `node embed: the batch at input offset 73400320 failed 4
times: process exited: exit status 1; last stderr line: bad record`. The
count is exact: once one batch has failed `maxRestarts + 1` times, the
coordinator hands out no further batch of the node (batches already held
may still commit), so `<k>` is `maxRestarts + 1` however many replicas
the node has. The rare exceptions are under "Known limits".
Batch failures never reset: a batch that crashes every replica stops the
run even while other batches succeed. A replica removed from outside
(preemption, deletion, an eviction not caused by the pod's own limits)
costs only the repeated work.

Some failures end the node and the run at once, without retries: a
command that cannot start (exit 89), and the other permanent exit codes
in the table below.

The shim reserves exit codes 86 to 93 for itself. A program that exits
with one of them is reported as exit 1, with the real code in the message.

| Code | Meaning |
|---|---|
| 86 | replayed output differs from the released output (a node in `replay` mode); permanent: the node and the run fail at once |
| 87 | stdout that no `route` message claimed |
| 88 | a malformed control message, for example an acknowledgement the shim cannot accept |
| 89 | an authentication or protocol error, a command that cannot start, or data the node needs that is gone from the object store (the coordinator's `lost` error: retrying cannot bring it back); permanent: the node and the run fail at once |
| 90 | a newer attempt of the pod exists; permanent for the newest attempt of its slot, ignored for an older one |
| 91 | the shim was told to stop, or could not complete its first handshake in time; not counted |
| 92 | replace this replica without counting a failure (its batch failure was already reported, or a batch its worker had read was taken away) |
| 93 | the worker failed before it was ready (with `announcesReady: true`); counted against the node, not a batch |

### Finding the records of a failed batch

The offset in the message is an offset in the node's **input**: the stream
of the upstream port that the edge into the node reads. Read it with the
coordinator's read API (setup, token and CA bundle as in
`deploy/README.md`, "Read streams"). For a node `embed` fed by
`fetch.output` in run `embed-x7k2p` of namespace `team-a`, with the default
`batchBytes` of 1 MiB:

```sh
curl --cacert ca.crt -H "Authorization: Bearer $TOKEN" \
  "https://runnel-coordinator.runnel-system.svc:8045/read/v1/namespaces/team-a/runs/embed-x7k2p/streams/fetch/output?offset=73400319&limit=1114112"
```

The read starts one byte before the batch so that you can tell where its
first record begins: if that byte is an LF, the batch's first record
starts at the next byte; otherwise the first line belongs to the batch
before, and the batch's records start after the first LF. (A batch at
offset 0 starts with a record; read it from 0.) The batch is at
most `batchBytes` long (shorter when it was cut early), and its last
record may run past its end, so the range above holds the batch and a
little more; the records that begin after the batch's end belong to later
batches. If the last line of what you read has no LF, the batch's last
record runs past the read: read on from the offset where the read ended
(the request's offset plus the bytes returned) until an LF. One request
returns at most 16 MiB; read a larger `batchBytes` in
several requests, continuing at the offset where the previous one ended.

## Reading the status

The run's status shows, for a parallel node, beside the usual `phase`,
`message`, `ports` and `inputBytes` (for a parallel node, the end of the
last batch committed with every batch before it):

| Field | Meaning |
|---|---|
| `replicas` | the number of replicas the node should run now |
| `scaleDownAfter` | set while a lower number waits for `--scale-down-delay`: the earliest time the count may drop |
| `backlogBytes` | released input that no committed batch covers |
| `batches.committed`, `batches.running` | committed batches (released or not), and batches being worked on |
| `batches.oldestRunningSeconds` | the age of the oldest running batch; a hang shows here |
| `failedBatch.inputOffset`, `.failures`, `.message` | the uncommitted batch with the most failures, while there is one; the batch that failed the node once it failed |
| `slots[]` | one entry per replica slot that ever ran: `slot`, `attempt` (counted per slot), `phase`, `message`, `nextAttemptTime` (when a slot in backoff starts its next pod) |
| `slots[].lastFailure` | how the slot's last pod ended: `attempt`, `exitCode`, `reason`, `message`, `time`, and `counted: true` when it counted against the node; a failure charged to a batch has no `counted` field and a message that starts with "charged to the batch the replica held" |

Numbers are written at the operator's rationed progress interval, a few
seconds or more.

## Known limits

- Output is ordered only: a slow batch delays everything after it
  downstream (the other replicas go on working). There is no speculative
  execution of slow batches, no parallel source, and batches are sized in
  bytes, not records.
- Failure counting is exact per coordinator that owns the run. What
  remains inexact: while two coordinators both believe they own the run
  (for a moment during a membership change), each can hand the batch out
  once more before the other's records reach it; a replica whose report of
  a failed batch was stored but never acknowledged, and which could not
  reconnect within 10 s, is counted on the batch and also on the node;
  after a coordinator crash before a failure was stored, a replica that
  had written no output of that batch has its failure counted on the node,
  not the batch; the operator's report of a pod's death, repeated
  after a coordinator restart once the pod's batch has committed, is
  answered "not charged", so that failure lands on the node; and after a
  hand-over while the old owner's write of a failure record is still in
  flight, the new owner cannot place the replica's repeated report of an
  execution that wrote no output and drops it, so the replica exits with
  the program's failure, which can count on the node, and if the old
  owner's write then lands the same failure counts on the batch too.
- When the coordinator still sees the session of a pod that has died, the
  operator retries its failure report for up to 3 minutes and then counts
  the failure against the node instead of the batch.
- A replica that is stopped while it waits for its next batch exits at
  once; a batch the coordinator handed out just before it read the
  replica's close was never received, cannot be given back, and waits
  the coordinator's `--batch-lease-grace` (30 seconds by default) before
  another replica gets it.
- After a period in which two coordinators held a run, a coordinator that
  kept stale state of a parallel node reads the node's records again once
  it has committed nothing for `--batch-refresh` (15 seconds by default),
  so downstream readers can see the node's output frozen for about that
  long.
- With trimming on, the operator's report of a pod's death, repeated after
  a coordinator restart for a pod whose batch has since been trimmed, is
  answered "not charged" (the batch's records are gone), so that failure
  counts against the node, where before the trim it was charged to the
  batch. Each such report counts once on the node, and reports that come
  in one operator pass, or without a batch committed between them, add
  up: `maxRestarts + 1` of them (4 with the default `maxRestarts: 3`, for
  example after many replicas were killed at once and the coordinator
  crashed before answering their reports) fail the node though none of
  the failures was its own. Reaching it needs the repeats to arrive after
  the batches were run again, released and trimmed: at least the lease
  grace plus a trim interval, plus the settle period of a coordinator
  that has just started.
- **A node that is never trimmed cannot be loaded past a size.** A
  coordinator loads a parallel node (at the first HELLO after it
  restarted, took the run over or evicted it as idle) by listing all of
  the node's records, within a fixed 30 seconds. Without trimming the
  records grow with every batch: on every parallel node of a pipeline
  without `retention.trimConsumed: true` (the default), on a node one of
  whose output ports has no consumer, and on a node without outputs. Once
  the listing takes longer than 30 seconds, every HELLO of the node is
  answered a temporary store error, its replicas never get a batch, and
  the run stalls without failing
  (`runnel_coordinator_hellos_total{outcome="retry"}` rises). As an
  estimate, not a measurement: with 1 MiB batches and one output port a
  batch leaves at least 4 keys, and at 10 to 200 ms per page of 1000 keys
  30 seconds lists 150,000 to 3,000,000 keys, about 40 to 750 GiB of the
  node's input. For long runs set `retention.trimConsumed: true` and give
  every output port a consumer, or keep the runs shorter.
- In `worker` mode, children of the worker that it orphaned and that exit
  on their own stay zombies until the worker's process group is killed
  (when the pod stops or the worker is ended). The shim builds and runs on
  Linux and macOS only.
