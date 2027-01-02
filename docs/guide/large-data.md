# Large data

This guide is for pipeline authors whose runs move a lot of data: how much
belongs in a stream, how a pipeline must look to stay small while it runs,
and what is never trimmed. The operator's side (retention, trimming,
memory, the flags) is in `docs/guide/operations.md`, "Retention and
trimming".

## Bytes in the stream, or references

Every byte a node writes to stdout passes through the coordinator and is
recorded in the object store, on every output port, in full. That is what
makes recovery work (a replacement reads its input from the recorded
stream, never from the upstream node), and it has three costs:

- **Storage.** Without trimming, every stream of a run is kept for the life
  of the run and after it: until `retention.afterEnd` after its end when
  the pipeline sets it, otherwise with the run (retention policies that
  delete from the bucket come later). A three-node pipeline over 1 TB
  stores about 2 TB.
- **The coordinator's path.** All bytes pass through the coordinator
  replica that owns the run, and through the network between pods,
  coordinator and bucket; across zones, that traffic is the main cost. By
  default the coordinators run beside the operator and the console, so
  those machines carry it. With `runnel install --worker-node-selector` it
  stays on the machines that run pipelines, which is the better layout for
  large data on a cluster with a separate pool for them
  (`docs/guide/operations.md`, "Coordinators on the worker machines").
- **Recovery.** A `replay` node that dies late regenerates everything
  before; an `atomic` node shows nothing downstream until it is done and
  restarts from the beginning.

So:

- **Up to tens of gigabytes per run, put the bytes in the stream.** Runnel
  then records, checksums and replays them for you.
- **Above that, put references in the stream**: records that name objects
  (an object key, a URI, a Parquet file in a bucket), a few thousand lines
  in all. The steps read and write the objects themselves. Runnel then gives
  ordering, retries and exactly-once over the list of references, not over
  the payload, which it neither records nor verifies.

## One file out of a big remote archive

A dataset often comes as one large zip on an HTTP server: thousands of
videos in a 200 GB archive, say. The rills `zip-list` and `zip-read` read
such an archive by HTTP range requests: `zip-list` reads only its index,
`zip-read` only the index and the files it is asked for. Neither ever
downloads the whole archive.

Split the work in two pipelines and a Queue between them:

1. A listing pipeline: `zip-list` (with `match` to pick the files, `*.mp4`
   say) writes one JSON row per file, `{"url": ..., "name": ...,
   "size": ...}`, and `queue-push` turns each row into an item of a
   Queue. The rows are references, a few hundred bytes each.
2. The Queue's pipeline handles one file per Run. Its first node is
   `zip-read` with

   ```json
   {"url": "{{$.url}}", "member": "{{$.name}}"}
   ```

   followed by the steps for that one file (`face-landmarks` or
   `pose-landmarks`, for a video). Each file is then its own Run: retried
   on its own, run side by side up to the Queue's `maxConcurrent`.

```yaml
apiVersion: runnel.stream/v1alpha1
kind: Pipeline
metadata: {name: list-videos}
spec:
  nodes:
    - id: list
      rill: zip-list@0.1.1
      config: {url: "https://data.example.com/videos.zip", match: "*.mp4"}
    - id: push
      rill: queue-push@0.1.1
      config: {queue: videos}
      serviceAccountName: pusher      # holds runnel-queue-pusher
  edges:
    - {from: list, to: push}
---
apiVersion: runnel.stream/v1alpha1
kind: Pipeline
metadata: {name: one-video}
spec:
  retention: {afterEnd: 24h}
  nodes:
    - id: read
      rill: zip-read@0.1.1
      config: {url: "{{$.url}}", member: "{{$.name}}"}
    - id: faces
      rill: face-landmarks@0.1.0
      config: {fps: 10}
      resources:
        requests: {ephemeral-storage: 8Gi}   # more than the largest video
  edges:
    - {from: read, to: faces}
---
apiVersion: runnel.stream/v1alpha1
kind: Queue
metadata: {name: videos}
spec:
  pipelineRef: {name: one-video}   # every item starts a Run of one-video
  maxConcurrent: 8                 # files handled at once
```

The Queue's other fields (attempts, back-off, timeouts) are in
`docs/guide/queues.md`.

What the server must do, and what is sent to it:

- **Range requests.** The server must answer a `Range` request with `206`
  and a `Content-Range` that gives the archive's total size. One that
  answers `200` with the whole archive, or gives no total size, fails the
  node at once: neither rill falls back to reading everything. Most
  static file servers and object stores do this; check yours with `curl
  -sI -H 'Range: bytes=0-0' <url>`.
- **The archive must not change during a Run.** Every answer must give
  the first answer's size (and `ETag`, when it has one); otherwise the
  node fails with "the zip changed during the run".
- **Tokens stay on the configured host.** `auth` (a `static` credential)
  and `headers` are sent only to the host of the configured URL, and
  `auth` needs an `https` URL. Redirects are followed, at most 10; a
  redirect to another host (a storage host behind a signed address) is
  followed without them. When the address the redirects ended at later
  answers 401 or 403 (a signed address that expired), the redirects are
  followed again from the configured URL.

The bytes `zip-read` writes are recorded like any stream: a 5 GB video
read by `zip-read` is 5 GB in the object store, kept as long as the Run's
retention says (the next section). Set `retention.afterEnd` on the
per-file pipeline so that each Run's copy goes away after a while, and
give the downstream node room for its input (`face-landmarks`
and `pose-landmarks` spool the video to their disk: request
`ephemeral-storage` of at least the largest file).

## A pipeline that stays small while it runs

A long or endless run of bytes stays small only when its streams are
trimmed: their consumed beginning is deleted while the run goes on. The
coordinator trims a stream only when no node can ever read its beginning
again, which the pipeline has to make provable. Deleting frees space only
on a bucket without versioning (or with a lifecycle rule that expires
noncurrent versions and delete markers): on a versioned bucket every
deletion leaves the bytes behind as a noncurrent version, and the bucket
grows as if nothing were trimmed (`docs/guide/operations.md`, "What the
store must support"). Such a pipeline:

1. **Sets `retention.trimConsumed: true`** on the Pipeline:

   ```yaml
   spec:
     retention:
       trimConsumed: true
       afterEnd: 24h        # how long the rest is kept after the run ends (unset: kept)
       recordBytes: 256Mi   # the head of every output port is never trimmed (default; 0 none)
   ```

   Trimming keeps the first `recordBytes` of every output port as the
   run's recorded data, readable after the run as the rest of what was
   not trimmed: a segment (or a parallel node's batch) that starts below
   it is never deleted, so each port keeps up to one segment or batch
   more. Budget it: a node with five output ports keeps up to about
   1.25 GiB with the default. Set it to `0` to keep nothing.

2. **Uses `checkpoint` nodes or parallel nodes throughout.** The producer
   of a trimmed stream must be a `checkpoint` node, an `atomic` node or a
   parallel node, and every consumer a `checkpoint` node or a parallel
   node with outputs. A `replay` node anywhere stops trimming of its input
   and of its output.
3. **Checkpoints often.** A stream is trimmed only up to what the
   checkpoints prove: a `checkpoint` consumer's last checkpointed input
   position, and a `checkpoint` producer's last checkpointed output
   position (so that a replacement of the producer never starts below the
   trim point). A new attempt of either holds trimming until it has stored
   its first checkpoint. A node that never checkpoints holds the whole
   stream; a parallel node holds its input at its first batch that is not
   released, so a batch that never finishes holds it too (set a
   `batchTimeout`).
4. **Ends in a node that writes nothing.** Output that no node consumes is
   the run's result and is never trimmed: a last node that writes to stdout
   keeps all of it until the run's retention ends. Let the last node write
   its results elsewhere (a database, a bucket) and nothing to stdout. Make
   it a `checkpoint` node, not a parallel node: the input of a parallel node
   without outputs is never trimmed (its batches leave no records that show
   what it consumed).
5. **Keeps the lag limit modest.** The lag limit of an edge (`lagLimit`,
   1 GiB by default; `"0"` is unlimited) bounds how far a producer runs
   ahead of its slowest consumer, and so most of what a trimmed stream
   holds.

How much a trimmed stream holds: about the edge's lag limit plus one
checkpoint interval of data. A coordinator that has just started trims
nothing for the settle period (2 minutes by default), also for a run handed
over to it, so add what flows meanwhile; a run handed over to a coordinator
that was already running is trimmed at its next pass. The tests assert,
per trimmed stream, at most

    lag limit + rate × (settle period + 2 × trim interval + one checkpoint interval) + 32 MiB

and stayed well under it: in the local chaos test at 16 MiB/s with kills
of every kind, the stored bytes peaked at 15.7 to 43.0 MB for the
source's stream and 13.6 to 41.9 MB for the parallel node's records,
against a bound of 69.6 MB (`TestTrimUnderChaos`, 10 runs;
`docs/measurements/2026-plan-6.md`).

A sketch of such a pipeline (the images are examples):

```yaml
apiVersion: runnel.stream/v1alpha1
kind: Pipeline
metadata: {name: ingest}
spec:
  retention: {trimConsumed: true}
  nodes:
    - id: src                       # reads a source, checkpoints its cursor
      image: ghcr.io/acme/source:1.0
      recovery: checkpoint
    - id: enrich                    # a parallel step
      image: ghcr.io/acme/enrich:1.0
      parallel: {maxReplicas: 8}
    - id: load                      # writes to a database, nothing to stdout
      image: ghcr.io/acme/loader:1.0
      recovery: checkpoint
  edges:
    - {from: src, to: enrich, lagLimit: 256Mi}
    - {from: enrich, to: load, lagLimit: 256Mi}
```

Here `src`'s stream is trimmed up to the input of `enrich`'s first
unreleased batch and `src`'s own last checkpoint; `enrich`'s records up to
`load`'s last checkpoint; and `load` writes nothing that would be kept.

## What is never trimmed, and why

- **Output that no node consumes**: it is the run's result.
- **The output of a `replay` producer**: its replacement regenerates the
  output from offset 0 and verifies it against what is stored.
- **A stream with any `replay` or `atomic` consumer**: that consumer's
  replacement reads its input from offset 0.
- **The input of a parallel node without outputs**: the store holds no
  record of which of it was consumed.
- **The records of a parallel node any of whose output ports has no
  consumer**: that port's output is a result, and the records hold it.
- **What follows the last checkpoint**: of a `checkpoint` producer's output
  and of a `checkpoint` consumer's input, also after the stream is sealed
  or the consumer has finished, until the run's retention; and so all of
  it for a node that never checkpoints.
- **The first `retention.recordBytes` of every output port** (256 MiB by
  default), kept as the run's recorded data.
- **Anything of a pipeline without `retention.trimConsumed: true`.**
  For a parallel node this has a limit beyond storage: its records grow
  with every batch, and once listing them takes longer than the 30 s a
  coordinator allows for loading the node, the run stalls after the next
  coordinator restart, hand-over or idle eviction (`docs/guide/parallel-nodes.md`,
  "Known limits"; the same holds for a parallel node with a port nobody
  consumes, or without outputs). Long runs through parallel nodes should
  set `trimConsumed` and consume every port.

What is not trimmed stays with the run: kept, or, when the pipeline sets
`afterEnd`, deleted with the rest of the run that long after it ends
(counted from the operator's first release of the run when that comes
later, which is normally seconds after the end).

## What you see

- `status.nodes[].ports[].trimmed` of the Run: where each port's output now
  begins (absent or 0: untrimmed).
- The read API (`deploy/README.md`, "Read streams"): `/streams` shows each
  stream's `trimmed`; a read below it is answered `410 Gone`.
- A node that would have to read below the trim point (a defect, or
  objects changed by hand) is never served a gap: it fails for good with
  `lost` (exit 89), and so does its run (`docs/guide/operations.md`, "Lost
  data").
