# Embedding example

A pipeline that turns text records into vectors, with the embedding step as
a parallel node in worker mode. The model is a stand-in: a fixed load time,
a fixed time per record and a vector derived from a hash of the text, so
the example runs anywhere and its cost is known. The author's guide to
parallel nodes is [`docs/guide/parallel-nodes.md`](../../docs/guide/parallel-nodes.md);
this example follows it.

```
source (model -gen 20000) → embed (model, parallel, up to 8 replicas) → sink (cat)
```

- `model/main.go` is the program, written on the Go SDK
  (`runnel.stream/runnel/sdk`). It sleeps `-load` (5 s) once, then reads records
  `{"id":…,"text":…}` and writes `{"id":…,"vector":[…]}` with `-dim` (64)
  numbers, sleeping `-per-record` (20 ms) per record and sending one
  `model_calls` metric per record (a counter: it appears on the
  coordinator's metrics endpoint as
  `runnel_ext_counter_total{name="model_calls"}`, see
  `docs/guide/operations.md`). With `-gen N` it writes N records instead
  (ids 0 to N-1, about 512 bytes of text each) and exits: that is the
  pipeline's source, so the example needs one image and no input file.
- `pipeline.yaml` is the Pipeline. `embed` has `process: worker` (one model
  process per pod, loaded once), `batchBytes: 64Ki` (a record is 537 bytes on
  average, as measured, so a batch is about 122 records, about 2.4 s of
  model time) and
  `drainSeconds: 60`. Every node is declared inline, so no image
  descriptor is needed.

## Build and run

The model is an ordinary Go program. An image needs the binary as `model`
on its `PATH`; the sink uses `busybox:1.36`. For instance:

```dockerfile
FROM golang:1.25 AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -o /model ./examples/embed/model

FROM busybox:1.36
COPY --from=build /model /usr/local/bin/model
```

Push it, put its name in place of `registry.example.com/runnel-embed-model:dev`
(twice) in `pipeline.yaml`, and in an enrolled namespace (see
`deploy/README.md`):

```sh
kubectl apply -n team-a -f examples/embed/pipeline.yaml
kubectl create -n team-a -f - <<'EOF'
apiVersion: runnel.stream/v1alpha1
kind: Run
metadata: {generateName: embed-}
spec:
  pipelineRef: {name: embed}
EOF
```

`kubectl get run -n team-a -o yaml` shows `status.nodes[embed].replicas`
rising with the backlog and `batches.committed` growing; each replica's log
carries its `model_calls` lines. The repository's own test image holds the
binary too (`runnel-testprogs:dev`, built by the `Dockerfile`), which is
what the measurement uses.

On a laptop, without a cluster, the program runs over a pipe:

```sh
go run ./examples/embed/model -gen 3 | go run ./examples/embed/model -load 0s
```

The vectors go to stdout; the metric lines and the batch acknowledgement
go to stderr, where the shim reads them in a node.

## Changing it into a real model

- **Load the model where `time.Sleep(*load)` is**, before the loop and
  before `sdk.NewWorker`, which announces that the worker is ready: once
  per pod. A load that fails should exit non-zero with the reason. Because
  `pipeline.yaml` sets `announcesReady: true`, such a failure counts
  against the node (the replica exits 93), not against the batch the pod
  was given, and a model that never loads fails the run with the node's
  message. Without that field it would be charged to the pod's first
  batch, and the run's failure message would name a batch whose records
  are fine.
- **Replace `embed`** with the model call, and keep writing the output
  through `w.Write` only: the SDK counts the bytes, flushes them and
  acknowledges the batch when the input runs dry. Write nothing to stdout
  any other way.
- **Batch the calls if your model wants batches.** `w.Drained()` tells you
  that no further record is waiting; that is a natural place to run what
  you collected, before the next `Next`.
- **Set `drainSeconds` to cover the longest batch.** A replica that is
  scaled down or drained finishes its batch within `drainSeconds`, and the
  work is kept. A batch that does not finish in time is run again
  elsewhere: with an expensive model that is paid twice.
- **`batchBytes`**: big enough that a batch amortises its overhead (a
  round trip to the coordinator, a commit), small enough that a lost batch
  is cheap to redo. Here it is a few seconds of model time.
- **Side effects must be idempotent.** A batch may run more than once
  (after a pod is lost, for one); only one run's output counts, but calls
  that change something outside, such as writing to a database or charging
  an API, happen again. Key them by record id.
- A record the model cannot read fails the process (exit 1, with the byte
  offset in the process's input). The run fails on that batch once it has
  failed `maxRestarts + 1` times, however many replicas there are, naming
  the batch's offset in the node's input.

## Measurements

`test/kind/embed_test.go` (`TestEmbedMeasure`, `make measure-kind`) runs
this file on the kind cluster with 1, 2, 4 and 8 replicas, undisturbed and
with replica pods deleted every 20 s. The results are in
[`docs/measurements/2026-plan-4.md`](../../docs/measurements/2026-plan-4.md).
