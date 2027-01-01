# Operating Runnel

This guide is for the people who run Runnel on a cluster: how to collect its
metrics and traces, what every metric means (the credential broker's
too), which alerts are worth having,
how the object store client is bounded and what the store must support,
what the coordinator deletes and when, how much memory it needs, in which
order to upgrade and how to roll back, how to run pipelines on preemptible
nodes, and the limits that remain.
Installing Runnel is in `deploy/README.md`; running it on one machine, in
Docker, is in [Runnel on your machine](local.md); writing parallel nodes is in
`docs/guide/parallel-nodes.md`; how a pipeline that moves a lot of data
stays small is in `docs/guide/large-data.md`; using queues is in
`docs/guide/queues.md`, schedules in `docs/guide/schedules.md`, and alerts
(Notifiers) in `docs/guide/alerts.md`.

Contents:

- [Scraping the metrics](#scraping-the-metrics), [Series and labels](#series-and-labels), [Metrics reference](#metrics-reference)
- [Alerts worth having](#alerts-worth-having)
- [Traces](#traces)
- [The object store client](#the-object-store-client) and [what the store must support](#what-the-store-must-support)
- [Retention and trimming](#retention-and-trimming): [what is deleted, when and by whom](#what-is-deleted-when-and-by-whom), [a run's retention](#a-runs-retention), [trimming](#trimming-consumed-input), [what stops or delays trimming](#what-stops-or-delays-trimming), [what is never trimmed and why](#what-is-never-trimmed-and-why), [lost data](#lost-data), [the flags](#the-flags-of-deletion-the-cache-and-memory)
- [Queues](#queues): [who does what](#who-does-what-for-queues), [the flags](#the-flags-of-queues), [reading the queue metrics](#reading-the-queue-metrics), [when the coordinator or the operator is away](#when-the-coordinator-or-the-operator-is-away), [sizing queues](#sizing-queues)
- [Schedules](#schedules): [who does what](#who-does-what-for-schedules), [the rights](#the-rights-of-schedules), [upgrading](#upgrading-to-schedules)
- [Alerts (Notifiers)](#alerts-notifiers): [who does what](#who-does-what-for-notifiers), [the rights](#the-rights-of-notifiers), [egress](#egress-of-notifiers), [the test-only flag](#the-test-only-flag-of-notifiers), [upgrading](#upgrading-to-notifiers)
- [Sizing](#sizing), with [coordinator memory](#coordinator-memory), [the memory budget](#the-memory-budget) and [coordinators on the worker machines](#coordinators-on-the-worker-machines)
- [Upgrades](#upgrades), with [runs that ended before this version are kept](#runs-that-ended-before-this-version-are-kept), [rolling the coordinators back past this version](#rolling-the-coordinators-back-past-this-version) (past trimming), [the `next/` objects](#the-next-objects) and [rolling back past the `next/` objects](#rolling-back-past-the-next-objects)
- [Pulling node images from a mirror](#pulling-node-images-from-a-mirror)
- [Running on preemptible nodes](#running-on-preemptible-nodes)
- [Are my GPU nodes gone?](#are-my-gpu-nodes-gone)
- [Known limits](#known-limits)
- [Platforms](#platforms)

## Scraping the metrics

Three processes serve metrics, all in Prometheus text format at `/metrics`,
over plain HTTP without authentication, even where their other ports serve
TLS:

| Process | Port | Flag | Container port name |
|---|---|---|---|
| coordinator | 8046 | `--metrics-listen` (default `:8046`; empty turns the endpoint off) | `metrics` |
| operator | 8080 | `--metrics-bind-address` (default `:8080`; `0` turns it off) | `metrics` |
| credential broker | 9090 | `--metrics` (default `:9090`; empty turns it off) | `metrics` |

Each pod is scraped on its own; no Service exposes the metrics ports. Every
coordinator replica serves the series of the runs it owns, so sum over the
replicas. With more than one operator replica, only the elected leader
reconciles runs and reads them for the gauges, so `runnel_runs`,
`runnel_replicas` and `runnel_node_restarts_total` come from the leader.

There are three ways to have them scraped:

- **Annotations.** Both pod templates carry `prometheus.io/scrape: "true"`,
  `prometheus.io/port` (`8046` or `8080`) and `prometheus.io/path:
  /metrics`, for a Prometheus configured to follow them.
- **The monitoring component.** With the Prometheus operator, add
  `deploy/monitoring` to your overlay as a kustomize component. It adds a
  `PodMonitor` for each Deployment, in `runnel-system`, on the container
  port named `metrics`. Your Prometheus must select PodMonitors in
  `runnel-system`.
- **Your own scrape configuration**, on the operator's and the
  coordinators' pods in `runnel-system` and the ports above. Coordinators on
  the worker machines are pods of the DaemonSet `runnel-coordinator-worker`,
  with the same label `app.kubernetes.io/name: runnel-coordinator`.

Whatever the way, the scraper's namespace must carry the label
`runnel.stream/scrape=enabled`:

```sh
kubectl label namespace monitoring runnel.stream/scrape=enabled
```

The NetworkPolicies of `deploy/base` deny all ingress to `runnel-system`
except, on the metrics ports, from pods of namespaces with that label.

**What an unauthenticated port means.** The series carry the namespace,
pipeline and node names of every project, with their byte counts, failure
counts and extension metrics. The ports are meant for the cluster's
operators, not for project users. On a CNI that does not enforce
NetworkPolicy the policies above do nothing, and any pod in the cluster can
read both ports (and the operator's health port 8081). If that matters on
your cluster, use a CNI that enforces policies, or turn the endpoints off
(`--metrics-listen=` on the coordinator, `--metrics-bind-address=0` on the
operator) and push by OTLP instead (below).

## Series and labels

Every series of a stream, a node or a parallel node is labelled
`namespace`, `pipeline` (the Run's `spec.pipelineRef.name`) and `node`,
plus `port`, `consumer` or `reason` where the table says so. They are **not**
labelled by run:

- a counter is the sum over the runs of the pipeline that this coordinator
  replica owns, and keeps what an evicted run counted;
- a gauge is the largest value among the runs of the pipeline held in
  memory (`runnel_node_sessions`: their sum), and has no series once the
  runs are evicted.

For an endless pipeline with one run, the series is that run. Per-run
numbers are always in `Run.status` and in the coordinator's API.

**The run label.** `--metrics-run-label` on the coordinator adds the label
`run` (the Run's name) to these series and makes each exact per run. Its
cost: every run adds its own series, and the counters of a run stay after
the run is evicted, until the coordinator restarts. With many short runs
the number of series grows with the number of runs; see
`docs/measurements/2026-plan-5.md` for counts. Leave it off unless you
have few, long runs.

**Scopes and the series limit.** Every series carries the label
`otel_scope_name` (and the empty `otel_scope_version` and
`otel_scope_schema_url`): `runnel.stream/runnel` for a process's own series,
`runnel.stream/namespace/<namespace>` for those labelled with a namespace.
Every instrument labelled with a namespace exists once per namespace, on
that namespace's scope. `--metrics-series-limit` (default `2000`, at least
`100`; a flag of the coordinator and of the operator) bounds the series of
one metric in one namespace (and of each process metric). A namespace that
exceeds it, for example by generating pipeline or node names without end,
has its further series added to that metric's single overflow series
`otel_metric_overflow="true"` in its own scope, until the process restarts.
No other namespace is affected: a namespace is a security boundary, and one
tenant cannot push another's series out.

## Metrics reference

These tables are checked against the instruments the code registers
(`TestOperationsGuideListsEveryMetric` in `internal/telemetry`): a metric
added without a row here, or a row whose metric is gone, fails the test.
Names are as the Prometheus endpoint shows them; a histogram `x` appears as
`x_bucket`, `x_sum` and `x_count`.

### Coordinator, per process

No pipeline labels.

| Metric | Kind | Labels | Meaning |
|---|---|---|---|
| `runnel_coordinator_runs` | gauge | | runs held in memory |
| `runnel_coordinator_sessions` | gauge | | live shim sessions |
| `runnel_coordinator_buffered_bytes` | gauge | | bytes received from producers and not yet durable |
| `runnel_coordinator_run_memory_budget_bytes` | gauge | | memory the runs held at once may reserve ("The memory budget"); 0 without `--memory-limit` |
| `runnel_coordinator_run_memory_reserved_bytes` | gauge | | memory the runs held in memory reserve; above the budget only while one run larger than all of it is held, alone |
| `runnel_coordinator_run_memory_lent_bytes` | gauge | | memory of the budget that no run reserves and busy streams and readers use now; they give it back when a run or a replica waits for it. With the reserved bytes never above the budget |
| `runnel_coordinator_runs_waiting` | gauge | | runs not loaded because the budget has no room for them. Above 0 for long: the coordinators are too few or too small. Each of their HELLOs counts as `retry` in `runnel_coordinator_hellos_total` |
| `runnel_coordinator_members` | gauge | | coordinator replicas in this replica's view of the membership |
| `runnel_coordinator_hellos_total` | counter | `outcome` | HELLOs answered: `accepted`, `redirected`, `retry` (an error the shim retries, such as a store that did not answer in time) or `refused` (for good: a bad token, a protocol error, a malformed control message, a superseded attempt, `lost`: data the node needs is gone from the object store, or its input would start below the stream's trim point). A connection that never sent a whole first frame, such as the kubelet's TCP probe, counts nothing |
| `runnel_coordinator_redirects_total` | counter | | HELLOs answered REDIRECT to the replica that owns the run |
| `runnel_store_request_duration_seconds` | histogram | `op`, `outcome` | object store calls. `op` is `put`, `get`, `head`, `list`, `delete` or `delete_many`; `outcome` is `ok`, `not_found`, `exists`, `timeout` or `error`. A listing (`List`, `ListPages`) is observed once per page the store returns (S3: up to 1000 keys) plus once for the whole; a listing of directories (`ListDirs`) once per page only (S3: up to 1000 keys and directories). So `op="list"` counts pages, not calls. A batch deletion is observed as `op="delete_many"` once per request of up to 1000 keys, however many keys it carries; on a store without batch deletion each key is a `delete`. On GCS a `delete_many` request is up to 1000 single deletes, 16 at a time, so its latency reads as that whole group's and delete throughput is bounded by that parallelism |
| `runnel_coordinator_segment_write_duration_seconds` | histogram | | time to make a stream segment durable, retries included |
| `runnel_coordinator_part_write_duration_seconds` | histogram | | time to make a part of a parallel node's batch output durable, retries included |
| `runnel_coordinator_deleted_objects_total` | counter | `reason` | objects deleted from the object store: `loser` (the parts of an execution that lost its batch), `epoch` (segments of an epoch that a newer epoch's start cut off entirely), `checkpoint` (old checkpoints, below the one recovery would choose), `trim` (consumed input of a stream or of a parallel node, with `retention.trimConsumed`), `retention` (the objects of a run whose retention after its end has passed) `queue` (the objects of a queue whose Queue is gone, from the queue sweeps) or `history` (log chunks of the run history, once merged into one object per node attempt). Every deletion goes through one paced queue per coordinator, at most 100 delete requests per second, each of up to 1000 keys |
| `runnel_coordinator_deleted_bytes_total` | counter | `reason` | bytes of those objects |
| `runnel_coordinator_retention_runs_total` | counter | `result` | runs the retention sweeps acted on: `deleted` (every object of a run whose retention has passed, its `ended` object last), `refused` (due, and kept: its Run exists and is not in a terminal phase, a forged or mistaken release, or this coordinator holds the run in memory, or an uncached read of the API server shows the Run its cache did not; each refusal is also logged, at each sweep), `adopted` (a run directory nobody reported got its `ended` object from the slow sweep, due or kept), `kept` (an `ended` object written before this version, which cannot say its spec set `afterEnd`, filed again under the kept hour; or an explicit one whose terminal Run records no `deleteAfter`) or `error` (a run whose `ended` object could not be read, whose objects could not be deleted, or whose absent Run the uncached read of the API server could not confirm: logged, and tried again at the next sweep, while the runs after it are swept). A due run whose Run does not exist is deleted only by a sweep at least the sweep interval (and at least a minute) after the first that found it so, once an uncached read of the API server confirms the absence. Counted by the replica that sweeps the run's namespace |
| `runnel_coordinator_deletions_dropped_total` | counter | `reason` | deletion jobs dropped because the coordinator's deletion queue was full, or because the condition a job was decided under no longer held when its turn came (a checkpoint cleanup or a trim when the trim gate has closed meanwhile; a retention deletion of a run this coordinator has meanwhile loaded). Nothing is lost for good: what a dropped job would have deleted is found again in the store by the next pass that looks (the next open of the stream, the next sweep) |
| `runnel_history_dropped_total` | counter | `kind` | log and sample chunks of the run history the coordinator dropped (`kind` `log` or `sample`): its history queue was full (more than 64 MiB or 256 chunks waiting for one writer), the shim's chunk was invalid, or the write failed 4 times. The pipeline is never held up for it; the container log still has every line, and the history lacks that chunk |
| `runnel_spans_dropped_total` | counter | `component` | spans of a run's trace not kept in the run history; `component` is the process (`runnel-coordinator`). Counted: spans the history's span writer refused (no run: no valid trace id, no `namespace` attribute or one that is not a namespace name, or an id longer than 32 characters; over the per-run limit of 20,000; the writer's 64 MiB buffer full; arriving after the writer was closed at shutdown), spans whose chunk failed to write after 3 tries, and spans the operator sent past the 4096 of one request or with invalid ids. A batch of the coordinator's own spans that its telemetry failed to hand to the writer is counted whole. The trace's other spans are kept; spans the SDK's own queue of 2048 lets go when the history falls behind are not counted |
| `runnel_coordinator_segment_cache_bytes` | gauge | | bytes of the objects the segment cache keeps (segments, parallel nodes' parts and release records), at most `--segment-cache-bytes`. The newest segment of each stream, and the segment or part each reader is reading and the one fetched ahead for it, are kept even when they have left the cache; they are then not counted |
| `runnel_coordinator_segment_cache_requests_total` | counter | `result` | reads through the segment cache: `hit` (served from memory, or by waiting for a fetch another reader started) or `miss` (fetched from the object store). The read API's reads are not counted |

The coordinator's own registry also serves the usual `go_*` and
`process_*` series.

### Coordinator, per stream, node and parallel node

Labelled `namespace`, `pipeline` and `node` (and `run` with
`--metrics-run-label`), plus the labels named.

| Metric | Kind | Labels | Meaning |
|---|---|---|---|
| `runnel_stream_received_bytes_total` | counter | `port` | bytes accepted from the producer |
| `runnel_stream_released_bytes_total` | counter | `port` | bytes made readable to consumers |
| `runnel_stream_delivered_bytes_total` | counter | `port`, `consumer` | bytes sent to a consumer's shim |
| `runnel_stream_lag_bytes` | gauge | `port`, `consumer` | released offset minus the consumer's position |
| `runnel_stream_backpressure_seconds_total` | counter | `port`, `reason` | time the producer had no credit: `lag` (a consumer is further behind than the edge's lag limit) or `durability` (its window is used up by bytes not yet durable). A parallel node's port shows `durability` only, summed over its replicas: the lag limit of a downstream edge holds back new batches there, not the window |
| `runnel_stream_stored_bytes` | gauge | `port` | durable length of the stream (for a parallel node's port, its released end) |
| `runnel_stream_trimmed_bytes` | gauge | `port` | the stream's trim point: where it now begins, its bytes below consumed by every consumer and deleted (`retention.trimConsumed`; 0 untrimmed; ordinary streams only) |
| `runnel_node_checkpoint_age_seconds` | gauge | | time since the node's last stored checkpoint (since the run was loaded, before the first); `checkpoint` mode, until its outputs are sealed |
| `runnel_node_sessions` | gauge | | live sessions (each replica of a parallel node counts) |
| `runnel_node_hello_refused_total` | counter | | HELLOs of the node refused for good |
| `runnel_node_replayed_bytes_total` | counter | | bytes a `replay` node's pods discarded while regenerating output already released (reported by the shims) |
| `runnel_batch_backlog_bytes` | gauge | | a parallel node's released input that no committed batch covers |
| `runnel_batches_running` | gauge | | a parallel node's leased batches |
| `runnel_batch_oldest_running_seconds` | gauge | | age of a parallel node's oldest lease; a hang shows here |
| `runnel_batches_committed_total` | counter | | batches committed by an execution leased by this replica |
| `runnel_batch_failures_total` | counter | | failures charged to batches, once per execution (a repeated report adds nothing) |
| `runnel_batch_leases_lapsed_total` | counter | | leases ended by `--batch-lease-grace` after their session ended |
| `runnel_batches_given_back_total` | counter | | leases a replica gave back (`GIVE_BACK`: told to stop with a batch it could not finish, or a worker that failed before it was ready), leased again at once. A shim or coordinator older than plan 5 does not give back (no `give-back` feature on the session): its abandoned batch waits `--batch-lease-grace`, and counts in `runnel_batch_leases_lapsed_total` only where the coordinator is the new one (an older coordinator has no such metric) |
| `runnel_batch_duration_seconds` | histogram | | a batch from its lease to its stored commit |
| `runnel_ext_counter_total` | counter | `name` | a node program's `metric` messages of kind `counter`, summed |
| `runnel_ext_gauge` | gauge | `name` | a node program's `metric` messages of kind `gauge`: the last value reported |
| `runnel_ext_dropped_total` | counter | | extension metric values not kept: a name beyond the node's 64, or an unusable kind, value or name |

**Extension metrics.** A node's program writes
`{"runnel":"metric","name":…,"value":…,"kind":"counter"|"gauge"}` on stderr.
The shim sums counters and keeps the last value of gauges, and sends them to the coordinator in a `STATS` frame on a
10 s timer and when its session ends in order (finish, stop, close); an
ordinary node also before its end of stream. Between two `STATS` frames
the shim holds at most 256 names; messages of further names in that
interval are dropped and counted in `runnel_ext_dropped_total`, and the
count starts afresh after each frame. No instrument is ever created
from what a pod sends: every name becomes a value of the label `name` of
the three fixed metrics above, lower-cased, with every byte outside
`[a-z0-9_]` made `_`, cut to 64 bytes. The only cap is 64 names per
namespace, pipeline and node; further names are counted in
`runnel_ext_dropped_total`. Only `name`, `value` and `kind` are read, so an
extension cannot add labels. The name `dropped` (after reduction, so also
`Dropped` or `DROPPED`) is reserved: the shim reports its own count of
dropped messages under it, so a program's metric of that name is dropped
and counted in `runnel_ext_dropped_total` instead. A counter value that
would make the sum overflow (two values near the largest float) is
dropped and counted too, and the sum so far is kept. Consequences:

- counters are exact across a graceful replacement of the pod (a stop, a
  scale-down, a drain), including the lines a program writes while the
  shim waits for it to exit (a worker after its stdin closed, a program
  after its stop signal): the shim reads the program's stderr to its end,
  for at most a second after the exit, before its last `STATS`; a pod
  killed outright loses up to the last 10 s of its counter deltas;
- a gauge reported by several pods of one node (replicas, or runs of one
  pipeline without the run label) is whatever was reported last; prefer
  counters;
- more than 5 `STATS` frames in any 10 s, or one larger than 64 KiB, is a
  protocol error that ends the session.

### Coordinator, per queue

Labelled `namespace` and `queue` (the Queue's name), plus the labels named.

| Metric | Kind | Labels | Meaning |
|---|---|---|---|
| `runnel_queue_pushes_total` | counter | `result` | items pushed through the queue API: `created` (a new item) or `exists` (its key names an item still remembered; nothing was created). Items answered `busy` or `error` are not counted |
| `runnel_queue_attempts_total` | counter | `outcome` | attempts of the queue's items that ended: `succeeded`, `failed`, `start_failed`, `cancelled`, `deleted` or `timeout` |
| `runnel_queue_start_delay_seconds` | histogram | | time from an item's push to its first start |
| `runnel_queue_refused_total` | counter | | requests of the queue API refused with `503` because the coordinator already had as many queue requests doing store work as it allows, in all or for the namespace |
| `runnel_queue_items` | gauge | `state` | the queue's items by state (`waiting`, `retrying`, `running`, `done`, `failed`, `dropped`), as last counted; a queue's series disappears about 10 minutes after its Queue stops being dispatched |

### Operator

The operator's series come with controller-runtime's own
(`controller_runtime_*`, `workqueue_*`, …) from one scrape.

| Metric | Kind | Labels | Meaning |
|---|---|---|---|
| `runnel_runs` | gauge | `namespace`, `phase` | Runs by phase (`Pending`, `Running`, `Succeeded`, `Failed`, `Cancelled`), every phase of a namespace that has a Run, 0 included; from the operator's cache, read every 10 s |
| `runnel_node_restarts_total` | counter | `namespace`, `pipeline`, `node`, `counted`, `reason` | endings of node attempts and replica slot attempts answered with a new attempt, counted once when status records them; `counted` is whether the ending counted against `maxRestarts`. The ending that makes a node give up is not a restart, nor is any ending judged in the pass that ends the run (no new attempt follows it). Reasons below |
| `runnel_replicas` | gauge | `namespace`, `pipeline`, `node`, `state` | a parallel node's replica pods, `wanted` and `live`, summed over the pipeline's Running runs |
| `runnel_operator_coordinator_requests_total` | counter | `call`, `outcome` | calls of the coordinator's API: `call` is `run_status`, `evict`, `replica_failed`, `queue_lease`, `queue_finish`, `queue_running` or `queue_stats`; `outcome` is `ok`, `not_found`, `conflict`, `unavailable`, `timeout` or `error` |
| `runnel_operator_coordinator_request_duration_seconds` | histogram | `call`, `outcome` | their duration |
| `runnel_operator_status_interval_seconds` | gauge | | the rationed interval at which each Running run's progress is read and written to its status |
| `runnel_operator_queue_leases_total` | counter | `namespace`, `queue` | the queue dispatcher's lease calls that the coordinator answered (a failed or unanswered call is not counted); a queue is asked while it has a free slot, every `--queue-poll` |
| `runnel_operator_queue_runs_created_total` | counter | `namespace`, `queue` | Runs the queue dispatcher created, one per started attempt (a Run found to exist already is not counted) |
| `runnel_history_lost_total` | counter | | Runs whose history finalizer `runnel.stream/history` the operator dropped without their final run record stored: the record kept failing for 10 minutes from its first failure after the Run's deletion began (or no coordinator is configured). Each one is also logged. The Run's earlier records stay in the history; it lacks its final one |
| `runnel_operator_cost_minutes_total` | counter | `outcome` | minutes the cost meter posted to a coordinator: `recorded` when one took them, `dropped` when none did by the next minute's wake (posted every 10 s until then). A dropped minute is also logged as `cost: minute <ts> not recorded: <err>`, and it is a gap in the cost history |
| `runnel_spans_dropped_total` | counter | `component` | spans of a run's trace not kept in the run history; `component` is the process (`runnel-operator`). The operator sends its spans to a coordinator, which keeps them: a batch the coordinator did not take (refused, unreachable, or no answer within 5 s) is counted whole here, and is not sent again. Spans the coordinator took but its history's writer refused are counted on the coordinator. The trace's other spans are kept; spans the SDK's own queue of 2048 lets go when the history falls behind are not counted |

### Broker

The credential broker's series, with Go's process series, on its port
9090 (see `docs/guide/credentials.md`, "Operating the broker").

| Metric | Kind | Labels | Meaning |
|---|---|---|---|
| `runnel_broker_mints_total` | counter | `kind`, `outcome` | mint requests the broker answered. `kind` is `gcp`, `aws` or `static` (`-` for a request whose body named no known kind); `outcome` is `ok`, `refused` (the caller may not have it: a malformed request, a token not accepted, a pod or Run that has ended, a node that is not in the Run or did not declare the kind, a credential that does not exist, is of another kind or is not granted to the Run's project, or material not written for the credential) or `error` (the source refused or failed, for good or for now, the material is missing, or the API server could not be read). A request answered `503` because `--max-in-flight` mints were already being served is not counted. Each answer is also one audit line naming the run, node, credential and reason |
| `runnel_broker_mints_dropped_total` | counter | `reason` | mint audits the broker did not send to the run history (`mints` view): `full` (more than 1000 ok mints were waiting for a send, as when the coordinator is down for minutes), `refused_full` (more than 100 refused or failed mints of callers that proved who they are were waiting: they have their own queue, so they never take an ok mint's room) or `failed` (a batch the coordinator did not take: any answer but success, or a send whose outcome is unknown, such as a timeout; a batch whose connection could not even be made is tried 3 times, 10 s apart, first). A dropped batch is never sent again, as the coordinator would keep it twice; each drop is also logged. The mint itself never waits for or fails with the history, and its audit line is in the broker's log either way |
| `runnel_broker_mint_refusals_total` | counter | `reason` | mint requests refused before the broker knew who asks: `bad_request` (a body it could not read) or `unauthenticated` (a token not accepted: unknown, of another audience, of a pod that no longer exists). Anyone who reaches the broker can send these, so they are not kept in the run history and their audit lines are written at most once a second (the next line says how many were not); a steady rate means a misconfigured client or a probe |
| `runnel_spans_dropped_total` | counter | `component` | as for the coordinator, with `component` `runnel-broker`; the broker keeps no spans in the run history, so it stays 0 |

The reasons of `runnel_node_restarts_total`:

| Reason | Meaning |
|---|---|
| `exit` | the program failed, or a replica exited 0 before its node was done |
| `oom` | the container runtime reported the node container `OOMKilled` |
| `deleted` | the pod was deleted, evicted, preempted, lost with its node, or could not be created; a container the kubelet reports as `Unknown` after its node restarted is labelled the same way (it is not counted against `maxRestarts`) |
| `stop` | the shim was told to stop (exit 91) |
| `replace` | a replica ended to be replaced without counting (exit 92) |
| `start` | a worker failed before it was ready (exit 93); counted against the node |
| `init` | an init container failed |

`oom` is set only when the runtime reports `OOMKilled`. Runtimes do not
always do so for a container killed at its memory limit: on a kind cluster
10 of 14 such kills were reported as reason `Error` with exit code 137,
and counted as `exit`. So read an `exit` restart whose pod ended with exit
code 137 as a possible memory kill. Failure counts are exact either way:
the reason only labels the restart.

## Alerts worth having

No rules are shipped. These are the conditions worth an alert, with a
starting expression; tune the windows to your pipelines. Sum over
coordinator pods first (`sum without (instance, pod)`), since two replicas
may each hold runs of one pipeline.

| Condition | Expression (starting point) | Why |
|---|---|---|
| Lag near the lag limit | `max by (namespace, pipeline, node, port, consumer) (runnel_stream_lag_bytes) > 0.8 * <the edge's lag limit>` | the producer is about to be held back; the default limit is 1 GiB, the edge into a parallel node gets at least that |
| Producer held back | `sum by (namespace, pipeline, node, port, reason) (rate(runnel_stream_backpressure_seconds_total[10m])) > 0.5` | the producer spent more than half the time without credit; `lag` points at a slow consumer, `durability` at a slow store |
| Checkpoint too old | `max by (namespace, pipeline, node) (runnel_node_checkpoint_age_seconds) > <a few checkpoint intervals>` | a `checkpoint` node that stopped checkpointing holds its output back and replays more after a crash |
| Batch failures | `sum by (namespace, pipeline, node) (increase(runnel_batch_failures_total[15m])) > 0` | a batch fails `maxRestarts + 1` times before the run fails; the first failures are the warning |
| A batch that hangs | `max by (namespace, pipeline, node) (runnel_batch_oldest_running_seconds) > <your longest batch>` | with `batchTimeout: 0` a hung batch fails nothing and stops the node's ordered output |
| Store timeouts | `sum by (pod, op) (rate(runnel_store_request_duration_seconds_count{outcome="timeout"}[5m])) > 0` | the store is stalling; sessions are told to retry and runs slow down |
| Store errors | `sum by (pod, op) (rate(runnel_store_request_duration_seconds_count{outcome="error"}[5m])) > 0` | credentials, bucket or network |
| HELLOs refused | `sum by (namespace, pipeline, node) (increase(runnel_node_hello_refused_total[15m])) > 0`, and `increase(runnel_coordinator_hellos_total{outcome="refused"}[15m]) > 0` | a pod was refused for good: a wrong token, a pod outside its run, a protocol error |
| Node restarts | `sum by (namespace, pipeline, node, reason) (increase(runnel_node_restarts_total{counted="true"}[30m])) > 0` | counted failures on the way to `maxRestarts` |
| Replicas short | `runnel_replicas{state="live"} < ignoring(state) runnel_replicas{state="wanted"}` for 10 minutes | pods that cannot be scheduled or keep failing |
| Series overflow | `count by (otel_scope_name, __name__) ({otel_metric_overflow="true"}) > 0` | a namespace reached `--metrics-series-limit` |
| Deletions dropped | `sum by (reason) (increase(runnel_coordinator_deletions_dropped_total[1h])) > 0`, sustained over several hours | the deletion queue is full (more than 1024 jobs waiting), or jobs keep finding their condition gone (the trim gate closed). A few drops after a coordinator start or a rollout are normal and harmless: the next pass finds the objects again. Drops that go on mean deletions do not keep up, and the bucket grows |
| Retention refused | `sum by (pod) (increase(runnel_coordinator_retention_runs_total{result="refused"}[1h])) > 0` | a due run was kept: its Run exists and is not terminal (a forged or mistaken release), or the sweeping coordinator holds the run in memory, or an uncached read showed its Run. The coordinator's log says which run and why (below, "Reading the retention counter") |
| Retention errors | `sum by (pod) (increase(runnel_coordinator_retention_runs_total{result="error"}[1h])) > 0` | an ended object could not be read, a run's objects could not be deleted, or the uncached read of the API server that confirms an absent Run failed; retried every sweep. Persistent errors mean a store problem, a store that refuses deletion, or a coordinator that cannot reach the API server |
| Trim point stuck while bytes flow | `(max by (namespace, pipeline, node, port) (runnel_stream_trimmed_bytes) > 0) and (max by (namespace, pipeline, node, port) (delta(runnel_stream_trimmed_bytes[30m])) == 0) and (sum by (namespace, pipeline, node, port) (rate(runnel_stream_received_bytes_total[30m])) > 0)` | a trimmed stream keeps growing while its trim point stands still: a consumer or the producer has stopped checkpointing, a batch hangs, or the trim gate is closed. See "What stops or delays trimming"; the checkpoint-age and oldest-batch alerts above usually say which. Ordinary streams only: the gauge does not cover a parallel node's records |
| Coordinator memory near its limit | `max by (pod) (process_resident_memory_bytes{job=~".*coordinator.*"}) > 0.9 * <the container's memory limit>` | the coordinator holds more than the memory formula allows ("Coordinator memory"); the collector works hard near the limit, and live memory above it gets the container killed. Adapt the `job` matcher to your scrape configuration |
| Mints refused or failing | `sum by (kind, outcome) (increase(runnel_broker_mints_total{outcome!="ok"}[15m])) > 0` | a node asked the broker for a credential and got none: the broker's audit lines (`credential mint run=… outcome=refused:…` or `error:…`) say which run, node and credential, and why. A program keeps the credential it has until it expires, so a failing source shows here before it shows in runs |
| Runs failed with lost data | `delta(runnel_runs{phase="Failed"}[15m]) > 0`, then read the Run's message | no metric names a loss. A node that meets `lost` (data it needs is gone from the store) exits 89 and fails its run at once, and the Run's message contains `coordinator: lost:` (`coordinator: protocol:` with an older shim); the coordinators' logs hold `answered with a final loss` for it. See "Lost data" |

## Traces

Every span of a run's trace is kept with the run's history in the object
store, under `<prefix>/history/spans/<namespace>/<run UID>/` (one NDJSON
object per batch of spans of a run, written by each replica); an outside
collector is optional. The coordinator always builds its `session` spans
and writes them itself. The operator always builds its `run` and
`node attempt` spans and sends them, as OTLP/HTTP protobuf with its
coordinator token, to the coordinator of `--coordinator-url`
(`POST /v1/history/spans`, which only the operator may call), whose
replica writes them like its own. Each request is bounded by 5 s and is
not retried: a batch that fails is dropped and counted in
`runnel_spans_dropped_total`, and the reconcile loop never waits for it.
A coordinator serves at most 4 such requests at once (`503` past them,
so the batch is dropped and counted on the operator) and refuses
(`413`), before decoding it, a request of more than 4096 spans, 262,144
elements in all (spans, attributes, events, links, entries of nested
lists) or values nested deeper than 8; the spans of a refused request
are dropped and counted on the coordinator. With `--tls` the operator's first sends wait for its
certificate authority to load the CA bundle, a moment after it starts:
a send waits at most 5 s (and never past its own 5 s bound), and fails,
its batch dropped and counted, if the bundle is still not there; no
connection is made without it. A coordinator of an
older build has no such route (404): until it is upgraded, the operator's
spans are dropped and counted.

`OTEL_EXPORTER_OTLP_ENDPOINT`, on the coordinator and the operator, is the
base URL of an OTLP receiver that speaks HTTP (such as an OpenTelemetry
collector on port 4318). When it is set, spans also go to
`<endpoint>/v1/traces` and the same metrics as above to
`<endpoint>/v1/metrics`, every 60 s. OTLP over gRPC is not supported.
`--trace-ratio` (default `1`; both processes) is the fraction of runs
traced, for the history and the endpoint alike, decided by a hash (FNV-1a, 64 bits) of the whole trace id alone,
so both processes sample the same runs and the stated fraction holds for
real Run UIDs. (Release note: builds before this fix sampled no run at a
ratio below 0.5 and every run from 0.75 on.)

A run is one trace:

- the operator's `run` span, from the run's start to its terminal phase,
  emitted once the run is terminal (an endless run's span is never
  emitted). A failed run's span has the status error and the attributes
  `error.type`, the run's failure class as `history.FailureClass` gives it
  for a failed run (`start` for a run that failed at its start, else
  `oom` or `error`, that of its first failed node), and `error.message`,
  the run's message; a cancelled run's span
  has neither and no status;
- under it, the operator's `node attempt` span per pod of a node attempt,
  from the pod's creation to the end of its node container, with the exit
  code, the reason, whether it counted and, for a replica, its slot. A
  failed attempt's span has the status error, `error.type` `oom` when its
  reason is `OOMKilled` and `error` otherwise, and `error.message`, the
  failure's message (else its reason). The
  operator emits it only for a pod it observed: a pod that came and went
  between two of its passes has no attempt span;
- under that, the coordinator's `session` span per accepted HELLO, to the
  end of the connection, with the bytes received and delivered and why it
  ended; batch failures and lapsed leases are events on it. A session span
  keeps at most 128 events, the first 64 and the newest 64, with the
  attribute `events_dropped` counting the rest.

Attempt and session spans carry the `namespace`, `pipeline` and `run`
attributes, so they can be found while the run span is not yet emitted.

After an operator restart or a change of leader, the new process sends
the run span of a terminal Run that completed within the 15 minutes
before it first sees it, and the attempt spans of its pods still there,
once more with the same ids; a backend shows them as duplicates. A Run
that completed longer ago gets no span from the new process: if the
previous one did not send its spans (it stopped within 15 minutes of the
end, or its sends failed), that run keeps none. The attempts whose pods
vanished while no operator was running have no span.

**Finding the trace of a Run.** The trace id is the Run's UID with the
dashes removed (a UUID is 16 bytes, as a trace id is):

```sh
kubectl -n team-a get run my-run -o jsonpath='{.metadata.uid}' | tr -d -
# 072653e4-8ada-4ab8-8177-4e81a8ce3183 → 072653e48ada4ab881774e81a8ce3183
```

Search for that trace id in your tracing backend. The run span's id is the
FNV-1a 64-bit hash of the UID string, and a node attempt's that of the UID,
node, slot (`-1` for a node that is not parallel) and attempt joined by a
zero byte (`internal/tracing`), so nothing is stored to find them.

**When the endpoint is unreachable.** Neither the data path nor a scrape
waits for it. The operator, when it shuts down, tries a last push of its
metrics and its spans, both at once, within 5 s, so a stalled metrics push
does not keep the spans from going out. The coordinator, once it has
stopped serving, has one bound of 5 s for all of it: it hands its ended
spans to the history and the endpoint at once within the first 1.5 s (so a
stalled endpoint cannot use up the history's time), writes the history's
spans still buffered by 3 s, before it closes the object store, and tries
a last push of its metrics in the rest (at least 2 s). A span that ends
after the history's span writer is closed is dropped and counted in
`runnel_spans_dropped_total`. The
OpenTelemetry library's default error handler logs each failed export to
the process's stderr (`internal/telemetry` sets no handler of its own): read
from the code, that is about one line per minute per process for the metric
push, plus one per span batch that fails (a batch is sent every 5 s while
spans are produced, sooner when 512 are waiting). There is no rate limit
beyond that.
Unset the variable rather than point it at nothing.

## The object store client

Every call to the object store is bounded inside the coordinator:

| Bound | Value | Set by |
|---|---|---|
| one attempt of a call, body included | 30 s | `--store-timeout` |
| a whole call, retries included (a listing: each page) | twice `--store-timeout` (60 s) | follows `--store-timeout` |
| TCP connect | 5 s | fixed |
| TLS handshake | 10 s | fixed |
| response headers | 15 s | fixed |

A listing is fetched page by page (S3: up to 1000 keys a page), and the
bound applies to each page, not to the listing as a whole: a listing of
many pages can take longer than 60 s while every page is answered in time.
A call that runs out of time is an error that callers retry; it is counted
with `outcome="timeout"`. All the store work a HELLO does under a node's
lock (opening a stream, reading the newest checkpoint, completing a seal,
loading a parallel node) is bounded by twice `--store-timeout`, and
loading a parallel node (listing all its batch records and opening its
output ports) by a fixed 30 s within that, which `--store-timeout` does
not raise: while the
store stalls, a HELLO is answered with a temporary error within that bound,
the shim reconnects, and the run goes on once the store answers. A node
recovers by itself also when its pod was replaced during the outage: the
next HELLO of the node, of a new attempt or of a reconnecting one, first
settles an epoch start that the outage left unconfirmed (of its own
attempt or an earlier one), then reads the stream from the store again,
and only then starts or resumes its own epoch from what the store holds.
The unconfirmed start is kept when the store shows that it happened, and
dropped otherwise (the store records another start or a seal in its
place, or nothing); then the attempt starts or resumes from what the
store holds, or is refused if the store holds a higher epoch. The same
bound, twice `--store-timeout`, also covers a whole listing in two
places: within a HELLO (listing checkpoints; loading a parallel node has
its 30 s, above) and in a parallel node's refresh. A parallel node whose
records outgrow that 30 s cannot be loaded at all ("Known limits"). When the operator's report of a pod's death
reads that pod's failure records, it reads them by key (no listing), all
of them under one such bound. Elsewhere, for example when the
parts of losing executions are deleted or the read API lists a run's
objects, only each page is bounded. Raise
`--store-timeout` only for a store that is slow but works; a store that
does not answer is not helped by waiting longer.

`--batch-refresh` (default `15s`; `0` never) re-reads a parallel node's
batch records from the store when the node has committed nothing in this
coordinator for that long and is not done. After two coordinators both
held a run (during a membership change), this is how the one that kept
the run learns what the other committed.

### What the store must support

What the coordinator relies on, and what breaks without it (the
assumptions are written down at the `Store` interface,
`internal/objstore/store.go`):

- **Conditional create** (`If-None-Match: *`): every write is a create
  that fails when the key exists. The coordinator checks it at start-up
  and refuses to start without it.
- **Listing after a key** (S3 `ListObjectsV2` with `StartAfter`), paged,
  and **listing one level deep** (a delimiter): a parallel node's refresh
  reads only what is new, and the retention sweeps enumerate the
  namespaces and the run directories under the prefix one level at a time.
- **A listing never omits a key that exists when it is taken**, and shows
  every key written before it began (strong list-after-write consistency,
  as S3 gives and MinIO claims). Every deletion rule rests on this: old
  checkpoints, dead segments and consumed input are each decided from a
  listing of checkpoints, attempt records, epoch and trim markers or batch
  records, and a decision taken from a listing that missed an existing key
  could delete what a live run still needs. A store without strong listing
  consistency is not supported. A listing that shows a key twice is
  tolerated (the client drops the repeat; the local MinIO was seen to
  repeat a key in one response while keys around it were created and
  deleted).
- **Deletion that frees space: bucket versioning off.** Every deletion
  is by key only (`DeleteObject`, or `DeleteObjects` naming keys without a
  version id). On a bucket with versioning enabled, S3 and MinIO then only
  write a delete marker and keep every byte as a noncurrent version:
  retention, trimming, dead-epoch deletion and checkpoint cleanup all
  report success, the deletion counters move and listings shrink, while
  the bucket's stored bytes grow without bound. Use a bucket with
  versioning never enabled, or suspended with no noncurrent versions
  kept, or a lifecycle rule that expires noncurrent versions and expired
  delete markers. How to see it: the bucket's size as the store reports
  it (noncurrent versions included) keeps growing while
  `runnel_coordinator_deleted_bytes_total` grows and the streams' kept
  length (`runnel_stream_stored_bytes` minus `runnel_stream_trimmed_bytes`)
  stays flat.
- **Batch deletion** (S3 `DeleteObjects`, up to 1000 keys a request) is
  optional. A store that answers it with the error code `NotImplemented`
  makes the client switch, for good, to one `DELETE` per key, each bounded
  on its own and counted as `op="delete"`; the coordinator logs the
  switch once (`object store: the bucket does not implement DeleteObjects
  (…): deleting keys one by one from now on`). Each paced request of up
  to 1000 keys then becomes that many `DELETE`s, one after another, behind
  the one paced slot, so a large job (a retention deletion of a run with
  many objects) can hold the trims and cleanups of every run of that
  coordinator for minutes (about 100,000 keys at 20 ms each: half an
  hour). And a key the store refuses (object lock, a per-key denial)
  ends the job there: the keys after it in that job are not deleted, and
  since the next pass lists them in the same order it stops at the same
  key, whereas a batch request would have deleted the others. A store
  that refuses batch
  deletion any other way (another code, an access denial on the
  `POST ?delete` request) does not switch: every batch deletion fails, the
  symptom is a steady
  `runnel_store_request_duration_seconds_count{op="delete_many",outcome="error"}`
  with the store's code in the coordinator's log, and nothing is deleted.
- **No key used as a directory of another** (`x` and `x/…`): MinIO hides
  the second from listings, so a deletion driven by a listing would leave
  it behind. Runnel's own layout never does this.

On Google Cloud Storage (`--gcs-bucket`), versioning and soft delete must
both be off; `deploy/README.md`, "Google Cloud Storage", says how to set up
the bucket, Workload Identity and the overlay.

**The dev MinIO.** `runnel install --dev-minio` runs one MinIO in
`runnel-system` for trying Runnel out, and its data goes with its pod. With
`--dev-minio-persistent` too, the data is on the PersistentVolumeClaim
`runnel-minio-data` (10Gi, the cluster's default storage class) and outlives
the pod. Give the flag on every `runnel install`: one without it puts MinIO
back on an empty volume and leaves the claim, which the flag picks up again
later. Turning it on for an existing install starts from an empty bucket.
It is still one unreplicated MinIO with public credentials, not a store for
data you cannot lose.

## Retention and trimming

The coordinators are the only processes that delete from the store (they
alone hold its credentials). Everything a coordinator deletes goes through
one paced queue per process: at most 100 delete requests per second, each
a batch deletion of up to 1000 keys (or single deletes, as above). At most
1024 jobs wait in the queue; a job beyond that is dropped and counted in
`runnel_coordinator_deletions_dropped_total`. A queued job can carry a
condition (the trim gate, below; for retention, that the run is not held
in this coordinator's memory), checked immediately before each of its
requests; a job whose condition no longer holds is dropped and counted the
same way, and one already inside a batch request when its condition fails
still completes that request. The queue is not drained at shutdown.
Nothing is lost by a dropped job: every deletion is decided again from the
store by the next pass that looks.

### What is deleted, when and by whom

| What | When | Decided by | `reason` |
|---|---|---|---|
| parts of a batch execution that lost to another (parallel nodes) | after the commit, and when a coordinator loads the node | the run's owner | `loser` |
| segments of a dead epoch: a segment that a newer epoch's start cut off entirely, of an epoch below the newest | when the owner opens a stream, and after each epoch start has become durable | the owner, from one fresh listing of the stream | `epoch` |
| old checkpoints of a `checkpoint`-mode node | every `--trim-interval`, for each node that stored a checkpoint in this coordinator since its last look | the owner, while its trim gate is open | `checkpoint` |
| consumed input: the start of an ordinary stream, and the records of a parallel node's released batches | every `--trim-interval`, for runs whose pipeline sets `retention.trimConsumed: true` | the owner, while its trim gate is open | `trim` |
| every object of a run, then its `ended` object | at the first fast sweep after the run is due | the coordinator that sweeps the run's namespace | `retention` |
| a queue item's record (the item, its history, its index entries), once `keepFinished` has passed since it finished or was dropped | at the next queue sweep (`--queue-sweep`), 5 s or more after its time | the coordinator that sweeps the queue's namespace | none: deleted one by one, outside the paced queue (`op="delete"`) |
| every object of a queue whose `Queue` is gone | at a queue sweep that repairs the index (every sixth), when an earlier such sweep at least the sweep interval (and at least a minute) before also found the Queue absent and an uncached read of the API server confirms it: one to two hours after the deletion with the default `--queue-sweep` (on a kind cluster with `--queue-sweep=10s`, 1 min 52 s) | the coordinator that sweeps the queue's namespace | `queue` |
| a queue's finished Run objects | `keepRuns` (24 h) after the Run's completion, once its ending is recorded; a deleted Queue's Runs at once | the operator (the queue dispatcher), not the coordinator | not counted (Kubernetes objects) |

The `reason` is the label of `runnel_coordinator_deleted_objects_total` and
`runnel_coordinator_deleted_bytes_total`.

**Dead segments** are decided only from a listing whose view builds; none
is deleted while the stream has an epoch start not yet confirmed, or while
this coordinator's view of it is fenced (another coordinator owns the
run), superseded or lost. A segment that is partly valid stays whole, and
the newest epoch is never touched. Dead-segment deletion does not wait for
the trim gate.

**Old checkpoints.** Each attempt of a `checkpoint`-mode node is recorded
in the store, `nodes/<node>/attempts/<attempt>`, at every HELLO of the node
(a reconnect included), before its checkpoints are listed; recovery then
chooses the greatest valid checkpoint by attempt, then sequence number, so
a late write of a dead attempt never outranks a checkpoint of a newer one.
Cleanup keeps the checkpoint recovery would choose, every checkpoint that
orders above it, the 16 directly below it, and always the one with the
highest sequence number. It decides nothing unless the choice is a
checkpoint of the node's newest recorded attempt, and nothing while the
trim gate is closed, while a HELLO of the node runs in this coordinator,
or while one of the node's streams has an epoch start not yet confirmed or
is fenced, superseded or lost. Between two passes a node holds one
checkpoint more than that (17 below the choice were seen on the test
cluster: one stored after the last pass). The read API's checkpoint list
is short for that reason.

**The trim gate.** Checkpoint cleanup and trimming rely on every
coordinator that may serve a run recording attempts; a coordinator of an
earlier version does not. Each coordinator announces the capability `trim`
in its membership Lease, and a coordinator's gate is open only once every
member it sees has announced it without interruption for the settle period
(`--trim-settle`; by default the larger of 2 minutes and the Lease duration plus
30 s plus twice `--store-timeout`, which is 2 minutes with the shipped
values). A coordinator that has just started begins with its gate closed,
so the runs it holds, those handed over to it included, are not cleaned up
or trimmed for the settle period; the gates of coordinators already
running stay open when another member of this version joins or leaves.
While any member lacks the capability (a coordinator of an earlier version
during a rollout or a rollback), every gate is closed, and each opens again
a settle period after the last such member has left its view. A view this
coordinator cannot refresh closes its gate too: with `--kube`, once its
last successful list of the membership Leases is one `--lease-duration`
old (it cannot reach the API server), the gate is closed, and its settle
period starts again when a fresh list shows every member with the
capability; a view frozen by an outage would otherwise never show a
coordinator of the previous version started meanwhile. (A membership from
`--members-file` has no such age.) The gate is
asked before each pass, again before a decision is queued, by the queued
job before each request and, for a trim, immediately before the trim
marker is written. No metric shows the gate; `runnel_coordinator_members`
and the coordinators' start times do. `--trim-settle` below its default is
accepted with a warning at start; it is safe only where every coordinator
is known to be of this version (a test cluster).

### A run's retention

```yaml
# Pipeline
spec:
  retention:
    afterEnd: 168h        # unset: kept; 0 deletes at the next sweep
    trimConsumed: false   # see "Trimming consumed input"
    recordBytes: 256Mi    # with trimConsumed: the head of each port kept
```

`afterEnd` is a Go duration, not negative (checked by the CRD). The block
is frozen into the Run with the rest of the pipeline spec.

**Kept by default.** A run whose frozen spec sets no `afterEnd` keeps its
data in the bucket: no `status.retention.deleteAfter` is recorded, the
release says the run is kept, and no sweep deletes it. Retention policies
that delete from the bucket come later. So do the runs that ended before
this version: their `ended` objects cannot say whether their spec set
`afterEnd` (they carry no `explicit`), so they are kept too, whatever due
time they hold, and the first fast sweep that reads one files it again
under the kept hour (below). Only a run whose spec sets `afterEnd` is
deleted, as described here.

1. **The release.** Once a run's terminal phase is stored, the operator
   decides, when the frozen spec sets `afterEnd`, when its data is due, `status.retention.deleteAfter`: the later
   of `status.completionTime` and the operator's first release attempt,
   plus `afterEnd`, rounded up to the second. It writes that to the Run
   **before** its first release call and names the recorded time in every
   release, so a failed call, retried later or after an operator restart,
   names the same time; a Run can therefore show `deleteAfter` while
   `status.coordinatorReleased` is still false (no coordinator took the
   release yet). A `deleteAfter` already in status (an earlier attempt's,
   or one a person wrote) is never replaced. A run released seconds after
   it ended is due `afterEnd` after its completion, give or take those
   seconds; a run released long after it ended (its namespace was not
   enrolled, or had no access, for days) is kept `afterEnd` from that
   release instead of being due at once. `afterEnd: 0` means at the
   release. The operator then releases the run at the coordinator (the
   call that sets `status.coordinatorReleased`), naming that time. The
   coordinator drops the run from memory, closing its sessions, and then
   creates the run's `ended` object,
   `<prefix>/<namespace>/ended/<YYYYMMDDTHH>/<run-uid>`, whose body holds
   the Run's name, its phase, when it ended, the exact due time and
   `"explicit": true`; the hour in the key is the due time rounded down,
   in UTC. A kept run (no `afterEnd`) is released without a due time and
   its `ended` object is filed under the kept hour, `99991231T23`, which no
   sweep reaches: kept runs cost the sweeps nothing. A release that
   does not name a terminal phase is refused. The operator repeats a
   failed release until a coordinator takes it, then records
   `status.coordinatorReleased`. The `ended` object's `endedAt` is the
   completion time.
2. **Ended runs stay ended.** A HELLO of a pod of a run in a terminal
   phase is refused for good (`ERROR{auth}`, "the run has ended": exit
   89), by every coordinator, before the run is loaded or anything is
   written.
3. **The fast sweep** (`--retention-sweep`, every 10 minutes). Each
   namespace is swept by one coordinator, the one the namespace's name
   hashes to in the membership (during a membership change two may sweep
   it; every step is idempotent). The sweep reads the `ended` objects filed
   under the hours up to the current one, in key order, so it costs what
   the runs due within the hour cost, not what the retained runs cost. A
   run's due time is the Run's own `status.retention.deleteAfter` when a
   terminal Run with that UID records one (the operator's record wins over
   the store's), otherwise (no Run) the exact time in the object's body.
   An object without `"explicit": true` (written before this version, or
   unreadable) is **kept**: filed again under the kept hour, the same
   bytes, written there before the old key is deleted. A terminal Run that
   records no `deleteAfter` is **kept** too (the operator records one only
   for a spec with `afterEnd`; a person may also remove it to keep a run):
   counted and logged at each sweep, and deleted at its time if the Run
   records one later, or once the Run is gone. The Run is
   looked up by the UID in the key, never by a name from the store; a run's
   data is keyed by its Run's UID, and Kubernetes never reuses a UID, so a
   Run created again under the same name is another run with other data,
   never the one being swept. A due
   run is then:
   - **refused**, if its Run exists and is not in a terminal phase (a
     forged or mistaken release), or if this coordinator holds the run in
     memory (checked again before every delete request);
   - **deleted**, if its Run is terminal: everything under
     `runs/<run-uid>/`, page by page, and the `ended` object last, so an
     interrupted deletion is resumed by the next sweep;
   - if its Run does not exist, **deleted** only when this coordinator
     found it absent and due on an earlier fast pass too, at least the
     sweep interval (and at least 1 minute) before, and an uncached read
     of the API server (the namespace's Runs listed and matched by UID)
     confirms that no Run of that UID exists. A failed read deletes
     nothing; a Run the read shows is refused. This memory is the
     process's: a restart only delays.

   Once a run's objects are gone the read API answers `404` for it, as for
   an unknown run.
4. **The slow sweep** (`--retention-adopt`, every 24 hours) files run
   directories that have no `ended` object: a run whose Run is terminal and
   whose spec sets `afterEnd` is filed due at its recorded `deleteAfter`
   (or `--retention-default`, 7 days, from now if it records none); a
   terminal Run whose spec does not is filed as kept; a run whose Run is
   absent on two passes of this coordinator at least `--retention-adopt`
   apart is filed as kept: the run history is always on, so that run has
   history records (a Run deleted while it ran gets a final `cancelled`
   record), and its data stays with them. It never files a run held in this
   coordinator's memory or one whose Run exists and is not terminal, and a
   pass with a failed listing or Run lookup files nothing. Filing deletes
   nothing: the fast sweep decides again at the due time.

**Whose clock decides.** The operator computes `deleteAfter` and the
sweeping coordinator compares it with its own clock, so a coordinator
whose clock runs ahead deletes a finished run's data early by that much.
Keep the nodes' clocks synchronised.

**A Run deleted while it was running** is released without an `ended`
object; the slow sweep finds its data and, after two passes
`--retention-adopt` apart (24 to 48 hours after the deletion with the
shipped value), files it as kept: its history (the final `cancelled`
record and the logs so far) refers to it. The sweeps skip runs held in
their own process's memory, so when the namespace's sweeper also holds the
run that waits until it evicts the run, `--idle-evict` (10 minutes) after
its last session ended. Pods of a Run deleted with `--cascade=orphan`, or
kept by a finalizer, are refused at their next HELLO (their Run is gone).

**Late writes.** A coordinator with an old view may write under a run's
directory after the fast sweep deleted the run. While the Run exists (it
is deleted 24 hours after its end) the slow sweep files those objects due
and a later fast sweep deletes them; once the Run is gone they are kept,
like any orphan.

**A run whose release never arrived.** The operator repeats a failed
release until a coordinator takes it, so only an outage of the operator
and of every coordinator across a run's end leaves a terminal run
unreported. The slow sweep then files it: kept when its spec sets no
`afterEnd`; otherwise due at the Run's `deleteAfter` (which the operator
wrote before its first try, so a Run whose every release failed has one)
or, without one, `--retention-default` after it was found. A release that
arrives later names the same recorded `deleteAfter` and writes an `ended`
object for it, deleted at its due time.

**Reading the retention counter.**
`runnel_coordinator_retention_runs_total` counts, on the coordinator that
sweeps the namespace, runs `deleted`, `refused`, `adopted` (filed by the
slow sweep, due or kept), `kept` (an `ended` object without `explicit`
filed again under the kept hour, or an explicit one whose terminal Run
records no `deleteAfter`, logged as `retention: keeping run
<namespace>/<uid>: <why>`) and `error`. Every refusal is also logged, at each sweep, as
`retention: not deleting run <namespace>/<uid>: <why>`, where `<why>` is
"its Run is not in a terminal phase (a forged or mistaken release)", "this
coordinator holds the run in memory", or "an uncached read of the API
server shows its Run (the cache lags)". The first deserves a look: someone
released a live run. The second ends once the run is evicted from memory.
An `error` is logged with its cause and retried at the next sweep.

### Trimming consumed input

Only for runs whose pipeline sets `retention.trimConsumed: true`. A
trimmed stream keeps, roughly, the edge's lag limit plus one checkpoint
interval of data instead of everything; the pipeline must be shaped for it
(`docs/guide/large-data.md`).

**Which streams.** A stream is trimmed only when its producer is in
`checkpoint` or `atomic` mode or is a parallel node, it has at least one
consumer, and every consumer is in `checkpoint` mode or is a parallel node
with outputs.

**Up to where.** Every `--trim-interval` the run's owner decides, from
fresh listings of the store and never from its memory:

- each consumer's safe offset: for a `checkpoint` consumer, the input
  offset (`in`) of the newest checkpoint stored by its newest recorded
  attempt; for a parallel consumer, one byte before the input offset of
  its first batch that is not released (read with the node's trim markers
  listed after its release records and its newest cut);
- the producer's bound: for a `checkpoint` producer, the output offset
  (`out`, on that port) of the newest checkpoint stored by its newest
  recorded attempt; for an `atomic` producer, nothing before its seal and
  its sealed length after;
- the trim point is the smallest of these, rounded down to a segment
  start. It does not move while any consumer's newest attempt, or the
  producer's, has stored no checkpoint.

The producer's bound keeps a second coordinator that resumes the producer
from an older checkpoint (two coordinators that both believe they own the
run, for a moment during a membership change) from starting an epoch below
the trim point. For a sealed `checkpoint`-mode stream the bound is still
the producer's last checkpoint, so the bytes after it stay until the run's
retention deletes them; a consumer that has finished holds the trim point
at its last checkpoint the same way.

**How.** The owner first writes a trim marker,
`…/ports/<port>/trim/<offset>`, whose body holds the checksum of every byte
below the offset and the highest epoch of the stream when the trim was
decided, and only then queues the segments below the offset and the older
markers for deletion. A stream is read from its highest marker on,
whatever lies below it, so a crash in the middle of a trim leaves nothing
ambiguous, and `sealed.json` keeps its meaning (length and checksum of the
whole stream). A parallel node's records are trimmed the same way: a
marker `batches/trim/<in-start>` names the first batch kept and, per
output port, where its output then begins and the checksum before it;
then the cut, commit, release, part and failure objects of the batches
before it are deleted. The newest released batch of a parallel node is
never trimmed. While trimming, a parallel node costs one more listing per
cut, per commit and per load.

**The head of every port is kept.** `retention.recordBytes` (default
`256Mi`; `0` keeps nothing) is how much of the start of each output port
trimming leaves in the store, as the run's recorded data: the trim marker
moves as before (readers and recovery begin at it), but a segment that
starts below `recordBytes` is never deleted, and of a parallel node's
batches before the marker, the release records and parts of those whose
output on a port starts below `recordBytes` stay (their cuts, commits and
failure records go). A segment or batch that starts below the limit is
kept whole, so a port keeps up to one segment or batch more than
`recordBytes`. A negative or fractional value is refused when the
pipeline is validated.

**How to see it.**

- `status.nodes[].ports[].trimmed` of the Run: the offset below which the
  port's output was trimmed (absent or 0: untrimmed), for ordinary and
  parallel nodes alike.
- `runnel_stream_trimmed_bytes{port}`: the trim point of ordinary streams.
- The read API: `/streams` shows each stream's `trimmed`, a parallel
  node's ports included; a read below it is answered `410 Gone` with
  `{"trimmed": <offset>}` in the body.
- `runnel_coordinator_deleted_objects_total{reason="trim"}` and its bytes.

### What stops or delays trimming

| Cause | What you see |
|---|---|
| a `checkpoint` consumer, or the `checkpoint` producer, whose newest attempt has not checkpointed yet (a new attempt), or that never checkpoints | `runnel_node_checkpoint_age_seconds` of that node grows; for a consumer, `runnel_stream_lag_bytes` too |
| a batch of a parallel consumer that never finishes (with `batchTimeout: 0`, a hang): batches are released in input order, so the first unreleased one holds the trim point | `runnel_batch_oldest_running_seconds` |
| after a hand-over of the run to another coordinator, a parallel consumer's input waits, beyond the settle period, up to `--batch-lease-grace` (30 s) for a batch still leased by a replica of the old owner | the trim point moves again once that batch is released |
| a coordinator started, or the run was handed over to one that has: the new owner's trim gate is closed for the settle period (2 minutes by default) | no metric; the coordinator pod's start time |
| a coordinator of an earlier version is a member (a rollout, a rollback): every gate is closed | no metric; the coordinators' images |
| the owner cannot list the membership Leases (with `--kube`, an API server outage) for one `--lease-duration`: its gate is closed until a fresh list, then for the settle period | no metric; the coordinator's log line `membership not renewed; keeping the last view` (and `membership renewed again` when it ends) |
| an `atomic` producer that has not sealed | nothing is trimmed before its seal |
| a HELLO of the producer or of a consumer during the decision; a stream with an epoch start or a seal not yet confirmed | transient: the next pass decides |
| `--trim-interval=0` | nothing is trimmed and no checkpoint is cleaned up |

### What is never trimmed and why

- **Output that no node consumes**: it is the run's result, kept for the
  run's retention.
- **The first `retention.recordBytes` of every output port** (256 MiB by
  default): the run's recorded data (above).
- **The output of a `replay` producer**: a replacement regenerates it from
  offset 0 and verifies it against the stored stream.
- **A stream with any `replay` or `atomic` consumer**: that consumer's
  replacement reads its input from offset 0.
- **The input of a parallel node without outputs**: its released batches
  leave no release records, so the store cannot show which of its input is
  consumed.
- **Every record of a parallel node one of whose ports has no consumer**:
  that port's output is a result.
- **What follows the last checkpoint**: the output of a `checkpoint`
  producer after its last checkpoint and the input of a `checkpoint`
  consumer after its last checkpoint, also once the stream is sealed or
  the consumer has finished, until the run's retention; and so, for a node
  that never checkpoints, everything it writes or reads.
- **Anything of a pipeline without `retention.trimConsumed: true`**, and
  anything of a run while its owner's trim gate is closed.

### Lost data

A node whose data is gone from the store is never served a gap and is not
retried for ever (a stream that merely does not build is another matter:
it is retried, see "Known limits"). Only a defect, objects changed by hand
or one of the known limits below can cause a loss:

- a reader that meets a deleted segment lists the stream: if a newer epoch
  cuts the segment off, its coordinator's view was stale and is fenced
  (the run is loaded again from the store); otherwise the data is lost.
  The same order holds below the trim point: a reader on a stale
  coordinator, below a trim the run's real owner made, is fenced first
  (its session is told the coordinator no longer owns the run, and the
  shim retries), not answered a loss, and no loss is logged for it;
- a stream in which an epoch above a trim marker's recorded epoch starts
  below that marker is contradicted, a loss (every other reason a stream
  does not build stays a retryable error);
- a consumer whose input would start below the trim point, a producer
  whose epoch would start below it, and a parallel batch whose input lies
  below it although the batch is not released, are losses.

The session gets the final error `lost` (`protocol`, with the same text,
for a shim older than this version), the shim exits 89, and the run fails
at once. The node's message in `Run.status` contains `exit 89 (fatal:
authentication or protocol error, a command that cannot start, or data the
node needs is gone from the store): ` followed by the shim's reason, cut
to 1024 bytes at a UTF-8 boundary, beginning `coordinator: lost:`. The
reason puts its facts first, so the cut keeps them: for example `offset X
is below Y, where the stream now begins: …`, `epoch E starts at A, below
the trim marker at M, which was written when the highest epoch was K: …`,
or `input start X is below trim point Y of <node>/<port>: those bytes are
deleted`, followed by the stream's name and the error's prefixes.

**Where a loss is logged.** The coordinator writes exactly one line for
every session it answers with a loss, whichever way the loss reached the
pod, and every such line holds the phrase `answered with a final loss`:

| How the loss reached the pod | The line holds |
|---|---|
| the answer to its HELLO: its input would start below the trim point, its epoch would start below it, or a stream it writes or reads is contradicted when the HELLO opens or reads it | `HELLO answered with a final loss` |
| later in its session: a consumer's delivery meets a deleted segment, the trim point or a contradiction, whether it was reading or waiting for credit; a producer's stream becomes contradicted (found by any pass that reads the stream); a parallel replica's batch input lies below the trim point although the batch is not released | `session answered with a final loss` |

Each line names the run (`<namespace>/<uid> (<Run name>)`), the node, the
attempt, the stream (`<node>/<port>`; when the site of the loss did not
name it, every stream of the node that this coordinator holds as lost,
joined by commas; `unknown` when no stream could be named) and the whole
message, with the kind the shim was sent (`lost`, or
`protocol` for an older shim). Grep the coordinators' logs for
`answered with a final loss`. The node pod's log has the same message
(the shim's `coordinator: lost: …` line) while the pod exists. One line per
session bounds them: a loss is final, the node's pod exits 89 and its run
fails, so a run logs at most one line for each of its pods that met the
loss before the run was stopped (each replica of a parallel node is a pod
of its own).

There is nothing to recover: keep the store's listing of the node
(`<prefix>/<namespace>/runs/<run-uid>/nodes/<node>/`) and report it. The
read API answers `500` for a contradicted stream, and the run's `/streams`
list fails with it.

### The flags of deletion, the cache and memory

All are coordinator flags; `deploy/base` sets each one explicitly except
`--trim-settle` and `--idle-evict`.

| Flag | Default | Meaning |
|---|---|---|
| `--trim-interval` | `1m` | how often a run's old checkpoints are cleaned up and, with `retention.trimConsumed`, its consumed input trimmed; `0` never does either |
| `--trim-settle` | `0`: the computed default | how long every member must have announced this version before cleanup and trimming; the default is the larger of `2m` and the Lease duration + `30s` + twice `--store-timeout`. A lower value is logged at start as safe only where every coordinator is known to be of this version |
| `--retention-sweep` | `10m` | how often the fast sweep deletes the runs that are due, in the namespaces this coordinator sweeps; `0` never does |
| `--retention-adopt` | `24h` | how often the slow sweep files run directories that nobody reported as ended, and how far apart its two passes that find a Run absent must be; `0` never does |
| `--retention-default` | `168h` | how long after it was filed a run is kept when its Run is terminal, its spec sets `retention.afterEnd` and it records no `deleteAfter` (every other unreported run is kept); positive |
| `--idle-evict` | `10m` | how long a run with no live session stays in memory; `0` never evicts. The sweeps skip runs held in their own memory |
| `--segment-cache-bytes` | `256Mi` | the byte budget of the process's one cache of segments and of parallel nodes' parts and release records; `0` keeps nothing, and concurrent reads of one object still share one fetch |
| `--memory-limit` | `0`: none | the memory the process may use, as a quantity; the Go collector is held to 90 % of it unless `GOMEMLIMIT` is set, and the runs held at once to "The memory budget". `deploy/base` passes the container's limit |

## Ended Runs and the history finalizer

Every Run carries the finalizer `runnel.stream/history`, put there by the
operator's first pass over it. It holds the Run's deletion, by whoever
(the cleanup below, a Queue's `keepRuns`, `kubectl delete`, the deletion
of its namespace), until the Run's final record is in the run history
(`status.history.finalRecorded`). A Run deleted before it ended gets a
final record of its own, phase `cancelled`, message `deleted`, and is
dropped from the coordinator's memory. A coordinator or bucket that keeps
refusing the final record holds the Run for 10 minutes from the first
failure after its deletion began, and never longer than 10 minutes from
the deletion itself (`metadata.deletionTimestamp`, so neither an operator
restart nor a final record still waiting for a busy sender pushes it
further); then the operator drops the finalizer anyway, logs it and
counts it in `runnel_history_lost_total`, so that the removal of an
environment is never held for longer. With the default
(background) deletion, the pods of a Run deleted live go on running while
the finalizer holds it, and go with the Run.

| Flag | Of | Default | Meaning |
|---|---|---|---|
| `--keep-ended-runs` | operator | `24h` | how long after its end a plain Run (one no Queue controls) in an enrolled namespace is deleted, and only once its final record is in the run history; `0` never deletes one; a negative value is refused. A Queue's Runs keep their `keepRuns`, and are deleted only once their final record is stored too |

### The flags of run history

Who may write and read the run history, and where the console finds its
SQL (the layout, the views and the limits are in `docs/guide/history.md`;
the compaction and lookup flags in `deploy/README.md`):

| Flag | Of | Default | Meaning |
|---|---|---|---|
| `--console-user` | coordinator | `system:serviceaccount:runnel-system:runnel-console` | with `--kube`: the only user allowed on the read API's history routes (`/read/v1/history/…`: list, object, logs, samples), and to read the streams of a namespace that no longer exists; it and `--operator-user` are the only users allowed to read a run's progress |
| `--broker-user` | coordinator | `system:serviceaccount:runnel-system:runnel-broker` | with `--kube`: the only user allowed to post credential mint audits (`POST /v1/history/mints`) |
| `--query-url` | console | `http://127.0.0.1:8091` | the sidecar `runnel-query` (`http://host:port`, the pod's loopback), which answers the runs list, run lookups, `run-stats` and SQL |

Run records come from the operator alone, as the coordinator's
`--operator-user`. Change `--console-user` or `--broker-user` only
together with the service account the console or the broker runs as.

## Queues

A `Queue` (`docs/guide/queues.md`) is served by both processes, joined by
the coordinator's API; neither holds a queue's state in memory as truth.

### Who does what for queues

- **The coordinator** keeps each queue's items in the object store, under
  `<prefix>/<namespace>/queues/<queue-uid>/`, and serves the queue API
  for people and programs (`/queue/v1/…` on its API port 8045) and the
  dispatcher's routes for the operator (lease, finish, the attempts in
  flight, the counts). Any replica answers any queue request: queues have
  no owner. It reads Queues (a cache of every namespace) to learn a
  queue's UID; a queue that is being deleted is answered as absent. It
  sweeps the queue storage of the namespaces it sweeps for retention
  (the replica a namespace's name hashes to): it deletes the record of
  finished items whose `keepFinished` has passed, repairs the index, and
  deletes the storage of Queues that are gone.
- **The operator** runs the dispatcher, a controller of Queues (only the
  elected leader dispatches). For each Queue with a free slot it leases due
  items from the coordinator, creates one Run per leased attempt (with the
  finalizer `runnel.stream/queue-dispatch`), reports each ended Run with what
  follows from the queue's settings, cancels runs past `itemTimeout`,
  deletes finished Runs after `keepRuns` once their final run record is
  stored, writes `Queue.status` and the
  condition `Ready`. Before it creates a Run it waits until no pod of an
  earlier attempt of the item is alive (pods more than 30 s past their
  deletion time do not count).

### The flags of queues

| Flag | Of | Default | Meaning |
|---|---|---|---|
| `--queue-sweep` | coordinator | `10m` | how often the queue storage of the namespaces this replica sweeps is swept: every pass deletes the records whose time has come and removes the markers of finished cleanups; every sixth pass, the first included, also repairs the index and deletes the storage of Queues that are gone; `0` never sweeps. The first pass comes one interval after the start |
| `--queue-requests` | coordinator | `32` | the most requests of the queue API doing store work at once in this replica; more are answered `503` with `Retry-After: 1` and counted in `runnel_queue_refused_total`; at least 1 |
| `--queue-requests-namespace` | coordinator | `8` | the same, for one namespace; at least 1 |
| `--queue-poll` | operator | `2s` | how often a Queue with a free slot is asked for work, one second longer per 100 Queues the dispatcher knows, at most a minute; at least `100ms`. It is the delay between a push and its run |
| `--queue-concurrency` | operator | `4` | how many Queues are dispatched at once; at least 1 |

The three coordinator flags need `--kube` (without it the coordinator
serves no queue). `deploy/base` sets none of the five; `runnel install
--worker-node-selector` sets `--queue-requests=8` on the base coordinator, and
only there ("Sizing queues" below says why).

**When to change them.** Lower `--queue-poll` when the delay from push to
run matters and the queues are few; each poll of a queue with a free slot
is one lease call, which lists the queue's `running/` and `ready/`
directories in the store. Raise `--queue-concurrency` when there are many
busy queues and their starts queue up behind each other; each concurrent
dispatch starts its items one after another. Raise `--queue-requests` only
with memory to spare (below). Lower `--queue-sweep` to have records
deleted, and the `busy` window after an expiry ended, sooner, at the cost
of listings of every queue's index directories per pass.

**The gap of an expiry follows `--store-timeout`.** Deleting an expired
item's record ends with a marker that keeps a new item of the same key
from being acted on (a push of it answers `busy`) until at least one gap
after a sweep saw the old item gone. The gap is the larger of 2 minutes
and four times `--store-timeout` plus 30 s: 2.5 minutes with the default
30 s, 4.5 minutes with 60 s. Every round of work on one item writes
nothing after half the gap, so whatever an old round sends lands before
the marker goes. With the default sweep interval, the `busy` window of a
key is roughly 10 to 20 minutes (the queues guide, "Known limits").

### Reading the queue metrics

The rows are in "Metrics reference" above. Labels `namespace` and `queue`.

| Question | Look at |
|---|---|
| Is a queue stuck? | `max without (instance, pod) (runnel_queue_items{state="waiting"}) > 0` while `sum by (namespace, queue) (increase(runnel_operator_queue_runs_created_total[15m])) == 0` and `max without (instance, pod) (runnel_queue_items{state="running"}) == 0`; then the Queue's `Ready` condition says why (`kubectl get mq -o yaml`). `runnel_operator_coordinator_requests_total{call="queue_lease"}` by `outcome` tells a coordinator that does not answer from one that answers |
| Are pushes refused? | `sum by (namespace, queue) (rate(runnel_queue_refused_total[5m])) > 0`: requests answered `503` for want of a free slot (`--queue-requests`, `--queue-requests-namespace`). Items answered `busy` and access reviews that could not be made are not counted there |
| How long do items wait? | `histogram_quantile(0.95, sum by (namespace, queue, le) (rate(runnel_queue_start_delay_seconds_bucket[15m])))`: from push to first start (retries are not counted), and `Queue.status.oldestWaitingSeconds` |
| Are items failing? | `sum by (namespace, queue, outcome) (increase(runnel_queue_attempts_total[1h]))`; `start_failed` points at the pipeline or the params, `timeout` at `itemTimeout` |
| How fast are items started? | `sum by (namespace, queue) (rate(runnel_operator_queue_runs_created_total[5m]))` |

`runnel_queue_items` is the count the dispatcher last read from that
replica, and any replica may answer its reads: take the max over the
coordinator pods, not the sum. A queue's series disappears about 10
minutes after the dispatcher stops reading it (the Queue is gone, or the
operator is down). A repeated report of an ending counts twice in
`runnel_queue_attempts_total`; the item's history counts it once.

### When the coordinator or the operator is away

- **The coordinator unavailable** (down, or the API server cannot be read
  for Queues): the queue API cannot be reached or answers `503`; the tool
  exits 3 (a `503` it repeats for up to 2 minutes first). The dispatcher sets
  `Ready` false, reason `CoordinatorUnavailable`, and waits. Nothing
  fails: no item is counted as failed, ended Runs keep their finalizer
  until their ending is reported, and `Queue.status` keeps its last
  counts. Runs in progress go on, as any Run does.
- **A coordinator without its rights on Queues** (its ClusterRole of an
  earlier version) keeps serving runs, streams and the read API; the
  queue paths answer `503`, and Queues show `CoordinatorUnavailable`
  (`TestQueueAPIWaitsForQueues` in `cmd/runnel-coordinator`, on envtest).
- **The operator restarting or changing leader**: the new leader's first
  pass over each Queue recovers. Every attempt the store says is in flight
  and that has no Run gets its Run, and every Run that ended meanwhile is
  reported. Nothing is lost and nothing is counted twice in the items'
  histories. While two operators dispatch at once during a hand-over,
  `maxConcurrent` can be exceeded briefly.

### Sizing queues

- **Target.** About 100 Queues in a cluster and 100,000 open items in a
  queue, as the design states; not measured. One run per item suits work
  of a minute or more per item.
- **Starts per second.** The dispatcher starts a queue's items one after
  another; each start is a lease (several store calls per item: read the
  item and its history, write the start, write and delete index entries)
  and a Run creation. How many items per second that gives on a real
  bucket is not measured; `docs/measurements/2026-plan-7.md` has what was
  (0.9 items/s on a one-node kind cluster, bounded by pod start-up, and
  the store calls per verb counted from the code).
- **Counting.** The counts of a queue are listings of its index
  directories: waiting, retrying and running are counted at most every
  10 s, done, failed and dropped at most every 5 minutes, per replica.
  `Queue.status` is read every 5 s (1 s more per 200 Queues, at most a
  minute) while a queue is active and every 5 minutes when it is idle.
- **Memory of pushes.** A push reads its whole body (up to 8 MiB) while it
  holds its slot, and holds about three copies of it, so pushes can take
  about `--queue-requests` × 3 × 8 MiB: some 768 MiB with the defaults, on
  top of the figure in "Coordinator memory". Lower `--queue-requests` on a
  coordinator without that headroom. `runnel install` sets it to 8 on the
  base coordinator beside worker coordinators, which has 512Mi: the collector
  holds its heap to 90 % of that, 460 MiB; the segment cache takes 64 MiB of
  it and the idle process about 35 MiB, and 8 pushes take 192 MiB, which
  leaves about 169 MiB for the run history it writes and everything else.
  This counts pushes only. A listing holds a slot too, and one of 1000 items
  (`limit=1000`) with params near the 64 KiB limit holds far more than a push.
- **Recovery cost.** A recovery reads every attempt in flight, 100 a page
  (at most 1000 pages per pass), and runs on the first pass after a
  restart, after a failed lease or create, and every ten poll intervals
  (at least a minute) while a queue has Runs.

## Schedules

A `Schedule` (`docs/guide/schedules.md`) starts a Run of a pipeline on a
cron. Only the operator serves it; the coordinator has no part in it
beyond running the Runs it starts.

### Who does what for schedules

- **The operator** runs the schedule controller on its elected leader.
  For each Schedule it decides the latest due fire time
  (`internal/schedule`), creates the Run named for it, or records a skip
  (`MissedDeadline`, `PreviousRunning`), and writes `Schedule.status` and
  the condition `Ready`. It wakes for a Schedule at its next fire time,
  at least once an hour, and on changes to the Schedule, its pipeline and
  its Runs; up to 4 Schedules are worked on at once. It puts no finalizer
  on a Schedule and no owner reference or finalizer of its own on its
  Runs: they are plain Runs, deleted after `--keep-ended-runs` like any
  other. Before it creates the Run of a fire time it reads that Run and
  the Schedule from the API server, not its cache, so a Run made just
  before is never missed and a fire already recorded is never made
  again; the overlap check lists the Schedule's other Runs from its
  cache. No flag configures it.
- **The applier** of a project environment applies the Schedules of the
  environment's Bundle and prunes those removed from it, as it does
  Pipelines and Queues.
- **The console** reads and watches Schedules cluster-wide for its views,
  checks a Schedule written into a Bundle (cron, time zone and params, as
  the operator reads them), and answers the cron preview
  (`POST /api/schedules/preview`). Removing an environment empties its
  Bundle and waits until the applier has pruned the Bundle's Queues and
  Schedules, then waits for every Run to end before it deletes the
  namespace. A Run a Schedule was starting as its prune happened is
  waited for like any other Run. Schedules made by hand outside the
  Bundle are not pruned: they keep firing until the namespace goes, and
  their Runs keep the removal waiting.

### The rights of schedules

The version that brought schedules adds the `Schedule` CRD
(`deploy/base/crd/runnel.stream_schedules.yaml`, short name `sched`) and
these rules, all in `deploy/base`:

| ClusterRole | Rule | Why |
|---|---|---|
| `runnel-operator` (`operator-rbac.yaml`) | `get`, `list`, `watch` on `schedules`; `get`, `update`, `patch` on `schedules/status` | read Schedules, write their status; no update of a Schedule itself, no finalizers |
| `runnel-applier` (`applier-roles.yaml`) | `schedules` beside `pipelines` and `queues`: `get`, `list`, `watch`, `create`, `patch`, `delete` | apply and prune the Bundle's Schedules |
| `runnel-console` (`console.yaml`) | `get`, `list`, `watch` on `schedules` | its views and the environment removal |

The operator creates a fire's Run with `create` on `runs` of the
environment's Role (`runnel-environment-operator` in
`environment-roles.yaml`), which the version that brought queues already
grants: `deploy/project` needs nothing new. Permission to create a
`Schedule` is as strong as permission to create Runs: a Schedule starts
Runs of any pipeline of its namespace.

### Upgrading to schedules

Apply `deploy/base` (or run `runnel install`, which applies it). The
console and the appliers of this version need the `Schedule` CRD present
and have no gate like the operator's: they watch Schedules, and without
the CRD they fail at start. `runnel install` applies the CRDs first and
waits for them to be Established, and Flux applies CRDs before the rest
of a Kustomization, so a normal upgrade is safe. An upgrade rolled by
hand must apply the CRDs before the new console and applier images.

An
operator of this version without the `Schedule` CRD or its rules on
`schedules` becomes ready and runs Runs and queues as before, and does
not serve Schedules: its log says `schedules are not served: <what is
missing>; apply deploy/base` at start and once a minute (`<what is
missing>` is `the Schedule kind is not served (the Schedule CRD is
missing)` or `the operator may not list schedules (its ClusterRole lacks
schedules)`). It checks every 10 seconds and starts the schedule
controller by itself, logging `schedules are servable: the schedule
controller starts`, once the CRD and the rights are there. The gate is
the queue dispatcher's (`gatedStarter` in `internal/operator`);
`TestStartsWithoutQueueAccess` in `cmd/runnel-operator`, on envtest,
shows the operator ready and the schedule controller waiting without
the rights, and the start once they are granted for queues. An operator
rolled back to a version before schedules fires nothing; upgraded again,
it counts from each Schedule's last recorded fire (or its creation, last
edit or resume), so at most the latest missed fire within
`startingDeadline` runs, once.

## Alerts (Notifiers)

A `Notifier` (`docs/guide/alerts.md`) posts to a webhook when a Run of its
namespace ends. Only the operator sends. The console starts test
deliveries but never sends one itself: it cannot read Secrets.

### Who does what for notifiers

- **The operator** runs two controllers on its elected leader:
  - **the notifier controller** keeps each Notifier's `Ready` condition.
    It reads the Notifier's Secret uncached and checks its keys and its
    URL. It runs on every change of the spec or the annotations, and once
    a minute, since Secrets are not watched. It also sends the test
    delivery the console asks for with the annotation
    `runnel.stream/test-delivery`: one try, at most one per 5 s per
    Notifier and one at a time per namespace. The send runs in a
    goroutine of its own, which writes the result; the 4 workers never
    wait for a receiver, so a receiver that never answers delays only its
    own namespace's tests.
  - **the delivery controller** watches Runs that end. At its first pass
    over an ended Run it writes the Notifiers that serve the Run into
    `Run.status.notifications`, at most 32 entries, before any try. A
    Run first seen more than 1 hour after its end gets them all
    `Skipped`, one log line (`run not reported: it ended more than 1h
    before the operator saw it`) and one `NotReportedLate` Warning, and
    is never tried. The pass then starts one try per due entry, each in
    a goroutine of its own, within 4 tries in flight per namespace. A Run
    that finds its namespace's 4 taken is parked, in a line per
    namespace, with no requeue and no worker held; each try that ends
    wakes the first Run in line. The 4 workers only read and write the
    API, so many Notifiers pointing at a slow receiver slow only their
    own namespace, and its waiting Runs cost nothing until their turn.
    A try that ends asks for another pass; a pass requeues for the next
    try time instead of sleeping. When a delivery ends, the controller
    emits the Notifier's `DeliveryFailed` Warning (if it failed) and
    writes `lastDelivery` and the counts on the Notifier, retried, and
    kept in memory for later passes over the Run if those writes keep
    failing; a pass tries a kept count briefly and goes on with the Run.
    A write refused as forbidden or invalid is dropped with one log
    line; a restart loses a kept count, never the Warning. It writes nothing
    on a Run but `status.notifications`, and puts no finalizer on a Run
    or a Notifier. The Secret is read at each send, uncached, and
    nothing of it is kept. At most 4 tries per enrolled namespace are in
    flight, each holding one connection for at most 10 s.

  Both controllers share one HTTP client, whose dialer checks every
  address (see [egress](#egress-of-notifiers)).
- **The queue dispatcher** (also the operator) marks the last Run of a
  queue item that ended for good. It sets the annotation
  `runnel.stream/queue-item-state` to `done` or `failed`, before it
  releases the Run. The delivery controller reports a queue item's Run
  only with this mark, so an attempt the queue will retry is never
  reported.
- **The applier** of a project environment applies the Notifiers of the
  environment's Bundle and prunes those removed from it. It refuses a
  Notifier holding any string with `://`, and drops the test annotation
  from what it applies.
- **The console**:
  - reads and watches Notifiers cluster-wide for its views;
  - checks a Notifier written into a Bundle (only Secrets set in the
    console, no URL anywhere, known fields only);
  - serves the test route
    (`POST /api/envs/<project>/<env>/notifiers/<name>/test`). It patches
    the annotation and polls `status.lastTest` for up to 15 s, with one
    caller at a time per Notifier and at most 4 waiting per replica.

  Removing an environment does not wait for Notifiers: they are pruned
  with the Bundle, and Runs that end during the removal are not reported.

### The rights of notifiers

The version that brought notifiers adds the `Notifier` CRD
(`deploy/base/crd/runnel.stream_notifiers.yaml`, short name `notif`) and
these rules, all in `deploy/base`:

| Where | Rule | Why |
|---|---|---|
| `runnel-operator` ClusterRole (`operator-rbac.yaml`) | `get`, `list`, `watch` on `notifiers`; `get`, `update`, `patch` on `notifiers/status` | read Notifiers, write their status; never a Notifier itself |
| `runnel-applier` ClusterRole (`applier-roles.yaml`) | `notifiers` beside `pipelines`, `queues` and `schedules` | apply and prune the Bundle's Notifiers |
| `runnel-console` ClusterRole (`console.yaml`) | `get`, `list`, `watch`, `patch` on `notifiers` | its views, and the test delivery's annotation |
| admission policy `runnel-console-scope` (`console-scope.yaml`) | the console's `UPDATE` of a Notifier is held to environment namespaces, and may only set, change or remove `runnel.stream/test-delivery`: spec, labels, other annotations, finalizers and owner references must stay as they are | `patch` is the smallest right that lets the console start a test, and the policy keeps it from editing a Notifier |

The operator reads a Notifier's Secret with `get` (no `list` or `watch`)
through `runnel-pull-secret-reader`, the same ClusterRole it uses for
image pull secrets. The console binds it to the operator in every
environment namespace it makes. **A namespace enrolled by hand must bind
it**, or its Notifiers are not Ready, with reason `NoAccess`:

```sh
kubectl -n team-a create rolebinding runnel-pull-secret-reader \
  --clusterrole=runnel-pull-secret-reader --serviceaccount=runnel-system:runnel-operator
```

The operator also refuses any Secret without the label
`runnel.stream/managed-by=runnel-console`, or of a type other than
`Opaque` (`SecretNotFromConsole`): service-account-token and docker-config
Secrets are refused by their type. The label is what marks a Secret as
usable, and no admission rule guards it: anyone who may create or patch
Secrets in the environment namespace can label an `Opaque` Secret so. Its
value is then used only as a webhook URL or HMAC key and is never shown:
statuses, events and logs name the host of an https URL at most. Events on Notifiers and
Runs use the `events` rule of the environment Role that the operator
already has. `deploy/project` needs nothing new.

### Egress of notifiers

The operator's egress is open: `deploy/base/networkpolicy.yaml` limits
only ingress. What a Notifier may reach is enforced by the operator's own
dialer, not by a NetworkPolicy:

- only `https`, and no proxy (`HTTPS_PROXY` is ignored);
- no redirects;
- the exact address of each connect, after DNS, must be public. The
  refused ranges are listed in `docs/guide/alerts.md`, "Where a notifier
  may post": the private, loopback, link-local (cloud metadata),
  carrier-grade NAT, unique-local, multicast, reserved and documentation
  ranges, the Azure and Alibaba metadata addresses, IPv6 outside
  `2000::/3`, and IPv4 hidden in IPv6 forms.

**`--notify-refuse-cidr`** (operator flag, repeatable, empty by default)
adds ranges to that list, for example
`--notify-refuse-cidr=2600:1900:4000::/44`. An IPv4-mapped value
(`::ffff:a.b.c.d/n`) is kept as the IPv4 range it means; one shorter than
`/96`, and a value that is not a CIDR, stop the operator at start. The `Ready` check refuses an
address literal in these ranges too.

The built-in list knows only ranges that are never public. **On an IPv6
or dual-stack cluster, or one that uses publicly routable IPv4 ranges for
pods, Services or nodes, those pod and Service addresses are NOT refused
until you list them with `--notify-refuse-cidr`.** Until then, a person who
can write a Notifier's Secret can make the operator post to a service
inside the cluster. Add the cluster's pod, Service and node ranges (on
GKE, the cluster's IPv6 and secondary ranges) to the operator's arguments
in your overlay.

As a backstop, give the operator an egress NetworkPolicy too. It should
allow DNS, the API server, the coordinator (`runnel-system`, port 8045),
the object store and OTLP endpoint if you use them, and the internet
except the cluster's own ranges. For example (adapt the CIDRs and ports):

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: operator-egress
  namespace: runnel-system
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/name: runnel-operator
  policyTypes: [Egress]
  egress:
    - to:                                   # DNS
        - namespaceSelector: {}
          podSelector:
            matchLabels: {k8s-app: kube-dns}
      ports: [{protocol: UDP, port: 53}, {protocol: TCP, port: 53}]
    - to:                                   # the coordinators
        - podSelector:
            matchLabels: {app.kubernetes.io/name: runnel-coordinator}
      ports: [{protocol: TCP, port: 8045}]
    - to:                                   # the API server: its address and port
        - ipBlock: {cidr: 172.16.0.2/32}
      ports: [{protocol: TCP, port: 443}]
    - to:                                   # webhooks: anywhere but the cluster
        - ipBlock:
            cidr: 0.0.0.0/0
            except: [10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16, 169.254.0.0/16, 100.64.0.0/10]
        - ipBlock:
            cidr: ::/0
            except: ["fc00::/7", "fe80::/10", "2600:1900:4000::/44"]   # add your cluster's IPv6 ranges
      ports: [{protocol: TCP, port: 443}]
```

Which addresses a policy sees for a Service, and whether node-local and
API server traffic is matched, depends on the CNI. Test the policy on
your cluster before you rely on it. The operator's dialer stays the
primary rule.

### The test-only flag of notifiers

`--notify-allow-any-address-for-tests` (operator flag, default off) is
**for test clusters only; never set it in production**. It lifts the
address check, `--notify-refuse-cidr` and the https rule, so Notifiers may
post over plain http to any address, the cluster's own services and the
cloud metadata service included. Redirects and proxies stay off. The
kind end-to-end test (`test/kind/alerts_test.go`) adds it to the operator
for its own run and removes it afterwards. No manifest under `deploy/`
and no `runnel install` output sets it, and tests pin that. While it is
set:

- the operator logs, at error level, at every start: `TEST ONLY:
  --notify-allow-any-address-for-tests is set: notifiers may call any
  address, the cluster's own services and the cloud metadata service
  included; never set it outside a test cluster`;
- with `--notify-refuse-cidr` given too, it also logs `TEST ONLY:
  --notify-refuse-cidr has no effect while
  --notify-allow-any-address-for-tests is set`;
- every Notifier's `Ready` message ends with ` (any address allowed:
  test-only flag)`, so the console shows it too.

### Upgrading to notifiers

Apply `deploy/base` (or run `runnel install`, which applies it). **The
`Notifier` CRD must exist before the new console and appliers start.**
They watch Notifiers and have no gate: without the CRD the console's
manager exits at start, as it does without the `Schedule` CRD.
`runnel install` applies the CRDs first and waits for them to be
Established, and Flux applies CRDs before the rest of a Kustomization,
so a normal upgrade is safe. An upgrade rolled by hand must apply the
CRDs before the new console and applier images.

The operator has a gate, as for queues and schedules. Without the CRD or
its rules on `notifiers` it becomes ready, runs Runs, queues and
schedules as before, and sends nothing. At start and once a minute, it
logs `notifiers are not served: <what is missing>; apply deploy/base` and
`the delivery controller does not run: <what is missing>; apply
deploy/base`. It checks every 10 seconds and starts both controllers by
itself once the CRD and the rights exist, logging `notifiers are
servable: the notifier controller starts` and `notifiers are servable:
the delivery controller starts`. Runs that ended while no delivery
controller ran are reported once it starts, if they ended after their
Notifier was made and within the hour; older ones get `Skipped` entries
and one `NotReportedLate` Warning each.

**Rolling back.** Remove the Notifiers from the Bundles before you roll
back to a version without notifiers:

- an older operator does not know `Run.status.notifications` and drops
  it whenever it writes a Run's status. Upgrading again then finds those
  Runs without entries: one that ended within the hour is reported again
  (with the same `X-Runnel-Delivery`, so a receiver that deduplicates
  sees it once); an older one gets `Skipped` entries and a
  `NotReportedLate` Warning;
- an older applier refuses every Notifier in its Bundle (`kind Notifier
  is not allowed (only Pipeline, Queue and Schedule of
  runnel.stream/v1alpha1)`), applies the Bundle's other objects, and
  reports the Bundle `Applied` false (`SomeFailed`). It neither updates
  nor prunes the Notifiers already in the namespace; no older operator
  serves them.

## The cost meter

The operator's leader meters what the cluster's machines cost. Five
seconds after each minute boundary it reads the Nodes, the NodeClasses,
the PriceList `default` and Runnel's pods from its caches, splits the
minute that closed among the pods on each machine, and sends the points
to a coordinator for the run history. A minute no coordinator takes is
sent again every 10 seconds until the next minute's wake, then dropped
and counted in `runnel_operator_cost_minutes_total`. A minute the leader
missed (a restart or a change of leader) is not recorded; the meter
starts at the first whole minute it leads for and never estimates a
past minute.

The pods it charges are the pods of Runs in the enrolled environment
namespaces and the pods of `runnel-system` (the operator, the
coordinators, the console and the broker), which go to the line
`system`. The applier of each environment is not charged: its pods are
in none of the operator's caches and request 10m CPU each, so its share
of a machine is spread over the other pods there. Without a PriceList
the minutes are recorded in machine-seconds and without amounts.

What is counted, how a machine's minute is split, the PriceList and the
ways to read the cost (console, `/api/cost`, MCP `cost`, `runnel cost`,
the SQL view `cost`) are in [Cost](cost.md). The meter's minutes are
counted in `runnel_operator_cost_minutes_total` (see "Metrics
reference"); alert on any increase of `outcome="dropped"`, each a minute
missing from the cost history.

### Limits of the cost meter

- It reads the cluster once a minute, 5 seconds after the minute ends: a
  machine taken back within the minute (a spot machine preempted) or a
  pod deleted within it is not charged for that minute.
- The amounts are an estimate from the typed prices, not the bill; a
  price change counts from the next minute and is never applied to past
  points.
- Nothing is back-filled: minutes before the meter first ran, and the
  minutes it missed (a restart, a change of leader, no coordinator taking
  the minute), stay gaps.
- During a leader change two operators may for a moment both meter a
  minute, each from its own snapshot. The view `cost` keeps one row per
  `(ts, line, machine, run)`, but lines found in one snapshot and not the
  other are both kept, so that machine's minute can sum to more than its
  price.
- Its memory is one small entry per Runnel pod and per machine; it adds
  a cache of Nodes, of PriceLists and of the pods of `runnel-system`,
  never of pods cluster-wide.

### The rights of the cost meter

The version that brought the cost meter adds the `PriceList` CRD
(`deploy/base/crd/runnel.stream_pricelists.yaml`) and these rules, all
in `deploy/base/operator-rbac.yaml`:

| Where | Rule | Why |
|---|---|---|
| `runnel-operator` ClusterRole | `get`, `list`, `watch` on `nodes` | the machines: their labels, allocatable CPU and memory, and names |
| `runnel-operator` ClusterRole | `get`, `list`, `watch` on `pricelists` | the prices |
| `runnel-operator` Role in `runnel-system` | `get`, `list`, `watch` on `pods` | the installation's own pods, charged to the line `system` |

The operator still reads no pod cluster-wide. It reads the pods of an
environment namespace through the environment's own RoleBinding, as it
did before, and those of `runnel-system` through its Role there.
`deploy/project` needs nothing new.

**An operator of this version without these rules** becomes ready and
runs Runs, queues, schedules and notifiers as before, and does not meter:
its log says `the cost meter does not run: <what is missing>; apply
deploy/base` at start and once a minute, where `<what is missing>` is,
for example, `the operator may not list nodes (its ClusterRole lacks
nodes)`, `the operator may not watch nodes (its ClusterRole lacks
nodes)` or `the operator may not list pods in runnel-system (its Role
there lacks pods)`: it needs both `list` and `watch` on each. It checks
every 10 seconds and starts the meter by
itself, logging `the cost meter may read nodes, pricelists and the pods
of runnel-system: the cost meter starts`, once the rights are there.
Readiness never waits for the meter before that. The meter fills its
caches as it starts; should that fail (the rights went between the check
and the start), the log says `the cost meter did not start; it starts
again once the cost meter may read nodes, pricelists and the pods of
runnel-system`, its informers are removed so that readiness does not
wait on them, and the checks resume. The gate is the one
the queue dispatcher uses; `TestStartsWithoutCostAccess` in
`cmd/runnel-operator`, on envtest, shows the operator ready without the
rights and the meter starting once they are granted. Rights revoked
after the meter started leave its informers retrying and logging, as
for the queue dispatcher; the operator is not stopped.

### The flag of the cost meter

| Flag | Of | Default | Meaning |
|---|---|---|---|
| `--cost-meter` | operator | `true` | meter what the machines cost every minute and send it to the run history; `false` meters nothing, and the operator then reads no Node, PriceList or pod of `runnel-system` |

## Sizing

- **Series.** Per namespace, each metric holds at most
  `--metrics-series-limit` series (plus one overflow series), so the
  coordinator's and the operator's metric memory is bounded by namespaces ×
  instruments × the limit. Without the run label, the series of a namespace
  grow with its pipelines, nodes, ports and consumers, not with its runs.
- **The operator's run gauges.** Every 10 s the operator lists every Run in
  its cache to compute `runnel_runs` and `runnel_replicas`; a scrape then
  copies that reading, one callback per namespace, and does no I/O. The
  cost of the reading grows with the number of Runs (finished ones
  included, since they stay in the cluster), the cost of a scrape with the
  number of namespaces and parallel nodes.
- **Failure records.** The coordinator keeps in memory the failure records
  of a parallel node's batches not yet released, and per pod only its
  newest record and the record of its death report; so their number is
  bounded by the unreleased batches × (`maxRestarts` + 1), plus the pods.
  `Run.spec.maxRestarts` is at most 1000 for that reason (a Run created
  before the limit with a larger value behaves as 1000). After a
  coordinator restart, the records of released batches whose contents were
  not read yet stay until a report of their pod reads them; their number
  is fixed by what the store held at the load.
- **Coordinator memory while the store stalls.** A coordinator can hold up
  to `maxReplicas` × output ports × 16 MiB of unflushed output per
  parallel node, plus per stream its producer window (16 MiB) of bytes not
  yet durable; `runnel_coordinator_buffered_bytes` shows the total. With
  `--memory-limit` the sum is bounded by "The memory budget": a port has
  3 MiB, and the full 16 MiB only while there is room.

### Coordinator memory

What a coordinator holds live (read from the code; the sum is not
measured directly):

    live ≈ cache budget
         + streams being written × (producer window + two segments)
         + readers × (two segments + 1.5 MiB)
         + connected nodes and replicas × 0.5 MiB
         + span writer (up to 2 × 64 MiB)
         + spans requests at once × 64 MiB
         + spans reads at once × (3 × 16 MiB + 8 MiB)

- **cache budget**: `--segment-cache-bytes`, 256 MiB. The cache holds
  whole objects (segments, and the parts and release records of parallel
  nodes that this coordinator writes), least recently used first out;
- **per stream being written**: the bytes not yet durable, up to the
  producer window of 16 MiB, and the segment being written to the store
  (8 MiB by default), twice, since the client of GCS copies what it sends:
  32 MiB. With `--memory-limit` that is what a stream written fast has while
  there is room; any stream has 6 MiB ("The memory budget");
- **per reader** (a consumer, or a parallel node's lease): the segment it
  reads, kept outside the cache's budget, and up to 6 chunks of 256 KiB on
  their way to a shim: 9.5 MiB at most; and the next segment while it is
  fetched ahead for it, if there is room;
- **per connection of a shim**: the frame being received, at most 0.5 MiB. A
  larger one is refused by its length, before it is read, and ends the
  session; of an error message only the beginning is kept, and a log or
  sample chunk is dropped and counted
  (`runnel_history_dropped_total`). Apart from an error message that quotes
  a program at length, no shim sends one;
- plus, while the store stalls, the per-lease windows of parallel nodes
  (above);
- **span writer**: the spans the coordinator holds before they are
  written to the run history are bounded at 64 MiB of encoded spans
  (more are dropped and counted); allow twice that, 128 MiB, with the
  chunk being written;
- **per spans request** (the operator's `POST /v1/history/spans`, 4 at
  once): the body, at most 4 MiB, and its decoded form. Decoding takes
  some hundred bytes for every span, attribute or list entry however
  short it is on the wire, so the body is walked before it is decoded
  and refused (`413`) past 4096 spans, 262,144 elements in all (spans,
  attributes, events, links, entries of nested lists) or values nested
  deeper than 8. The largest decoded form measured within that budget
  (one span of 262,141 attributes of empty string values, 1.5 MiB on the
  wire) took 51 MiB; allow 64 MiB a request with its body, 256 MiB for
  the 4. That is an allowance from those measurements of a few
  worst-case shapes, not a proven bound;
- **per spans read** (the console's trace view of a run): every span of
  the first 16 MiB of the run's stored span chunks is decoded and kept,
  the `run` and `node attempt` spans alone of the chunks up to 64 MiB,
  and the answer is built within 8 MiB of JSON; allow about 3 × 16 MiB
  for the decoded spans plus the 8 MiB answer, 56 MiB a read. The console
  reads at most 2 runs' spans at once per console replica: 112 MiB with
  one console replica. The ceiling is the read API's history slots, 8 at
  once per coordinator: 448 MiB.

Without a limit, the resident memory of the process is about twice the
live heap: the Go collector lets the heap grow to twice what was live at
its last collection. `--memory-limit` (which `deploy/base` sets to the
container's limit) holds the collector to 90 % of it. **The limit is
soft**: the collector works harder near it, but live memory above it still
gets the container killed. Measured
(`TestCoordinatorMemoryWithCache`, 3 runs, `docs/measurements/2026-plan-6.md`):
32 streams of 64 MiB, half of them read by lagging readers, for which the
formula gives at most about 1.9 GiB live, peaked at 3530 to 3851 MiB
resident without a limit and at 2087 to 2214 MiB with
`--memory-limit=2Gi`. That second figure is above a 2 GiB container
limit: this load would be killed in a container with the shipped limit.

What that one measurement supports, and no more (one load, on one
machine):

- With the limit, the collector was held to 90 % of it (1843 MiB for
  2 GiB), and on this one load resident memory sat 244 to 371 MiB above
  that, so above the container's limit. Whether that excess is fixed or
  grows with the load was not measured (the trace below shows live memory
  that alone could exceed the collector's limit).
- To stay under the container's limit, size it for the case the collector
  limit does not help with: resident memory of about twice the live heap
  plus that overhead. The load measured needed more than 3.5 GiB that way
  (3530 to 3851 MiB without a limit).
- The formula's live figure is an estimate: a collector trace of an earlier
  run of the same load showed between 0.8 and 2.1 GiB live, where the
  formula gives at most 1.9 GiB.
- Nothing smaller than these 32 streams was measured on the local harness.
  On the kind test cluster a busy coordinator held 306 to 570 MiB resident
  in the 2 GiB soak (2 trimmed streams through a parallel node with up to 4
  replicas, at 8 MiB/s), 234 to 564 MiB in the 32 GiB soak (the same
  pipeline, 1 GiB lag limits, 78 minutes), and 631 and 640 MB at 16 MiB/s
  (`docs/measurements/2026-plan-6.md`); the shipped request of 768Mi fits
  that.

So the request and limit of the default layout (768Mi, 2Gi) are known to fit a
coordinator with a few busy streams, and known not to fit 32 streams of
the measured shape.

Two levers besides the limit:

- **`--segment-cache-bytes`** is 256 MiB of the live figure. Lowering it
  gives up reads served from memory: before the cache, two readers of one
  stream at different places cost about 3.2 store reads per segment and a
  parallel node's replicas about 23 (`docs/measurements/2026-plan-6.md`);
  with it, every measured case cost at most one, at the default budget.
  Smaller budgets were not measured; the readers that rely on sharing
  segments through the cache are the ones that would read more. A reader
  always keeps the segment it reads, and the one fetched ahead for it,
  outside the budget.
- **Telling live heap from resident memory.** Besides
  `process_resident_memory_bytes`, the coordinator serves the Go
  collector's series: `go_memstats_heap_alloc_bytes` (the heap allocated:
  live objects and garbage not yet collected), `go_memstats_next_gc_bytes`
  (the heap size at which the next collection starts) and
  `go_gc_gomemlimit_bytes` (the collector's limit, 90 % of
  `--memory-limit`). A next-collection target held at the limit means the
  collector is working against it.

Between a few busy streams (known to fit) and the 32 measured (known not
to), watch `process_resident_memory_bytes` against the limit (the alert
above) on your own load, and raise the container's limit (the flag
follows it) or run more coordinator replicas before resident memory nears
the limit. With coordinators on the worker machines there is no number of
replicas to set: raise `--coordinator-memory-limit` (2Gi there by default).

### The memory budget

With `--memory-limit` the coordinator keeps an account of its runs' memory,
so that more load makes runs wait instead of getting it killed. What the
runs held at once may reserve is

    80 % of --memory-limit
      - --segment-cache-bytes
      - 64 MiB (the history queue)
      - 64 MiB (the span buffer)

A run reserves when it is loaded and gives back when it leaves memory (it
ended, moved to another coordinator, or was idle for `--idle-evict`). It
reserves the most it can hold while none of its streams has a loan (below):

- **0.5 MiB for every node**: the largest frame its shim may send;
- **6 MiB for every output port**: a window of 3 MiB, and a segment of 1.5 MiB
  twice while it is written;
- **9.5 MiB for every input**: one segment of full size, 8 MiB, and 6 chunks
  of 256 KiB on their way to the shim;
- **1 MiB for every node in checkpoint mode**: four checkpoint states;
- **for a parallel node one working replica**, whatever its `maxReplicas`:
  3 MiB for every port, a part of 1.5 MiB twice, and one input, 15.5 MiB with
  one port. Every further replica reserves the same when it is handed a batch
  and gives it back when the batch ends, and 0.5 MiB for as long as it is
  connected.

**Loans.** What no run reserves is lent. A stream or a replica's port that has
1.5 MiB buffered borrows 26 MiB, and has the full window of 16 MiB and
segments of 8 MiB with it; a reader borrows the size of the segment it has
fetched ahead. Reservations and loans together never exceed the budget, and
the coordinator never lets a shim send more than what is held for its stream,
so a store that stalls cannot take it over. A loan goes back when the stream
has had less than 1.5 MiB buffered for a second, and at once (as soon as what
is buffered is durable) when a run or a replica waits that the room would
admit. The room that one needs is not lent again until it has it; room that
nobody who waits can use stays lent.

Namespaces share what may be lent equally: one may have more only while no
other is refused a loan. Where there are fewer loans than busy namespaces they
go round: each keeps a loan until it has written a full segment with it and for
2 seconds more, then it goes to the namespace that has waited longest.

Returning a loan needs the object store. While the store takes nothing, what is
buffered can neither be stored nor dropped, so the loans stay out, without a
bound, and a run that needs that room waits for as long as the store is down.
It could not start without the store either.

Without a loan a stream goes on, slower: it writes segments of 1.5 MiB, one
after the other. With a store that takes 40 ms and 250 MB/s for an object that
is 30 MiB/s for one stream, against 97 MiB/s with a loan, and more, smaller
objects. So on a coordinator full of reservations, streams that need more than
that each are held back: raise `--coordinator-memory-limit` if
`runnel_coordinator_run_memory_lent_bytes` stays at the room that is left. A
stream below 1.5 MiB/s never needs a loan.

**Sizing.** What fits at once on one coordinator. Trees are runs of 10 nodes,
with 9 edges and 9 written streams, which reserve 144.5 MiB each (154.5 MiB
with all ten in checkpoint mode). The last column is how many streams can have
a loan at once beside one such tree:

| Memory limit | Segment cache | For runs | Streams, no reader | Streams with one reader each | Trees of 10 nodes | Loans beside one tree |
|---|---|---|---|---|---|---|
| 2Gi (the default layout, and a worker coordinator) | 256Mi | 1254 MiB | 209 | 76 | 8 | 42 |
| 1Gi | 256Mi | 435 MiB | 72 | 26 | 3 | 11 |
| 512Mi (the base coordinator) | 64Mi | 217 MiB | 36 | 13 | 1 | 2 |

So with `--coordinator-memory-limit` L, about (0.8 × L - 384 MiB) / 16.5 MiB
streams with a reader fit on each coordinator. These are what is admitted, not
what runs at full speed: allow 26 MiB more for every stream that must be
written at more than some 30 MiB/s. Ports are counted whether they are written
yet or not, from the run's start to its end. The further replicas of parallel
nodes come out of the same room, before the loans: 300 MiB let 18 more
replicas with one port work at once. The coordinator logs its own figure when
it starts.

**A run that does not fit waits.** Its pods run, but their programs are not
started: the shim asks again every few seconds, for as long as it takes, and
writes `waiting for room on the coordinator` to the pod's log. The run and
its nodes show the same message, usually within 10 seconds. Waiting fails
nothing and does not count toward `maxRestarts`. A run that moves to a
coordinator without room waits there in the same way, in the middle of its
work. The remedy is a higher `--coordinator-memory-limit` or more
coordinators. A run that arrives while the room it needs is lent out waits too,
until the loans are back and its shim asks again, some seconds. Its message then
says that the room `is lent to busy streams, which are giving it back`. If it
stays, the object store does not take what they have buffered.

- **Namespaces share the coordinator fairly.** The share of each is the budget
  divided by the number of namespaces that hold a run there or wait for one.
  A run that keeps its namespace within its share is loaded as soon as what
  others hold above theirs has ended, whatever they go on starting: while it
  waits, no other namespace gets anything above its share. While no such run
  waits, a namespace may use all that is free.
- **Nothing else is ordered.** Within a namespace too, whatever fits is loaded,
  so a large run may wait behind smaller ones without bound. A run above its
  namespace's share says so in its message. A run that has not asked for 30
  seconds is forgotten until it asks again.
- **A loaded run is never put out to make room.** What a run that never ends
  holds above its namespace's share is never taken back, and the free room
  that is kept for another namespace's share stays free while that one waits.
  Limit the runs or pods of a namespace (a Queue's `maxConcurrent`, a
  ResourceQuota) where that matters.
- **A parallel node works with the replicas there is room for**, and always
  with at least one. The others stay connected and wait for a batch, as they
  do when there is no input; nothing fails and nothing is restarted. A further
  replica is a request like a run: above the namespace's share it waits while
  another namespace waits for a run within its own. The coordinator logs the
  first time a node is held back
  (`no room for more than 3 working replicas now`). The run shows no message
  for it, and the idle replicas keep their machines: raise the memory limit,
  or lower `maxReplicas` to what fits. Without room even for its connection,
  0.5 MiB, a replica asks again every few seconds, like a run that waits. One
  that loses its connection in the middle of a batch finds its room kept for as
  long as its batch is. After a move to another coordinator, replicas that may
  still hold a batch go before those that hold none.
- **A run larger than the whole budget holds a coordinator alone.** It is
  loaded only when the coordinator holds no other run, and no run is loaded
  beside it until it ends. Until then it keeps no room from anyone, so on a
  coordinator that is never empty it waits for ever. Its message gives both
  figures and says that it `runs only when the coordinator is otherwise
  empty`: raise `--coordinator-memory-limit`. Each of its parallel nodes
  works with one replica. It may take the coordinator to its limit, as any run
  could before the budget; the coordinator logs the run and both figures.
- **The list of waiting runs is bounded**: 100 per namespace and 2000 in all. A
  run beyond that waits too and gets a place when one is free, but until then
  it shows no message, is not counted in `runnel_coordinator_runs_waiting`, and
  no room is kept for it.
- **A waiting run keeps its machines.** If the pool is at its maximum and
  the pods of waiting runs fill it, a loaded run that needs a machine for a
  new pod does not get one, and the waiting runs wait for that run. Stop a
  waiting run to free its machines. A Queue's `maxConcurrent` keeps the
  number of runs started at once below that.

**What the budget does not cover:** the requests of the queue API (pushes alone
can take more than the other 20 %, see "Memory of pushes": lower
`--queue-requests` on a small coordinator that takes many large ones), the read
API and the trace requests and reads of the formula above, the first frame of
a connection, which is at most 64 KiB, what checkpoints and parallel nodes
remember of their records, and the merges of run logs. The container's memory
limit remains the backstop: the budget makes overload rare, the limit keeps it
to this one coordinator, whose runs then move or resume.

### Coordinators on the worker machines

By default the coordinators run where `--system-node-selector` puts the
operator and the console, and every row of every Run passes through that
machine. `runnel install --worker-node-selector K=V` names the machines
pipelines run on instead. Use it on a cluster with a separate pool for
pipelines: their load then cannot take down the machines that run the
operator and the console. The DaemonSet `runnel-coordinator-worker` keeps
one coordinator on each of them, and the Runs are spread over these.
With several worker pools, list the values of the label they differ in:
`--worker-node-selector pool=a,b,c`.
`--worker-toleration K=V:EFFECT` lets them onto tainted machines. Their
number follows the machines, so the autoscaler of the pool decides it.

One base coordinator stays beside the operator, as the Deployment
`runnel-coordinator`. Without it a pool scaled to zero would leave nobody to
take queue pushes, sweep old data or show the rows of ended Runs. It owns a
Run only while no worker coordinator is a member. It is small (512Mi, with a
64 MiB segment cache and at most 8 requests of the queue API at once, which one
namespace alone can fill; more are answered `503` and sent again by `runnel
queue push`), so a pool that stays at zero while many Runs wait for
machines is the one case where it may be short of memory.

While worker coordinators are there, the system machines carry no rows, so
size them for the operator, the console, the broker and the base
coordinator. Measured on a real cluster on 2027-01-01 with six Runs at once:
the system machine, an e2-small with 2 GB, stayed up, and its base
coordinator used about 35 Mi.

Each worker coordinator's memory request equals its limit: 2Gi, or
`--coordinator-memory-limit`. The machine keeps all of it for the
coordinator, and one that goes over is killed alone while the machine and
its other pods stay up. Size it by "Coordinator memory" above. That memory is
not there for pipeline pods, so count it when you choose the machine type.

The worker coordinators go before pipeline pods: they have the PriorityClass
`runnel-worker-coordinator`, and pipeline pods have none. When a machine has
no room left, the scheduler evicts pipeline pods there to make room for its
coordinator. That happens at the first install with the flag, and on a new
machine when the pipeline pods that waited for it were placed first. An
evicted pipeline pod is started again, and the eviction is not counted against
`maxRestarts`. Other pods of yours with a lower priority on those machines can
be evicted too.

Runnel's other pods, the base coordinator among them, have the class
`runnel-services`. It has the same priority, and pods of equal priority do not
evict each other, so a worker coordinator cannot evict the operator, the
console or the broker. Pods of `runnel-services` go before waiting pipeline
pods but evict none: without room they stay `Pending`. So scaling the
coordinator Deployment up on a full machine costs no pipeline pod its attempt.

A machine that joins or leaves moves Runs, about one in N with N worker
coordinators. Each moved Run pauses for 10 to 17 seconds; no node restarts
and no attempt is lost. When a machine is taken away without notice, its Runs
wait up to 15 seconds more, until the coordinator's Lease has run out. In a
pool that grows and shrinks all day this happens often. The DaemonSet does
not keep a machine alive: the autoscaler still removes one that runs no
pipeline pod, and the Runs its coordinator owned move.

An upgrade replaces the coordinators one machine after another. On each, the
old one stops and then the new one starts, so a full machine needs no room
for a second one. The Runs of the coordinator that stops move to another and
pause for 10 to 17 seconds, and a Run may move more than once during an
upgrade. With a single worker machine they move to the base coordinator until
the new one is there. `runnel install` waits up to `--wait` (5 minutes) for
all of them: give it more for a pool of many machines.

The first install with the flags starts the worker coordinators, waits for
them, and only then shrinks the Deployment to the base one. An install
without the flags goes the other way round and removes the DaemonSet last.
Where the worker machines are the system machines too, that needs room for the
Deployment's replicas, one more, and the worker coordinator at the same time.
Without it the new pods stay `Pending`, and the install ends with a timeout
before it removes the DaemonSet; running it again does the same. Remove the
DaemonSet yourself then and install again:
`kubectl -n runnel-system delete daemonset runnel-coordinator-worker`. The
base coordinator carries the Runs meanwhile.
`runnel status` shows the result in one line:

```text
Coordinators: 3 worker coordinators on 3 machines, 1 base
```

## Upgrades

Apply the **new CRDs first** (they are part of `deploy/base`), before any
pipeline uses `parallel.announcesReady`. The old Pipeline schema is
structural and does not know the field: depending on the client's field
validation the write is refused (`kubectl`'s strict validation) or the
field is dropped with at most a warning, and the pipeline then runs as if
it were unset, so a worker that fails while loading is charged to its
first batch. (This is Kubernetes' pruning of unknown fields in a
structural schema without `x-kubernetes-preserve-unknown-fields`, which
the `parallel` block does not set; it was not tried against an old CRD.)
Likewise, without the new Run CRD the field `pullFailingSince` of a Run's
status is dropped and an image that fails to pull is never given up on;
`runnel install` applies the CRDs first, so only an upgrade by hand of the
operator's image alone meets this.

An empty Credential name (`credentials: {gcp: ""}`) refuses the default
only under an operator of this version or later. An older one reads it as
"not named" and gives the default. Write it only after `runnel install` has
finished, stop Runs of such Pipelines started before that, and remove those
Pipelines or the project's default before rolling the operator back.
Leave the new CRDs in place, and stop Runs that need `sharedMemory`, before
rolling the operator back: with the old CRDs a new Run of a Pipeline with an
empty Credential name cannot start, and an older operator gives a restarted
pod the default 64 MiB of `/dev/shm`.

From this version a node with an `aws` credential no longer sees AWS keys,
profiles or web identity from its `env` or image, also in Runs in flight,
once a pod is replaced (the shim comes with the operator, not with the Run).
To keep your own keys on a node, set `credentials: {aws: ""}` (the need must
be optional) after the upgrade. That reaches new Runs only, since a Run's
credentials are fixed when it starts: let Runs that rely on their own keys
finish, or stop them, before the upgrade. An AWS config file still counts:
[Credentials](credentials.md) has the whole list.

Upgrade the **coordinator before the operator**. A new operator reports a
replica that failed before its worker was ready with `start: true` in its
report to the coordinator. An older coordinator rejects that report
(HTTP 400); the operator then sends it again without `start`, and the
older coordinator applies its own rules: it charges the failure to the
batch the pod held, as it would for an older operator, so a worker that
cannot load fails its batches rather than the node until the coordinator
is upgraded. A refused report (any 4xx) concerns that report only: it
does not hold back the progress readings of other runs, and the slot asks
again after the progress interval.

The shim comes with the operator (its `--shim-image`), and old and new
shims work with old and new coordinators: each side lists its features in
`HELLO` and `HELLO_ACK` (`stats`, `failed-ack`, `give-back`) and uses a new
frame only when the other side listed it. A pod started before the upgrade
keeps its old shim until it is replaced.

The Go SDK's `NewWorker` writes `{"runnel":"ready"}` on stderr. A shim older
than this version does not know that message: read from its code (not
run), it treats it as a malformed control message (the failure of exit
code 88) and, in worker mode, charges it to the batch the worker was
started with. Every pod then fails its first batch, and the run fails. So
deploy images built with this SDK only once the operator hands out this
version's shim. `parallel.announcesReady`, the
pipeline field that makes the message count, is new in the same version.

Apply the new CRDs before any pipeline uses `retention`, for the same
reason: an old Pipeline schema does not know the block (or its newer
fields, such as `recordBytes`), and its runs would lose them: kept, never
trimmed, or trimmed with the default `recordBytes`. The same holds for the
status fields `status.retention` and `status.nodes[].ports[].trimmed`,
which the operator writes. (Reasoned from the same pruning; not tried
against an old CRD.)

**A coordinator of plan 5 ignores the release's body.** The release call
of this version's operator carries the due time in a body. A plan-5
coordinator answers it as before (it drops the run from memory) and writes
no `ended` object; the operator still records `deleteAfter` (for a spec
with `afterEnd`). The run's data is then filed by the slow sweep of a
coordinator of this version at its next pass (a terminal Run: due at its
`deleteAfter`, or kept), so it is deleted up to `--retention-adopt` later
than due. Upgrading the coordinator first avoids that.

**Cleanup and trimming wait for the whole membership.** Old checkpoints
are deleted, and the consumed input of pipelines with
`retention.trimConsumed` is trimmed, only while every coordinator has
announced the version that brought trimming without interruption for the settle period
(`--trim-settle`; see "The trim gate"): a coordinator of the previous
version starts attempts without recording them, which these rules rely on.
So both pause during a rollout of the coordinators and for the settle
period after its last old pod has gone, and the runs of a coordinator that
has just started (also by a hand-over) wait the settle period too. Set
`--trim-settle` lower only where no coordinator of the previous version can
serve a run, such as a test cluster.

**Runs started before the version that brought trimming** have no
attempt records. A `checkpoint`-mode node's attempt is recorded at its
first HELLO served by a coordinator of that version or later, a reconnect included (a rollout of the
coordinators makes every live pod reconnect). Until then, and until that
attempt has stored a checkpoint, the node's checkpoints are not cleaned up,
and no stream it writes or reads is trimmed; recovery chooses as before
that version. Pipelines that set `retention.trimConsumed` only after the
upgrade are not affected.

**Queues need `deploy/base` and `deploy/project` applied again.** The
version that brought queues adds the `Queue` CRD and rules on `queues` to
the ClusterRoles of the coordinator and the operator (both in
`deploy/base`), and `create` and `delete` on Runs to the operator's Role
in `deploy/project`. Apply `deploy/base` first, then `deploy/project` in
every enrolled namespace. Until then:

- a coordinator of this version exits at start (code 1, `no matches for
  kind "Queue"`) while the `Queue` CRD is missing, and is restarted until
  it exists; with the CRD but without its new rules it keeps serving runs
  and answers `503` on the queue API;
- an operator of this version without the CRD or its new rules becomes
  ready and runs Runs as before, and does not dispatch queues: its log
  says `queues are not dispatched: <what is missing>; apply deploy/base`
  at start and once a minute, and it starts the dispatcher by itself,
  within about 10 seconds, once the CRD and the rights are there
  (`TestStartsWithoutQueueAccess` in `cmd/runnel-operator`, on envtest).
  The dispatcher logs that it starts once Queues can be listed; with a
  role that allows list but not watch it starts and then never sees a
  Queue — `deploy/base` grants both;
- a Queue in a namespace whose Role is old shows `Ready` false, reason
  `NoAccess`, as soon as it has an item to start.

See `deploy/README.md`, "Upgrading to queues", for the messages and what
the operator's readiness covers.

### Runs that ended before this version are kept

The version that brought run history keeps a run's data unless its frozen
pipeline spec set `retention.afterEnd`, and applies that to the runs that
ended before the upgrade too:

- **Released by an earlier version** (an `ended` object without
  `"explicit": true`): kept, whatever due time it holds; the first fast
  sweep that reaches its hour files it again under the kept hour
  (`runnel_coordinator_retention_runs_total{result="kept"}`, log line
  `retention: keeping run <namespace>/<uid>: its ended object does not say
  its spec set afterEnd; …`). A run whose spec did set `afterEnd` is kept
  as well: the earlier object cannot say so.
- **Ended but never released**: released by this operator as any run;
  kept unless its frozen spec sets `afterEnd`. A `deleteAfter` an earlier
  operator wrote to its status is left there and ignored.
- **Already deleted, or never reported** (a run directory without an
  `ended` object): filed as kept by the slow sweep.
- **Still running at the upgrade**: released when it ends, as any run.

To delete the data of a run kept this way, delete its directory
`<prefix>/<namespace>/runs/<run-uid>/` and its `ended` object from the
bucket by hand; retention policies that do it come later.

**Postponing one run.** For a run whose spec sets `afterEnd`, the fast
sweep takes a terminal Run's own `status.retention.deleteAfter` over the
time in its `ended` object, and the slow sweep files a terminal Run at it,
so a later time written there postpones the deletion of that run, for
whoever may write `runs/status`. The operator never replaces a
`deleteAfter` already in status, so it may be written before the run's
release as well as after; removing it keeps the run while its Run exists.
It holds while that Run exists and is terminal; a Run deleted meanwhile
falls back to the `ended` object's time.

**The operator and the coordinators are upgraded together.** A
coordinator of an earlier version refuses this operator's release of a
kept run (no due time): the operator retries until a coordinator of this
version takes it.

### Rolling the coordinators back past this version

This procedure is for a rollback to a version from before trimming. A
coordinator of such a version knows neither trim markers nor a
parallel node's `batches/trim/` records. Once a stream's segments below its
trim marker have been deleted (seconds after the trim), it cannot open the
stream (its index needs segments from offset 0); a parallel node whose
records hold a `batches/trim/` key it refuses to load ("malformed key").
It answers the HELLOs of the nodes that write or read such a stream or
node with a temporary store error: a shim that had connected before keeps
retrying, and a pod whose shim never connected exits after its connect
deadline (10 minutes) and is replaced, without end. Every live run that has
been trimmed is therefore stuck under the earlier version, whatever
`--trim-interval` says; nothing is served from a gap, and runs without
`retention.trimConsumed` are unaffected. Before rolling back:

1. Set `--trim-interval=0` on every coordinator (the DaemonSet
   `runnel-coordinator-worker` too, if there is one) and wait for the rollout,
   so that nothing more is trimmed (and no trim can race an earlier
   version's coordinator while this one's gate has not yet seen its
   Lease). This also stops checkpoint cleanup.
2. Let the live runs whose pipeline sets `retention.trimConsumed: true`
   finish, or stop them. Which runs have been trimmed:
   `status.nodes[].ports[].trimmed` of the Run (absent or 0: untrimmed),
   or the read API's `/streams`, which both show a parallel node's trim
   too; for ordinary streams also the `runnel_stream_trimmed_bytes` gauge
   (above 0 for a trimmed stream), which does not cover parallel nodes.
3. Roll the coordinators back.

If a coordinator from before trimming does serve a run while a
coordinator that trims is still trimming it (step 1 skipped), a node's new
attempt can be asked to start below a trim point; a coordinator that trims
then fails that node and its run for good with an error naming both
offsets (`lost`), and the one from before trimming keeps answering retried
store errors, as above.

### The `next/` objects

The version that brought the `next/` objects stores, beside the epoch
directories of each output port, one small object per epoch, which records
what came after that epoch: the start of the next attempt, or the seal.
Its key is `…/ports/<port>/next/<epoch>`, with the epoch it follows as 10
digits: `next/0000000003` follows epoch 3, and `next/0000000000` comes
before the first epoch. Its body is one line, `start <epoch> <offset>` or
`sealed <bytes> <crc32c>` (the checksum as 8 hex digits). Starting an
epoch and sealing the stream must both first create the `next/` object of
the stream's newest epoch; the store lets only one of them create it, so a
seal and a newer attempt's start can no longer both succeed. The epoch
marker and `sealed.json` are still written, after the `next/` object. The
cost is one more PUT and one more object per port per epoch start and per
seal, and no extra LIST; whether a stream is sealed is read with one GET,
as before. The `next/` objects are deleted only with their run: trimming
and cleanup leave them.

**A cut seal.** A coordinator that stops between writing a seal's `next/`
object and writing `sealed.json` leaves a stream that reads as sealed,
because its `next/` object says so; no coordinator that knows the `next/`
objects writes the missing `sealed.json` later. Such a stream has a
`next/` object for its newest epoch whose body begins with `sealed`, and
no `sealed.json`. It matters
after a rollback (below) and for trimming ("Known limits").

Streams written before the upgrade open and are read as before. Each is
protected from its next epoch start or seal on, when its first `next/`
object is written. While coordinators of both versions run, the protection
holds only between coordinators that know the `next/` objects. Finish the
rollout of the coordinators before relying on it.

### Rolling the coordinators back past run history

A rolling upgrade runs coordinators of two versions side by side for a
while, and a rollback does so for longer. A coordinator of a version
from before this one, in particular from before run data was kept by
default or before run history, has these hazards:

- **It holds every Run deletion for 10 minutes.** A coordinator from
  before run history answers `404` to the operator's
  `POST /v1/history/runs`, so no final record is ever acknowledged and
  `status.history.finalRecorded` is never set. An operator of this
  version then never deletes an ended plain Run (`--keep-ended-runs`)
  or a Queue's Run past `keepRuns`, since both wait for the final
  record, and every Run deletion (by hand, by a Queue, with its
  namespace) waits the full 10-minute give-up of the history finalizer
  and is counted in `runnel_history_lost_total`. Roll the operator back
  first, or together with the coordinators, never the coordinators
  alone.

- **It deletes what this version keeps.** It does not know `recordBytes`:
  a trim it makes deletes the kept head of each port (the first
  `recordBytes`) of a pipeline with `retention.trimConsumed`. Nor does it
  know that runs are kept by default: it deletes, at the due time their
  `ended` objects hold, the runs that ended before the upgrade and that no
  fast sweep of this version has yet filed again under the kept hour (see
  "Runs that ended before this version are kept"). Before rolling back,
  set `--trim-interval=0` and `--retention-sweep=0` on the version you
  roll back to (or let one fast sweep of this version pass over every
  hour first, which refiles the old `ended` objects), until you have
  decided what to keep.
- **Its run records are not indexed** (builds from the middle of the
  run-history work only). Run history and its index shipped in the same
  release, so a coordinator of an earlier release writes no records at
  all (the first hazard above); only a build from between the two writes
  full records without index entries. Records it writes
  after the index backfill finished (`history/index/complete` exists) are
  never indexed, so the read API's lookup by UID or name, which the
  console uses for a run gone from Kubernetes, cannot find those runs.
  DuckDB still sees them: the runs list, the `runs` and `run_records`
  views and SQL show them. Once every coordinator runs this version
  again, delete `history/index/complete` and restart the coordinator
  holding the Lease `runnel-history-compactor`: its next pass backfills
  the missing entries (create-only, so the entries already there are
  kept).

### Rolling back past the `next/` objects

A coordinator from before the `next/` objects ignores them, so it still
reads every stream, but a seal and a newer attempt's start can again both
succeed. The procedure for rolling back past trimming (above) is not
needed for this, unless the rollback also goes back past trimming.

Such a coordinator judges a stream with a cut seal (above) by
`sealed.json` alone, and finds none:

- If another output of the same node has `sealed.json`, it seals this one
  itself, at its stored length, and the node stays complete.
- If none has (a node with one output, or a seal cut at the node's first
  output, with no HELLO of that node since), it runs the node again:
  `replay` and `atomic` nodes from the start, `checkpoint` nodes from
  their newest checkpoint. That matters for
  a node whose output must not be produced twice, typically `atomic`.

Before the rollback, look for streams with a cut seal (a `next/` object of
the newest epoch whose body begins with `sealed`, and no `sealed.json`),
and stop those runs if a second run of their node matters.

## Pulling node images from a mirror

A pipeline's nodes name their images, and a Rill pins its own by digest in
the registry it was installed from. `--image-mirror FROM=TO` makes the
cluster pull the images under the registry path FROM from TO instead, while
pipelines and Rills stay as they are. The usual reason is GKE image
streaming, which starts a container of many gigabytes in seconds, but only
from Artifact Registry:

```sh
runnel install ... \
  --image-mirror ghcr.io/runnel-stream=europe-west2-docker.pkg.dev/my-project/runnel/rills
```

A node on `ghcr.io/runnel-stream/pytorch@sha256:…` then pulls
`europe-west2-docker.pkg.dev/my-project/runnel/rills/pytorch@sha256:…`. Give
the flag on every `runnel install`: one without it removes the mirror. It
repeats, for other paths; the longest FROM that covers an image wins. It
applies to pods made after the operator restarted with it.

- **What matches.** FROM covers whole path segments:
  `ghcr.io/runnel-stream` covers `ghcr.io/runnel-stream/a/b:1`, never
  `ghcr.io/runnel-stream-x/a`. It is compared with the image in the Run's
  `status.resolved`. An image there from Docker Hub reads
  `index.docker.io/library/…` when Runnel looked it up, and as the pipeline
  wrote it otherwise; a bare `busybox:1.36` is under no FROM.
- **Copy the images first, with the same digest.** Runnel copies nothing.

  ```sh
  docker buildx imagetools create --prefer-index=false \
    -t TO/name:tag FROM/name:tag
  docker buildx imagetools inspect TO/name:tag   # Digest: as FROM's
  ```

  `docker pull`, `tag` and `push` can change the digest, and a pinned image
  is then not found. Copy each new version before a pipeline uses it.
- **No fallback.** An image TO lacks, or may not be read there, fails like
  any other pull: the Run fails once `--pull-deadline` has passed, with
  `image TO/… (mirror of FROM/…): ErrImagePull`. FROM is not tried, since
  that would hide a broken mirror and bring the slow pull back unnoticed.
- **Read access.** The cluster's nodes need to read TO: on GKE, the node
  pool's service account needs `roles/artifactregistry.reader` on the
  repository. Pull secrets are kept as they are, and one for FROM's registry
  does not open TO; a mirror that needs a secret needs it in the node's
  `imagePullSecrets` or on its service account.
- **What stays the original.** The Run's status, the run history and the
  console name the image the pipeline or Rill names, and Runnel's checks
  (a Rill's registry, `--registry-allow-host`) are made on it. Runnel still
  reads an image's entrypoint and descriptor from FROM. The shim's image is
  never rewritten.
- **Who may use TO.** Whoever may write a pipeline can name any path under
  FROM and so pull what is at that path under TO, with the nodes' access.
  Keep only copies of FROM there. A tag means what it means in TO: only a
  digest is sure to be the same image. An admission policy of your own that
  lists allowed registries sees the pod's image, so it must allow TO.

To see which image a pod really pulls, and which it is a mirror of:

```sh
kubectl -n NAMESPACE get pod POD -o jsonpath='{.spec.containers[0].image}{"\n"}{.metadata.annotations.runnel\.stream/image-mirror-of}{"\n"}'
```

## Running on preemptible nodes

Preemptible machines (spot VMs on GKE, spot instances elsewhere) cost less
and can be taken back at any moment. A pipeline pod that dies with its
machine is started again, and the loss is never counted as a failure of
the node. What follows rests on the code and on tests that kill a node of
a kind cluster under running pipelines (`test/kind/nodeloss_test.go`);
the figures are in `docs/measurements/2026-plan-7.md`, "Recovery after a
node loss".

**Where each component goes.** The operator, the console and an object
store that runs in the cluster (such as the dev MinIO) belong on nodes that
stay. `deploy/base` gives them no tolerations, so a tainted preemptible pool
keeps them off; if your pool is not tainted, place them on the stable pool
with `runnel install --system-node-selector`. The coordinators are by
default placed with them. They can also run on the preemptible machines
themselves, one on each (`--worker-node-selector` and
`--worker-toleration`): pipeline load then cannot take down the stable
machines. A machine that is taken back then takes its coordinator along, and
the Runs that one owned pause while another takes them over ([Coordinators on
the worker machines](#coordinators-on-the-worker-machines)).

Pipeline pods go to the preemptible pool by a **node class**: a cluster-wide
`NodeClass` holding a `nodeSelector`, `tolerations` and default
`resources`, named by an environment as its default or by a pipeline node
(`nodeClass`), which the operator merges into every pod of that node,
every replica of a parallel node included. This is the way for
Pipelines written through the console or `runnel mcp`, which may not set
raw `nodeSelector` or `tolerations` (a Pipeline already in a Bundle with
them keeps applying; the next console edit of it is refused until they
are dropped). `deploy/README.md`, "Node classes on
GKE", has the GKE setup (node auto-provisioning) and example classes
`spot` and `gpu-l4-spot`; put the `unreachable` and `not-ready`
tolerations of the example below into the class. A node with neither a
class nor its own placement runs wherever the cluster puts it. For a
queue, name the class on the queue's environment or on the nodes of its
pipeline; its `itemTimeout` also counts the time a run waits for a new
node. A Pipeline applied with kubectl may still set the fields on the
node itself; on GKE, for example:

```yaml
apiVersion: runnel.stream/v1alpha1
kind: Pipeline
metadata:
  name: transcode
  namespace: team-a
spec:
  nodes:
    - id: encode
      image: registry.example.com/encode:1.4
      recovery: checkpoint
      nodeSelector:
        cloud.google.com/gke-spot: "true"    # the label GKE puts on spot nodes
      tolerations:
        - key: cloud.google.com/gke-spot     # only if you tainted the spot pool
          operator: Equal
          value: "true"
          effect: NoSchedule
        - key: node.kubernetes.io/unreachable
          operator: Exists
          effect: NoExecute
          tolerationSeconds: 10              # Kubernetes' default is 300
        - key: node.kubernetes.io/not-ready
          operator: Exists
          effect: NoExecute
          tolerationSeconds: 10
```

**While a run waits for a machine**, the run's message names the node that
waits (`node "train": waiting for a node (class "gpu-l4-spot"): …`; with
several, `node "train" and 2 more: …`), and that node's own message says the
same. If the cluster autoscaler has said something about the pod, that
comes first, then the scheduler's reason:

- `the autoscaler is adding one`: a machine was asked for; wait.
- `the autoscaler could not add one: …`: it asked and the cloud refused.
  `out of resources` means that the cloud has no such machine free in the
  pool's zones right now. This stays shown while the autoscaler rests
  before its next try, until it asks again.
- `the autoscaler is not adding one: …`: no pool would help, or the pools
  that would are at their maximum.

The run keeps waiting and is never failed for this; the pod starts when a
machine comes. If it takes too long, use another node class, or give the
pool more zones. A node's text is at most 256 bytes, usually
follows the autoscaler within half a minute, and needs the operator's right to
list Events in the environment's namespace, which `runnel install` updates
for all environments at once; without it only the scheduler's reason shows.

**How a node goes, and what happens.** In every case the operator starts
a new attempt of the node in a new pod, which the scheduler places like
the first: on another node of the pool, or Pending until one exists.

| How the node goes | What Kubernetes does | When the operator replaces the pod |
|---|---|---|
| With notice: the machine is shut down in order | the kubelet stops the pods (SIGTERM, then their grace period) | when the pod ends: the shim exits 91 (told to stop), or the pod's status gives a reason such as `Shutdown` or `Terminated` |
| Abruptly, and the Node object is removed (said to be what GKE does when it reclaims a spot VM; not verified, see below the table) | the pod garbage collector removes the pods of a node that no longer exists | when the pod is gone |
| Abruptly, and the Node object stays, unreachable | after its node monitor grace period (about 50 s by default in Kubernetes 1.35) it taints the Node `unreachable`; after the pod's `tolerationSeconds` it marks the pod for deletion; nothing on the dead node can finish the deletion | 30 s after the pod's deletion time (which already includes its grace period): the pod is taken as lost |
| The machine dies and is back within seconds, before Kubernetes noticed | the restarted kubelet reports the pod `Failed`, its container terminated with reason `Unknown` and exit code 255 | at once: a container whose end the kubelet reports as `Unknown` or `ContainerStatusUnknown` is lost with its node |

Which of these ways a cloud takes when it reclaims a machine was not
verified by this project: the tests ran on kind. The last three ways in
the table were all tested there, and the first by the older tests of
pods told to stop, so the engine does not depend on which one the cloud
uses.

**What a lost node costs.**

- **Nothing against `maxRestarts`.** The restart is recorded with
  `lastFailure.counted: false`, a `NodeFailed` event, a higher attempt
  number and `runnel_node_restarts_total{counted="false"}` with reason
  `deleted` (or `stop`, for the shim's exit 91). For a replica of a
  parallel node, it is recorded in that slot's `slots[].lastFailure`
  (and copied to the node's `lastFailure`, prefixed with the slot), with
  a Normal `ReplicaEnded` event instead of `NodeFailed`.
- **No attempt of a queue item.** The item's Run goes on; the node
  restarts inside it.
- **No batch failure.** The batch a lost replica held is freed, without a
  failure record, and given out again, in one of two ways: at once when
  a newer pod of the same slot connects to the coordinator, or, failing
  that, once the coordinator notices the connection is dead and the
  lease grace (`--batch-lease-grace` of the coordinator, 30 s by default)
  has passed. The second way is the one that applies when no replacement
  connects: no capacity in the pool, or fewer replicas wanted.
- **Repeated work**, which depends on the recovery mode of the lost
  node: a `replay` node produces its output again from the start of its
  input and is checked against what was stored; a `checkpoint` node goes
  on from its last checkpoint; an `atomic` node starts again from the
  beginning (it releases nothing before it finishes); a parallel node
  repeats the batches its lost replicas held.
- **Time**: the delay below, plus a backoff of 1 s before the new attempt
  (doubled for each further uncounted restart in a row without progress,
  at most `--backoff-max`, 2 minutes by default). A replica's slot has no
  backoff on its first such ending: it is replaced at once, and the
  backoff applies from its second ending in a row without progress.

**The settings that matter.**

- **`tolerationSeconds` on `node.kubernetes.io/unreachable` and
  `node.kubernetes.io/not-ready`.** A pod that sets no toleration for
  them gets 300 s from Kubernetes, so a lost node costs five more minutes
  than with the 10 s of the example. A short value also gives up the pods
  of a node that was cut off only for a moment; that costs repeated work,
  not a failure.
- **Never tolerate those taints without `tolerationSeconds`**, and never
  give a pipeline node a toleration with an empty key and operator
  `Exists`, which tolerates every taint for ever. Kubernetes then never
  marks the pod of a dead node for deletion, and the operator, which has
  no timeout for a running pod, never replaces it: the run waits.
- **`batchTimeout`** of a parallel node: unset, or longer than a whole
  recovery (Kubernetes' delay, a new machine, the image pull). It counts
  from when the replica got the batch; a batch held by a lost replica past
  it is charged a failure.
- **`itemTimeout`** of a queue: longer than the item's work plus the
  recoveries it may meet. It counts from the Run's creation, and a Run
  older than that is cancelled and costs the item an attempt.

**How long a recovery takes.** Measured on kind with Kubernetes 1.35 and
its default node timings, pods tolerating `unreachable` and `not-ready`
for 5 s, from the kill to the replacement pods existing in the API:

- **Node object removed: 15 to 74 s**, the time Kubernetes took to
  remove the pods of a Node that no longer exists (its pod garbage
  collection). The spread was not investigated; the two shortest
  readings (15.0 and 16.6 s) were both the second loss of a run.
- **Node unreachable: 107 to 123 s**, which is about the sum of the node
  monitor grace period (about 50 s), the toleration (5 s), the pod's
  grace period (30 s by default; for a replica, its `drainSeconds` plus
  15 s, 45 s by default) and the operator's 30 s. Kubernetes counts the
  node monitor grace period from the kubelet's last report, which is up to about 10 s
  before the machine died, so the measured time can be shorter than the
  sum. With Kubernetes' default toleration of 300 s, add 295 s.

Add what your cloud takes to bring up a new machine, pull the image and
start the pod; the tests did not measure that.

**What stays behind.** The pod of an unreachable node stays in the API,
`Terminating`, until the node comes back (its kubelet then finishes the
deletion) or someone deletes it. Runnel never deletes a pod by force. The
pod is harmless: the run has its replacement, and a queue item's next
attempt, if it has one, treats the pod as gone 30 s after its deletion
time. To remove it once you know the machine is gone:
`kubectl delete pod -n NAMESPACE POD --grace-period=0 --force`.

## Are my GPU nodes gone?

Runnel makes no machines and removes none: a pod that needs a GPU makes the
cluster's autoscaler add a node, and the autoscaler takes the node away once
it has been empty for a delay of its own. To see whether it did, ask Runnel
how many nodes each node class has:

```text
$ runnel status --context my-cluster
Context my-cluster (cluster https://203.0.113.7)
Runnel: v0.1.0

NODE CLASS   NODES  GPUS  OLDEST  IDLE SINCE
gpu-l4-spot  2      2     3h12m   42m ago
spot         3      -     25h     in use (1 of 3)
(other)      2
WARNING: GPU nodes of class gpu-l4-spot idle for 42m: the cluster's autoscaler normally removes them after its own delay; check what holds them (a minimum number of nodes, or other pods on them).
```

`NODES` 0 for the GPU class: they are gone. Without `--context` or
`--kubeconfig`, `runnel status` is about the local cluster of `runnel up`.
The console shows the same under Cluster settings, Node classes; an agent
gets it from `list_node_classes`, and a program from `GET /api/nodeclasses`.

- **Nodes** are the Kubernetes Nodes that carry every label of the class's
  `nodeSelector`. A node two classes match is counted in both, so the lines
  can add up to more than the cluster has. A class without a `nodeSelector`
  has none of its own. `(other)` (`otherNodes` in the API) counts the nodes
  no class matches.
- **GPUs** is the sum of the nodes' allocatable `nvidia.com/gpu`. Any other
  extended resource the class names in its `resources` is counted beside it
  (`extendedResources`). A node whose device plugin is not up yet has 0.
- **In use** (`busyNodes`): the nodes with a pod of a Run that has not
  ended. Other pods do not count; one of them may be what keeps an idle
  node.
- **Idle since** (`idleSince`): the end of the last pod of a Run on any of
  the class's nodes. Ended pods say it to the second. Once they are gone it
  comes from the cost points of the run history, which name the node of
  every Run's pod, to the minute. When the history has seen all the class's
  nodes and never a Run on them, it is the first minute it saw one: idle at
  least since then. With none of these it is `unknown` (null), as when the
  cost meter does not run and the pods are gone.
- **Cost** (`hourlyCost`, API and MCP only): what the class's nodes cost per
  hour by the price list ([Cost](cost.md#prices)); left out when one of them
  has no price.

The warning comes when a class with GPUs (or another device it names) has
been idle for more than 15 minutes.

What it cannot see:

- It shows Kubernetes nodes, not the cloud's machines: a machine that never
  joined the cluster, or left it and still runs, costs money and is
  invisible here. The bill and the cloud's own list have the last word.
- Why a node stays. The minimum size of a pool and the autoscaler's delay
  are settings of the cloud or the cluster; Runnel reads neither.
- Whether a class is spot: a NodeClass has no field that says so, and
  Runnel does not guess it from labels here.
- Runs in a namespace enrolled by hand (no project's environment): the
  console may not list their pods, so their nodes are not `in use`; the
  cost points still count, so such a node is idle since a minute or two ago
  at most while its Run lasts.
- A minute the cost meter missed: a Run that was only there in such minutes,
  its pod gone, is not known, and `idleSince` is then too early.

**What it costs.** One reading serves everyone for 15 seconds
(`nodesAsOf`). It lists the Nodes in pages of 250, the pods of Runs by label
in each environment's namespace (one request per environment, in pages of
500), and reads the price list once; for idle nodes it sends the history one
query per 500 of them, 30 days back at most. It lists no pods cluster-wide
and keeps no watch. It stops after 10 seconds, and the classes are then
answered without counts.

**The right it needs.** `list` on `nodes` in the ClusterRole
`runnel-console` (`deploy/base/console.yaml`); the pods it may already list
in each environment. A console of this version without it serves the classes
without counts and says so (`nodesMessage`): install this version again, or
apply `deploy/base`.

## Known limits

Each with what an operator sees and what to do.

- **A rollback to a version from before trimming strands trimmed runs**
  (above). Seen:
  the run's pods never progress, or are replaced every 10 minutes. Do: the
  procedure above, before the rollback.
- **The trim gate cannot see a coordinator of the previous version that it
  has not seen yet.** The cases, stated in `internal/coord/trimgate.go`:
  - a coordinator of the previous version that starts during a rollback
    and serves a HELLO of a new attempt of a `checkpoint`-mode node before
    the trimming coordinator's gate has seen its Lease: the window ends at
    the trimming coordinator's next successful list of the membership,
    within one `--lease-renew` (5 s by default) while the API server
    answers, and at most one `--lease-duration` (15 s by default) after
    that coordinator's start, when a view that cannot be refreshed closes
    the gate; a cleanup decision in it can delete the checkpoint the new
    attempt resumes from, though cleanup keeps the 16 below the one it
    would choose;
  - trimming has the same window and no such cushion: a trim written in
    it can leave the new attempt to resume, or start its epoch, below the
    trim point;
  - a coordinator of the previous version that can no longer renew its
    Lease but still serves HELLOs: the members whose views are fresh drop
    it one `--lease-duration` after its last renewal and open their gates
    a settle period later, and from then on do not see it for as long as
    it serves; a trim or cleanup deciding from a listing taken inside one
    of its HELLOs (at most that HELLO's store bound) has the effects
    above.

  Seen: a node of this version fails with `lost`; under the previous
  version, retried store errors. Do: stop trimming (`--trim-interval=0`)
  before any rollback, as above.
- **`--trim-settle` below its default** removes the margin for a
  coordinator of the previous version; the coordinator logs a warning at
  start. Do: only on clusters where every coordinator is of this version.
- **Writes after the `ended` object.** The refusal of an ended run's HELLO
  that began before the release is per coordinator; a pod whose HELLO is in
  flight at another coordinator while the run is released can still write.
  Those objects are garbage under an ended run: the next slow pass files
  them, and the fast sweep deletes them at once when the Run still exists
  (it is terminal and its `deleteAfter` has passed); when the Run is gone,
  the slow sweep files them as kept. Seen: a run directory that reappears
  after its run's data was deleted. Do: delete it by hand if it matters.
- **A Run deleted while running keeps its data** (see "A run's
  retention"), with its history. Do: delete it from the bucket by hand if
  it must go; retention policies come later.
- **The memory budget covers the runs' streams and readers, not everything.**
  Trace reads and queue pushes come on top, a run larger than the
  budget is loaded alone, and without `--memory-limit` there is no budget. A
  coordinator can then still be killed (`OOMKilled`, or exit 137); its runs
  move to another replica. Do: size by "Coordinator memory" and "The memory
  budget".
- **A stream that does not build for any reason but a contradicted trim
  marker is a retryable error**, never a failure: a listing taken while
  another coordinator writes may show such a state and the next one not.
  The hazards that remain, all needing a stale owner or a stalled store,
  therefore stall a run instead of failing it: an epoch-start marker,
  written by a coordinator from before the `next/` objects, whose write
  timed out and that lands later, after the store moved on (no rule voids
  it; if it contradicts the stream, the stream no longer builds), and a
  stream left corrupt in the store. Seen: a run that makes no progress,
  and its HELLOs answered `retry` (`runnel_coordinator_hellos_total{outcome="retry"}`
  rises). The coordinator does not log the retryable answer (a line per
  retry would flood); why the stream does not build is in the answer the
  shim gets, which the node pod's log shows as a `store` error with its
  retries. Do: keep the node's listing and stop the run. Such a late
  marker is not detected by the contradiction check either when its epoch
  is at or below a trim marker's recorded epoch and it lands below that
  marker.
- **A stale owner beside a live earlier attempt.** A coordinator that no
  longer owns a run (a partial partition, a membership change it has not
  seen) can still serve a node's earlier attempt whose pod is alive while a
  newer attempt of that node started at the true owner. It releases
  nothing of that attempt then and fences the run, logging
  `attempt A of NODE is superseded by attempt B recorded in the store: …
  is refused and the run fenced on this coordinator` for a checkpoint, or
  `seal of epoch A of NODE/PORT is refused: epoch B started in the store …;
  the run is fenced on this coordinator` for an end of stream (`… this Log
  knows epoch B …` in place of `… started in the store …` when that
  coordinator already knew of the newer epoch). The fence
  drops the run's state there; the next HELLO reloads it from the store,
  and while that coordinator's view still names it the owner it serves the
  run again, releasing nothing the store's attempt records do not allow:
  HELLOs of an attempt older than the node's newest recorded attempt are
  told `superseded` (for a checkpoint-mode node with a stored checkpoint);
  the newest attempt itself may be served there. Service there ends when
  its view changes. A consumer can stand still meanwhile without any
  error: on the true owner while a newer attempt of its producer is
  recorded but has not started its epoch (until that attempt starts, or
  the operator's next one does after its backoff), and on the stale
  coordinator until the consumer's next HELLO or that coordinator's view
  changes. The seal and the newer attempt's epoch start both have to
  create the same `next/` object (see "The `next/` objects"), so only one
  of them succeeds, and the stream stays readable. What remains: an epoch
  started by a coordinator from before the `next/` objects has no `next/`
  object, so a stale owner whose view of the stream is older than that
  epoch can still start another epoch over it. This concerns only runs that were in flight
  during the upgrade. Seen: every HELLO of that stream's node and of its
  consumers is answered `retry`, and the node pod's log shows a `store`
  error saying why the stream does not build. There is no single text; the
  usual forms are `stream: segment "…" starts at A, expected B`,
  `stream: epoch N: segment at A overlaps segment [B,C)` and
  `stream: segment "…" starts below epoch N marker start A`. Do: the run
  cannot continue; stop it and start a new Run.
- **A seal can contradict its stream when two pods produce one attempt.**
  The protection above assumes that one attempt of a node is one pod: its
  end of stream names the whole length of each output, and it sends
  nothing after it. If that is broken (two pods with the same attempt
  number, or a client that is not the Runnel shim), a seal can record a
  length that the stream's segments contradict. Seen: every HELLO of that
  stream's node and of its consumers is answered `retry`, with a store
  error `… records N bytes, segments hold M` in the node pod's log. Do:
  stop the run and start a new Run.
- **An `atomic` stream with a cut seal is not trimmed** (a cut seal: see
  "The `next/` objects"). Trimming takes an `atomic` producer's bound from
  `sealed.json`, so such a stream is never trimmed. Seen: with
  `retention.trimConsumed: true`, the stream's `trimmed` in the read API's
  `/streams` stays 0 after its consumers have checkpointed past its data
  (so does `runnel_stream_trimmed_bytes`, exported while a coordinator
  holds the run). Do: nothing; the run's retention deletes it with the
  run.
- **A loss shows in the read API as `500`**, and the run's whole `/streams`
  list fails with it (see "Lost data").
- **`Run.status` keeps 1024 bytes of a `lost` message.** The facts
  (offsets, epochs, trim point) come first and survive the cut; what can
  be cut off is the tail of the error chain. The whole message is in the
  coordinator's log, in the one line it writes for that session
  (`answered with a final loss`; "Where a loss is logged"), and in the
  failed node pod's log (the shim's `coordinator: lost: …` line) while
  the pod exists.
- **A pathological checkpoint directory is read to the bottom.** Recovery
  reads a node's checkpoints downward until it finds a valid one of an
  attempt at or above the newest recorded attempt before the one saying
  HELLO (the stop attempt); with thousands of checkpoints of a stale
  attempt above the choice and none valid of the stop attempt (cleanup
  cannot shorten the directory then), the walk reads them all. A
  HELLO whose walk does not finish within its bound is answered `retry`,
  and the next one gets further only while the per-node memory of what was
  read (16 384 checkpoints) holds the listing; the read API has no such
  memory and reads to the bottom on every request that needs the choice.
  Seen: a node that keeps reconnecting with HELLOs answered `retry`, slow
  read API answers for that run. Normally cleanup keeps the directory
  short once the newest attempt has checkpointed.
- **A parallel node that is never trimmed cannot be loaded past a size.**
  Loading a parallel node (at the first HELLO after a coordinator restart,
  a hand-over or an idle eviction) lists every record of the node and
  must finish within a fixed 30 s. The records of a node that is never
  trimmed grow without bound: every parallel node of a pipeline without
  `retention.trimConsumed: true` (the default), every parallel node one of
  whose output ports has no consumer, and every parallel node without
  outputs. Once listing them takes longer than 30 s, every HELLO of the
  node is answered a temporary store error and retried, the replicas
  never get a batch, and the run makes no progress and does not fail. An
  estimate, not a measurement: a 1 MiB batch (the default) with one output
  port leaves at least 4 keys (cut, commit, a part, a release record), and
  at 10 to 200 ms per page of 1000 keys 30 s lists about 150,000 to
  3,000,000 keys, so roughly 40 to 750 GiB of the node's input. Seen:
  `runnel_coordinator_hellos_total{outcome="retry"}` rises after a
  coordinator restart and the node's replicas get no batch. Do: set
  `retention.trimConsumed: true` and give every output port of a parallel
  node a consumer for long runs, or keep such runs shorter
  (`docs/guide/parallel-nodes.md`, "Known limits").
- **Single deletes are slow and stop at a refused key.** On a store
  without batch deletion each paced request of up to 1000 keys is that
  many `DELETE`s, so a large job holds every run's trims and cleanups
  behind it for minutes, and a key the store refuses ends its job there,
  at every pass ("What the store must support"). Seen: `op="delete"`
  observations instead of `delete_many`, the switch's log line, a trim
  point that stalls while a retention deletion runs. Do: use a store with
  `DeleteObjects`.
- **Parallel nodes**: a death report repeated after a coordinator restart
  for a pod whose batch has since been trimmed counts against the node,
  once for each such report, though the failure was charged to the batch
  before the trim. Several such reports in one operator pass, or without
  a batch committed between them, add up: `maxRestarts + 1` of them (4
  with the default `maxRestarts: 3`) fail the node though none was its
  fault (`docs/guide/parallel-nodes.md`, "Known limits").
- **Queues.** The limits that concern operators, each explained in
  `docs/guide/queues.md`, "Known limits":
  - a key whose record has just expired answers `busy` for roughly 10 to
    20 minutes with the shipped `--queue-sweep` and `--store-timeout`, and
    a push answered `busy` may still have created its item, which, unless
    the old record's cleanup removes it, starts at a sweep that repairs
    the index once no marker of its key stands: one to two hours with the
    default `--queue-sweep`. Seen: items refused as `busy` in the tool's output, never
    in a metric;
  - the cleanup of expired items is safe only while no coordinator is
    frozen (a suspended VM) for longer than the gap (2.5 minutes by
    default) in the middle of deleting an item, and while the store does
    not carry out a request long after the client gave up on it. Do: do
    not suspend coordinator VMs; keep `--store-timeout` above the store's
    real worst case;
  - `maxConcurrent` can be exceeded briefly: during an operator hand-over
    with two operators dispatching, and by one run per lease a
    coordinator crash interrupted between two writes (both read from the
    code; no test shows either);
  - when a sweep first saw an expired item gone, and when it first found
    a Queue absent, is remembered in the sweeping coordinator's memory: a
    restart of that coordinator, or a membership change that moves the
    namespace to another, starts both counts again, which lengthens a
    `busy` window by a pass or two and delays the deletion of a gone
    Queue's storage by up to two of the passes that repair the index
    (about two hours with the defaults);
  - `--queue-sweep=0` deletes nothing: finished items are remembered for
    ever and the storage of deleted Queues stays.
- **Lost nodes** (see "Running on preemptible nodes"):
  - a pod on a dead node that Kubernetes never marks for deletion (a
    toleration of `unreachable` or `not-ready` without
    `tolerationSeconds`) is never replaced: the operator has no timeout
    for a running pod. Seen: a node of the run `Running`, its pod on a
    `NotReady` Node, no progress. Do: always set `tolerationSeconds`;
    delete such a pod by hand;
  - the pod of an unreachable node stays in the API, `Terminating`, until
    the node returns or someone deletes it; Runnel never deletes by force;
  - restarts that do not count have no limit, by design. A program that
    takes its own node down (exhausts the machine so that the kubelet
    dies, for example) is restarted for ever, slowed only by the backoff
    of at most `--backoff-max` (2 minutes by default). Seen:
    `runnel_node_restarts_total{counted="false"}` rising for one node. Do:
    alert on it and cancel the run;
  - a container runtime that reports a container lost with its node as an
    ordinary error (reason `Error`) rather than `Unknown` makes that loss
    count against `maxRestarts`. The rule was verified on containerd 2.2
    only. Seen: a counted `exit` restart, exit code 255, right after the
    node restarted;
  - a `batchTimeout` shorter than a recovery charges a failure to the
    batch a lost replica held, and an `itemTimeout` shorter than the
    item's work plus a recovery costs the item an attempt (it counts from
    the Run's creation);
  - the tests have one worker node: a replacement pod starting on another
    node of the pool was not exercised; replacements waited, Pending,
    until the same node came back;
  - a replacement pod that cannot be scheduled (no capacity in the pool)
    waits, Pending, without a deadline: the operator shows the
    scheduler's reason as the node's message and never gives up on it.
    A plain Run then waits for ever; only a queue's `itemTimeout` ends it
    (the Run is cancelled and the item charged an attempt);
  - once a replacement is scheduled on a fresh node, an image that keeps
    failing to pull (`ErrImagePull`, `ImagePullBackOff` and the like) for
    longer than the operator's `--pull-deadline` (5 minutes by default,
    counted from the first failed pull; a pull that is only slow never
    counts) fails the node for good, and the run with it. A pull that
    failed once and is then retried for longer than the deadline is given
    up on too, since the kubelet reports the old failure until the retry
    ends: raise it for images of many gigabytes on a slow registry, with
    `runnel install --pull-deadline 30m` (at least `1m`). Give the flag on
    every `runnel install`: the installer does not remember flags, and one
    without it puts the default back. Do not edit the operator's Deployment
    by hand for it: the next install that changes anything (or one with
    `--reapply`) stops at a conflict or, with `--force-conflicts`, undoes
    the edit. Images must be pullable from the preemptible pool;
  - the coordinator notices a dead replica's connection by TCP keepalive,
    about 2.5 minutes, before the lease grace starts. It can take longer
    if the coordinator was sending to the replica when the machine died;
    not measured. Until then the batch stays held unless a newer pod of
    the slot connects;
  - no PodDisruptionBudget is shipped for the operator or the
    coordinator's Deployment (`deploy/README.md`, "Scale the coordinator"); add one
    if the stable pool is drained for upgrades.

## Platforms

The shim builds for Linux and macOS only (it needs process groups and
`wait4`); node pods run it on Linux. The operator and the coordinator do
not import it and build for any platform Go supports, so a developer can
run the operator on Windows against a test cluster.
