# Run history

Runnel keeps every Run in the bucket: its record, the graph that ran, its
logs, its memory, CPU and GPU samples, the numbers its programs report, and the
credentials minted for it. A Run in Kubernetes is deleted a day after it
ends (`--keep-ended-runs`), and an environment's namespace goes with the
environment, but its history stays and is read the same way: in the
console, through the MCP tools, with `runnel runs`, and with SQL.

- [What is kept](#what-is-kept)
- [Reading it](#reading-it)
- [The views and SQL](#the-views-and-sql)
- [Layout in the bucket](#layout-in-the-bucket)
- [How long it is kept](#how-long-it-is-kept)
- [Limits](#limits)
- [When something is down](#when-something-is-down)
- [Metrics](#metrics)

## What is kept

**A run record** (JSON, schema `v: 1`) for every Run, written by the
operator through the coordinator: when the Run is made (`pending`), on
every phase change of the Run or of one of its nodes, every 60 seconds
while it has not ended, and once at its end with `final: true`. A *full*
record (`full: true`: the first, the last, and one now and then) also
holds the params, the frozen pipeline spec and the resolved nodes (the
image actually run, the rill, the credentials chosen); the others are
slim: phase, message, times and nodes. A record holds:

| Field | What |
|---|---|
| `uid`, `name`, `namespace`, `project`, `environment` | which Run, and where; `project` and `environment` stay after the environment is removed |
| `pipeline`, `pipelineGeneration` | the Pipeline it ran, at which generation |
| `phase`, `message`, `summary` | `pending`, `running`, `succeeded`, `failed` or `cancelled`; the Run's message; one line written at the end ("Imported 20,812 rows · 953 KB · in 2h 14m") |
| `params` | the run's params, sensitive values written `***` (see [Sensitive values](#sensitive-values)); the program still gets the real values |
| `labels` | the Run's labels |
| `pipelineSpec`, `resolved` | the graph that ran (full records), sensitive config values written `***` |
| `startedBy` | `{via, queue, item, parentRun, schedule}`: `via` is `console`, `mcp`, `cli`, `queue`, `run`, `cron` or `kubectl` (the console has one shared token, so no person is recorded); `schedule` is the Schedule that started a `cron` run |
| `createdAt`, `startedAt`, `endedAt`, `recordedAt` | the Run's times; `recordedAt` is when this record was written |
| `failureClass`, `failedNode` | at the end of a failed run: `oom`, `timeout`, `error`, `cascade` or `start`, and the node |
| `nodes[]` | per node: `id, phase, attempt, restarts, lastFailure, inputBytes, lagBytes, ports[{name, bytes, sealed}], batches, replicas, metrics{name: value}, startedAt, endedAt` |
| `final`, `full` | the record written at the end; a record with the heavy fields |

**A run's spans** (NDJSON, schema `v: 1`): its OpenTelemetry trace, kept
with or without an outside collector. The operator's `run` span and its
`node attempt` spans, which the operator sends to a coordinator
(`POST /v1/history/spans`, OTLP/HTTP protobuf, the operator's token
only), and the coordinator's own `session` spans. Each coordinator
replica buffers the spans it takes and writes them per run, every 5
seconds or at 256 KiB, as create-only chunks. A span holds `traceId`,
`spanId`, `parentSpanId`, `name`, `start`, `end`, `status`
(`{code: unset|ok|error, message}`), `attrs`, `events[{ts, name,
attrs}]` and `from` (`operator` or `coordinator`). A failed span has the
attributes `error.type` (the run's failure class for the `run` span; `oom`
or `error` for an attempt) and `error.message`. A span belongs to the run
whose UID its trace id is and to the namespace of its `namespace`
attribute (a Kubernetes namespace name: 1 to 63 characters of `a-z`,
`0-9` and `-`, starting and ending with a letter or digit); a span
without both is dropped. A span sent twice (after an operator restart) is
stored twice and read once; a run that completed more than 15 minutes
before an operator started gets no `run` span (nor attempt spans) from
that operator, so a run whose spans the previous operator did not send
keeps none. Spans that cannot be kept are counted in
`runnel_spans_dropped_total` (the operations guide, "Traces").

A node's `startedAt` and `endedAt` are the Run's `status.nodes[].startTime`
(its first attempt; a restart keeps it) and `completionTime` (it succeeded
or failed, or the run ended while it ran); records written by an operator
older than these fields have neither.

### Sensitive values

A schema marks a value sensitive with `"x-sensitive": true` at any depth:
on a property, on array `items` (every element), or on a `oneOf` option.
A marker under a schema-valued `additionalProperties` masks the field that
holds it, whole. A params schema or a config schema outside the
[allowed subset](rills.md#what-a-config-schema-may-use) masks the whole
params object or the whole config. The same markers work in a pipeline's
params schema and in a rill's config schema.

- **Params.** The values at the marked locations are written `***` in
  `params`; the rest is kept as written. When the whole params object is
  sensitive, or the params cannot be masked, `params` is left out.
- **Node config.** When a Run starts, the operator stores each node's
  sensitive config locations in `status.resolved[].sensitiveConfig`. In the
  record, the value at each location in `pipelineSpec.nodes[].config` is
  written `***`, except a string that is exactly one placeholder
  (`{{$.token}}`): it names a param, it holds no secret. A param named by a
  placeholder in a sensitive config value (`prefix-{{$.token}}`) is masked
  in `params` too. A config that cannot be masked is written `"***"`.
- **Message, labels and node failures.** Every sensitive param value and
  every sensitive config value rendered with the run's params is replaced
  by `***`: a string by its text, an object or array by its JSON text and
  by each string and number inside it, wherever it appears, quoted or
  escaped as Go or JSON quote it, or query-escaped. A value shorter than
  4 characters is masked in a message only where it is the whole message;
  labels are masked at every length. When a node's config cannot be read,
  its secrets cannot be known, so the message, the labels and the failures
  are written `***`. Labels in Runnel's own namespace (`runnel.stream/…`,
  such as the queue, the item and `started-via`) are never masked: Runnel
  writes them, never from a param, and history's label filters and the
  runs list filter on them.

The console's run page and MCP `get_run` show the same masked record; the
environment view and the runs list mask the message, the labels and node
failures the same way, by the sensitive params and config values, Runnel's
own labels kept; for a Run not started yet (no frozen params schema) every
param value counts as sensitive there. The Pipeline object itself, its
Bundle and a downloaded YAML keep config values as written: masking
applies to run records and views, not to the pipeline. For a secret, use
a sensitive parameter or a Secret. A Run started before `sensitiveConfig` existed, and
a record written before it, read as before: their config is not masked.

A Run deleted while it was still running (with `kubectl`, or with its
namespace) gets a final record with phase `cancelled` and message
`deleted`: every Run carries the finalizer `runnel.stream/history` until
its final record is stored (see the operations guide, "Ended Runs and the
history finalizer").

**Logs**: every line a node's program writes to stderr that is not a
control message, and the shim's own lines, per node attempt and replica
slot, each `{seq, ts, node, attempt, slot, level, msg}`. The shim sends
them every 5 seconds or 256 KiB, and at the attempt's end. A line over
64 KiB is cut (`…[truncated N bytes]`), invalid UTF-8 is replaced. The
container log in Kubernetes still gets every line, as before.

**Resource samples**: every 30 seconds per node attempt, from the
container's cgroup: `memCurrent`, `memPeak`, `memLimit` (bytes),
`cpuSeconds`, and `oom` when the attempt ended OOMKilled. They are sent
every 5 minutes and at the attempt's end.

On a node whose container is given an NVIDIA GPU (a limit of
`nvidia.com/gpu`, its own or its class's), each sample also has `gpus`, a
list of `{index, utilPercent, memUsed, memTotal}` (percent 0 to 100, bytes),
one per GPU, at most 16, as `nvidia-smi` in the container says them:

- They are of the whole GPU, whichever process uses it, not of the node's
  program alone.
- `nvidia-smi` is looked for once, in the container's `PATH`, then
  `/usr/local/nvidia/bin` (where GKE mounts it) and `/usr/bin`. Without it
  there is no `gpus`, and nothing fails.
- It runs once per sample, for at most 2 seconds, beside the program. A run
  that fails leaves `gpus` out of that sample; after 5 failures in a row it
  is not run again in that pod.
- A value the GPU does not report is left out. The last sample, taken once
  the program has ended, never has `gpus`, so an attempt shorter than 30
  seconds has none.

**Program metrics**: the `metric` control messages a node's program
writes (`{"runnel":"metric","name":"rows","kind":"counter","value":20812}`), up to 64 names per
node, in `nodes[].metrics` of every record: counters summed over the
node's attempts and replicas, gauges their last value. A node's `rows`
counter feeds the summary line.

**Credential mints**: one audit per mint the broker answers for a
caller that proved who it is, ok or refused (requests with a bad body or
a token not accepted are only counted, `runnel_broker_mint_refusals_total`): `{ts, namespace, run, node, credential, kind, expiry, outcome}`,
`outcome` being `ok`, `refused:<reason>` or `error:<reason>`, as the
broker's audit line (see "Credentials", "Operating the broker"). The
coordinator takes them only from the user its `--broker-user` names (the
broker's service account).

**Cost points**: what the cluster's machines cost, one point per minute
per line per machine (NDJSON, schema `v: 1`), which the operator's leader
meters every minute and sends to a coordinator (`POST /v1/history/cost`,
the operator's token only): a pod of a Run puts its share of the machine
on the line `project` with the Run's project, environment, pipeline,
queue and UID; Runnel's own pods on `system`; a machine kept for Runnel
with nothing on it on `idle`; and each minute the meter ran has one
point `tick`. Each point holds the machine, its price entry, instance
type, spot and zone, the share in machine-seconds and its amount in
micros (absent when the machine has no price). What is counted, the
split and the prices are in [Cost](cost.md).

**Node data** (the streams) is not copied: it stays where it is, under the
namespace's folder, kept as described in "How long it is kept".

Only the coordinator writes to the bucket. The operator sends records and cost points, the
shim sends logs and samples on the connection it already holds (so it can
write history only for its own attempt), and the broker sends mint audits,
each to the coordinator, which writes them create-only.

## Reading it

Every reader shows a live Run as it is in Kubernetes now, and the history
for everything else: a run that has not ended replaces its history row; a
run is found after its Run, pods and environment are gone. A run is named
by its name or its UID; a name is the newest run of that name in the
environment (console names, `pipeline-<unixsec>`, are reused once Runs
are deleted).

**The console** (see "The console"): the runs table, a run's page, its
logs (a live attempt's from its pod, at once; earlier attempts and
finished runs from the history), samples and stats. Its API:

| Route | Does |
|---|---|
| `GET /api/runs?project&env&pipeline&phase&startedBy&label&q&from&to&cursor&limit` | runs, newest first by creation, 50 a page (at most 500); `{runs, next, degraded}` |
| `GET /api/envs/{p}/{e}/runs/{run}` | one run's newest record, its live Run laid over it |
| `GET /api/envs/{p}/{e}/runs/{run}/logs?node&attempt&slot&after&limit&follow&tail` | a live pod's last lines (text) or, with `follow=1`, its lines as they come (server-sent events); otherwise, and with `after` or `limit`, a page from the history: `{source: "history", node, attempt, slot, lines, next}` (`next` is the `after` of the next page) |
| `GET /api/envs/{p}/{e}/runs/{run}/samples?node&attempt&slot&after&limit` | a node attempt's samples |
| `GET /api/envs/{p}/{e}/runs/{run}/spans` | the run's spans: `{spans, truncated}` (below) |
| `GET /api/run-stats?from&to&project` | counts by phase, last 24 h and 7 d, outcomes per day; there is no `cascaded` count: a run depends on no other run, a record's `failureClass` is its root node's (never `cascade`), and no class per node is kept |
| `POST /api/history/query` | `{"sql": "…"}`: SQL over the views (below) |

**MCP** (see "Agents"): `list_runs` (filters: project, environment,
pipeline, phase, labels, from, to; up to 500 a page, with a cursor),
`get_run` (the full record), `run_logs` (the last lines, or pages of an
attempt's log with `after` and `limit`), `run_samples`, `run_spans`,
`run_stats` and `query_history`, whose description lists every view and
column.

**Spans.** A run's spans are read whole, through the coordinator's read
API (`GET /read/v1/history/spans/{namespace}/{uid}`, the console's
service account only): one span per span id (a span written twice is
kept once), the `run` and `node attempt` spans first, then the rest by
start; at most 5,000 spans. Every span of the first 16 MiB of stored
chunks is read; past them, the chunks up to 64 MiB in all are read for
their `run` and `node attempt` spans alone, so those still show on a run
with many sessions, until 5,000 of them are held, and chunks past 64 MiB
are not read. `truncated:
true` when any span was left out or more than 16 MiB of chunks exist. The answer holds the leading
spans within 8 MiB of JSON (`truncated: true` past it), and the console
reads at most 2 runs' spans at once (`429` otherwise). `run_spans` also
cuts the answer to its first spans within 1 MiB.

**The command line**, through the console with your kubeconfig:

```sh
runnel runs list --project cinelabs --env dev --phase failed --from 2026-12-01T00:00:00Z
runnel runs get ingest-1765360800 --project cinelabs --env dev
runnel runs logs ingest-1765360800 --project cinelabs --env dev --node fetch --attempt 1 --all
runnel runs logs ingest-1765360800 --project cinelabs --env dev --node fetch --follow
```

`list` prints the next page's `--cursor` on stderr; `logs --after N
--limit M` pages an attempt's log, `--all` prints all of it. `-o json`
prints what the console answered.

## The views and SQL

The console's pod runs a sidecar, `runnel-query` (DuckDB), that mirrors
`history/runs/`, `history/mints/` and `history/cost/` through the coordinator's read API
(the compacted Parquet once, today's JSON every 5 seconds) and answers
read-only SQL on the pod's loopback; the console finds it at
`--query-url` (default `http://127.0.0.1:8091`). Logs and samples are not
in it: they are read per attempt, through the coordinator's read API,
whose history routes only the user named by the coordinator's
`--console-user` (the console's service account) may call.

| View | Rows |
|---|---|
| `run_records` | every run record, one row per `(uid, recordedAt)` |
| `runs` | one row per run: its newest record, with `params`, `pipelineSpec` and `resolved` from its newest full record |
| `mints` | every credential mint audit |
| `cost` | every cost point, one row per `(ts, line, machine, run)` (a point written twice is read once) |

The columns are the records' JSON names. Timestamps are `TIMESTAMP_NS`
(UTC). `params`, `labels`, `pipelineSpec`, `resolved`, `nodes` and
`startedBy` are JSON text: read them with `json_extract_string`,
`json_extract` or `->>`. A live run is here as of its last record (at most
about a minute old).

The columns of `cost` are `ts` (the minute's start), `line` (`project`,
`system`, `idle` or `tick`), `project`, `environment`, `pipeline`,
`queue`, `run` (the Run's UID), `machine`, `machineGroup` (the PriceList
entry; null when unpriced), `instanceType`, `spot`, `spotLabel`, `zone`,
`machineSeconds` (`DOUBLE`), `amountMicros` (`BIGINT`, millionths of the
currency; null when unpriced, which is not 0) and `currency`. An empty
string is null. `sum(amountMicros)` is a `HUGEINT`, answered as text:
divide it (`sum(amountMicros) / 1e6`) or cast it to `BIGINT`. A minute is
in the view about 15 seconds after it ends. More examples are in
[Cost](cost.md#sql).

```sql
-- The newest runs of an environment, with how long they took.
SELECT name, pipeline, phase, createdAt, endedAt - startedAt AS took
FROM runs WHERE project = 'cinelabs' AND environment = 'dev'
ORDER BY createdAt DESC LIMIT 20;

-- Outcomes per pipeline over the last week.
SELECT pipeline, phase, count(*) AS n
FROM runs WHERE createdAt >= now() - INTERVAL 7 DAY GROUP BY ALL ORDER BY pipeline;

-- Why runs failed.
SELECT failureClass, failedNode, count(*) FROM runs WHERE phase = 'failed' GROUP BY ALL;

-- Runs started by a queue, and the item.
SELECT name, json_extract_string(startedBy, '$.queue') AS queue,
       json_extract_string(startedBy, '$.item') AS item
FROM runs WHERE json_extract_string(startedBy, '$.via') = 'queue';

-- Runs the Schedule nightly started.
SELECT name FROM runs WHERE json_extract_string(startedBy, '$.schedule') = 'nightly';

-- Rows a node's program counted, per run.
SELECT r.name, n->>'$.id' AS node, CAST(n->>'$.metrics.rows' AS BIGINT) AS rows
FROM runs r, unnest(CAST(r.nodes AS JSON[])) AS t(n)
WHERE r.pipeline = 'ingest' ORDER BY r.createdAt DESC;

-- A run's phases over time.
SELECT recordedAt, phase, message FROM run_records WHERE uid = '6f1c…' ORDER BY recordedAt;

-- What each project spent today, overhead apart (an estimate).
SELECT coalesce(project, 'overhead: ' || line) AS project, sum(amountMicros) / 1e6 AS spent
FROM cost WHERE line <> 'tick' AND ts >= CAST(current_date AS TIMESTAMP) GROUP BY ALL ORDER BY spent DESC;

-- Mints refused in the last day.
SELECT ts, namespace, run, node, credential, outcome
FROM mints WHERE outcome <> 'ok' AND ts >= now() - INTERVAL 1 DAY ORDER BY ts DESC;
```

Only one statement runs: a `SELECT` (`WITH … SELECT` included), or
`SHOW`, `DESCRIBE` or `SUMMARIZE` (`DESCRIBE runs` lists the columns).
`EXPLAIN`, `PRAGMA`, several statements and anything that writes are
refused, as decided by DuckDB's own parser. External access is off and
the configuration locked once the views are made, so a query cannot read
a file or a URL. Everyone with console access can read all history.

In the console the same SQL runs on the **History** tab of Cluster
settings ([The console](console.md)).

## Layout in the bucket

All under `<prefix>/history/`, a sibling of the namespace folders, so the
run-data sweep never touches it. Every object is create-only.

```
history/runs/day=YYYY-MM-DD/<uid>/<recordedAt unix-nanos %020d>.json
history/runs/compact/day=YYYY-MM-DD/hour=HH-part-<n>.parquet
history/logs/<namespace>/<uid>/<node>/<attempt %06d>/<slot>/<first-seq %012d>.ndjson
history/logs/<namespace>/<uid>/<node>/<attempt %06d>/<slot>/merged-<first-seq %012d>-<last-seq %012d>.ndjson.zst
history/samples/<namespace>/<uid>/<node>/<attempt %06d>/<slot>/<first-seq %012d>.ndjson
history/spans/<namespace>/<uid>/<coordinator>-<first-seq %012d>.ndjson
history/mints/day=YYYY-MM-DD/<coordinator>-<seq>.ndjson
history/mints/compact/day=YYYY-MM-DD/hour=HH-part-<n>.parquet
history/cost/day=YYYY-MM-DD/<coordinator>-<seq>.ndjson
history/cost/compact/day=YYYY-MM-DD/hour=HH-part-<n>.parquet
history/index/uid/<uid>/<recordedAt unix-nanos %020d>
history/index/name/<namespace>/<name>/<createdAt unix-nanos %020d>-<uid>
history/index/since, history/index/complete
```

`day` is the UTC day of `recordedAt` (of `ts` for mints and cost
points). A cost chunk holds the points of one post of the operator (a
minute's), named by the coordinator replica that wrote it. A span chunk is
named by the replica that wrote it and the sequence number of its first
span, which starts at the replica's start time in Unix nanoseconds, so a
restarted replica never reuses a key. A run that lasts
three days has records in three day folders; its state is its record with
the greatest `recordedAt`.

**Compaction.** Every hour (`--history-compact-interval`, default `1h`;
`0` never), the coordinator replica holding the Lease
`runnel-history-compactor` merges each closed hour of run records into
Parquet, keeping per run the newest record and the newest full record of
that hour, then deletes that hour's JSON; the same for mints and cost points (a
chunk goes to the hour of its newest point, every point of it kept). A crash
between the two leaves both, and readers drop the duplicates by
`(uid, recordedAt)`. An hour is closed 5 minutes after its end. The
coordinator flag `--history-compact-settle` (default `5m`) changes that
for tests only: the kind end-to-end test sets `-1h`, which takes the
current hour for closed and compacts its records at once.

**Log merging.** When a node attempt ends for good (and about every so
often while it runs long), the coordinator that owns the run merges its
log chunks into one zstd object and deletes the chunks
(`runnel_coordinator_deleted_objects_total{reason="history"}`). Readers
accept chunks and merged objects side by side.

**The index.** Beside each full record the coordinator writes an empty
index object by UID and by name, so a run gone from Kubernetes is found
without a query engine (the read API's fallback, which the console's
service account alone may use). Records written before the index existed
are indexed once by the compacting replica (`history/index/complete`
marks it done); until then they are searched for day by day, back
`--history-lookback` (400 days).

## How long it is kept

- **The history itself** (records, logs, samples, spans, mints, cost points, the index) is
  never deleted in this version: no sweep reads `history/`. Retention
  policies for it come later; until then, delete by hand
  (`history/logs/<namespace>/<uid>/` holds one run's logs).
- **A run's data** (its streams and checkpoints) is kept unless its
  frozen pipeline spec sets `retention.afterEnd`: with `afterEnd` unset
  nothing is deleted. With it, the data goes that long after the run ends
  (the operations guide, "A run's retention"). Runs that ended before the
  version that brought history are kept too ("Upgrades", "Runs that ended
  before this version are kept").
- **Trimming.** `retention.recordBytes` (default `256Mi`, `0` turns it
  off) applies only to a pipeline with `retention.trimConsumed: true`:
  the first `recordBytes` of every output port are never trimmed, so the
  start of what a run wrote stays readable. A pipeline without
  `trimConsumed` (the default) keeps its streams whole anyway.
- **Runs in Kubernetes.** A plain Run is deleted 24 hours after it ends
  (`--keep-ended-runs`, on the operator), and only once its final record
  is stored; a Queue's Runs keep their `keepRuns` and wait for their
  final record too. Its history stays.

## Limits

| What | Limit |
|---|---|
| a query | one statement; 10,000 rows (`truncated: true` past them), 32 MiB of answer, 10 seconds; the SQL at most 64 KiB |
| queries at once | 4 run; up to 32 more wait for their turn, at most 5 seconds each (not counted in a query's 10 seconds); past either, `503` |
| the runs list | 50 a page by default, 500 at most; 20 label filters |
| a page of logs or samples (console API) | 500 by default, 1000 at most |
| `run_logs` (MCP) | 500 lines and 1 MiB per call |
| a log line | 64 KiB, cut beyond |
| the shim's log buffer | 4 MiB per attempt while the coordinator cannot take it; the oldest lines are dropped first, with the line `history: dropped N log lines` |
| program metrics | 64 names per node |
| the broker's queues of mint audits | 1000 ok mints, 100 refused or failed; batches of 100, every 10 s |
| a span | 64 attributes (the first in key order), 128 events of 64 attributes each; the name, the status message, event names and every string inside an attribute value cut at 4 KiB; lists and maps inside a value cut to 64 entries and 4 levels deep (deeper ones become `…`); span ids of more than 32 characters dropped |
| a run's spans | 20,000 written per run by each coordinator replica (more are dropped and counted), not counting the `run` and `node attempt` spans, which are never dropped for it; 5,000 shown, read from 16 MiB of stored chunks (64 MiB for the `run` and `node attempt` spans) |
| the operator's span requests | 4 MiB each, 4096 spans each, 262,144 elements each (spans, attributes, events, links and entries of nested lists and key-value lists), values nested at most 8 deep: `413` past any of them, checked before the request is decoded, its spans dropped and counted; 4 at once per coordinator (`503` past them), 5 seconds, not retried |
| the sidecar's cache | the `history-cache` emptyDir, 10 GiB; DuckDB memory 512 MB, spilling to the cache |

**Known limits.** Program metrics live in the memory of the coordinator
that owns the run. A coordinator restart, or the run's ownership moving
to another replica, while the run is going can undercount counter
metrics, and with them the rows in the summary line: what was counted
before the move may be lost. The operator keeps the last value of each
name it has read, so a restart never wipes a metric from the records,
but the counts after it may start again lower.

## When something is down

A history write never fails or slows a pipeline.

- **The coordinator or the bucket is unreachable.** The shim keeps the
  last 4 MiB of log lines and drops the oldest; the coordinator drops a
  chunk it cannot queue or write (`runnel_history_dropped_total`). The
  operator retries run records (the newest wins); a Run being deleted
  waits for its final record for at most 10 minutes from its deletion,
  then its finalizer is dropped anyway (`runnel_history_lost_total`), so Runs and environments
  are still removed. The broker drops mint audits it cannot send
  (`runnel_broker_mints_dropped_total`).
- **The sidecar is down or still syncing.** The runs list and the
  environment view answer from live Runs only, with `degraded: true`;
  `run-stats` counts only Running and Pending; SQL answers `503`. A run's
  page falls back to its live Run.
- **A mint audit batch with an unknown outcome** (a timeout after it was
  sent, any answer but success) is dropped, not sent again: the
  coordinator names each batch it takes, so a resend would be kept twice.
  The audit trail may lose a rare batch, and every loss is counted; the
  broker's audit line is in its log either way.

## Metrics

| Metric | Of | Meaning |
|---|---|---|
| `runnel_history_dropped_total{kind}` | coordinator | log (`kind="log"`) and sample (`kind="sample"`) chunks dropped: its history queue was full, a chunk was invalid, or its write failed after retries |
| `runnel_history_lost_total` | operator | Runs whose finalizer was dropped without their final record stored |
| `runnel_broker_mints_dropped_total{reason}` | broker | mint audits not sent: `full` or `refused_full` (its queue was full) or `failed` (the coordinator did not take the batch) |
| `runnel_broker_mint_refusals_total{reason}` | broker | mint requests refused before the broker knew who asks (`bad_request`, `unauthenticated`): never kept in the history |
| `runnel_coordinator_deleted_objects_total{reason="history"}` | coordinator | log chunks deleted once merged |

Alert on any increase of the three drop and loss counters: each means
history that is missing. Their details are in the operations guide,
"Metrics reference"; rolling the coordinators back past this version has
hazards for retention and lookup (the operations guide, "Upgrades").
