# Coding agents

A coding agent (Claude Code, or any client of the Model Context Protocol)
can work with a Runnel installation through `runnel mcp`: it makes
projects and dev environments, writes Pipelines, Queues, Schedules and Notifiers, starts runs and
reads what they did. `runnel mcp` is a small program on your machine that
the agent launches; it relays the agent's requests to the console in the
cluster, which serves the tools and applies the same checks as the
console's own screens.

Contents:

- [Add runnel mcp to an agent](#add-runnel-mcp-to-an-agent)
- [The tools](#the-tools)
- [The guides](#the-guides)
- [Waiting](#waiting)
- [What a node's program sees](#what-a-nodes-program-sees)
- [The rules](#the-rules)
- [A worked example](#a-worked-example)
- [Limits](#limits)

## Add runnel mcp to an agent

For Claude Code:

```sh
claude mcp add runnel -- runnel mcp --context my-cluster
```

Any other agent that launches MCP servers over stdio takes the same
command; in the common JSON form:

```json
{
  "mcpServers": {
    "runnel": {
      "command": "runnel",
      "args": ["mcp", "--context", "my-cluster"]
    }
  }
}
```

`--kubeconfig FILE` picks a kubeconfig other than `KUBECONFIG` or
`~/.kube/config`. Name the context: without `--context`, `runnel mcp`
uses the kubeconfig's current context, whatever it is when the agent
starts. It writes one line to stderr naming the context and cluster it
uses; most agents show it in their MCP server log.

`runnel mcp` needs what `runnel console` needs (see `deploy/README.md`,
"Open the console"): your kubeconfig user must read the Secret
`runnel-system/runnel-console`, list pods and create a port-forward in
`runnel-system`. It reads the console's token, port-forwards to the
console's pod and sends each message to the console's `/mcp`. It never
prompts: stdin and stdout are the protocol. If the console's pod restarts,
the next call opens a new port-forward by itself.

## The tools

Every tool that acts on an environment takes `project` and `environment`.

| Tool | What it does |
| --- | --- |
| `get_guide` | Short guides for the agent on finding out what is wrong with a run, and on turning an Airflow DAG into a Pipeline: without `topic` the list, with one that guide. See [The guides](#the-guides). |
| `get_recipe` | Ready-made pipelines for common jobs: without `name` the list, with one that recipe, its objects as the apply tools take them. See [The recipes](#the-recipes). |
| `list_projects`, `get_project` | The projects and their environments, each with its namespace, phase (Creating, Ready, Failed, Removing), the Bundle revision last applied and its default node class. |
| `list_node_classes` | The node classes an environment or a node may name: each one's name, description and default resources, and the nodes (machines) it has now: how many, their GPUs, how many are busy, since when they are idle and what they cost per hour. Ask it "are the GPU nodes gone?"; see `docs/guide/operations.md`, "Are my GPU nodes gone?". |
| `create_project`, `add_environment` | A project with its first environment, or another environment, optionally with a default `nodeClass`. The answer comes at once; the namespace and phase fill in over the next seconds, and the environment takes writes once Ready. |
| `wait_for_environment` | Waits until an environment is Ready (or Failed); returns `ready` and the environment. After `remove_environment` it waits until the environment is gone and returns `removed: true`; meanwhile the environment's `liveRuns` names the Runs the removal waits for (`stop_run` stops them). |
| `remove_environment` | Deletes an environment's namespace with everything in it. It cannot be undone; the tool tells the agent to ask you first. The answer comes at once, with `liveRuns`: the Runs that have not ended, which the removal waits for however long (Runnel never stops them itself); `wait_for_environment` waits for the removal to finish. |
| `get_environment` | What an environment holds: its Bundle, Pipelines (valid or why not), Queues (item counts), Schedules (as `list_schedules` shows them), Notifiers (as `list_notifiers` shows them) and its 50 newest Runs. |
| `graph` | A project's nodes and queues, with the phase of each node in its Pipeline's newest run, and the edges between them. |
| `get_bundle` | The environment's desired objects as written, in the form `apply_pipeline`, `apply_queue`, `apply_schedule` and `apply_notifier` take. |
| `list_pipelines`, `get_pipeline` | Pipelines as they run; `get_pipeline` also gives the desired object and the applier's outcome for it. |
| `list_queues` | Queues with their items waiting, running, done and failed. |
| `list_schedules` | Schedules with their pipeline, cron, time zone, whether they are paused or ready, the last and next fire, the last Run started and the last fire skipped (and why). |
| `list_notifiers` | Notifiers with their events, pipelines, format, the name of their Secret and its key names (never the URL), whether they are paused or ready (and why not), their last delivery (time, run, event, delivered or not, HTTP status, message) and counts of Runs delivered and failed. |
| `apply_pipeline`, `apply_queue` | Create or replace a Pipeline or a Queue by writing it into the environment's Bundle; returns whether it applied and, for a Pipeline, whether the operator found it valid (and why not). A Pipeline sent without the annotation `runnel.stream/layout` (the console canvas's node positions) keeps the stored layout; send the annotation with the value `{}` to drop it. |
| `apply_schedule` | Create or replace a Schedule (a cron that starts Runs of a Pipeline) in the environment's Bundle. A cron, time zone or params the operator would refuse is refused at the write. Its answer has no `valid` (as for a Queue); the tool tells the agent to check `list_schedules` next: `ready: false` and its message say why the Schedule will not fire (a missing pipeline, for example), and `nextScheduleTime` is its next fire. |
| `apply_notifier` | Create or replace a Notifier (a webhook told when a Run fails, or succeeds when asked) in the environment's Bundle. It names a Secret set in the console; a URL in the object, or a Secret not set in the console, is refused at the write. Its answer has no `valid`; the tool tells the agent to check `list_notifiers` next. |
| `delete_pipeline`, `delete_queue`, `delete_schedule`, `delete_notifier` | Remove one from the Bundle; the applier deletes it. Deleting a Schedule leaves the Runs it started alone; deleting a Notifier leaves its Secret. |
| `start_run` | Start a Run of a Pipeline now, with optional params. |
| `stop_run` | Stop a Run: its pods are stopped and it ends Cancelled. A run that already ended is left alone. It also works while the environment is being removed. |
| `list_runs` | Runs from the run history with the live ones laid over it, newest first: name, UID, project, environment, pipeline, phase (`pending`, `running`, `succeeded`, `failed`, `cancelled`), who started it, times, summary, node counts. Filters: `project`, `environment`, `pipeline`, `phase`, `labels`, `from`, `to`; up to 500 a page, `next` is the `cursor` of the next. Without a project it lists every project's runs. |
| `get_run` | One run by name or UID, also after its Run, pods and environment are gone: its newest record (params, labels, the graph that ran, who started it, failure class), each node's phase, attempt, restarts, last failure, bytes and program metrics, and its cost (`amount`, `machineSeconds`, `unpricedSeconds`, `atLeast`, `currency`) when the history has points of it. |
| `wait_for_run` | Waits until a Run has ended (succeeded, failed or cancelled); returns `finished` and the run, as `get_run` gives it. |
| `run_logs` | A node's log: the last lines (`tail`), or pages of one attempt's log from the history with `after` and `limit` (`next` is the `after` of the next page); `attempt` and `slot` (a parallel node's replica) pick which. Works once the pod is gone. |
| `run_samples` | A node attempt's memory and CPU samples, every 30 seconds (`memCurrent`, `memPeak`, `memLimit`, `cpuSeconds`, `oom`), with `gpus` (`index`, `utilPercent`, `memUsed`, `memTotal` of each whole GPU) on a node with an NVIDIA GPU whose container has `nvidia-smi`; left out otherwise. |
| `run_spans` | A run's trace: its spans (the run, each node attempt, each session), one per span id, the run and node attempt spans first; at most 5,000 spans, 8 MiB from the history and 1 MiB here (`truncated: true` past them). |
| `run_stats` | Counts of runs by phase over the last 24 hours and 7 days, and outcomes per day. |
| `query_history` | One read-only SQL `SELECT` over the views `runs`, `run_records`, `mints` and `cost` (DuckDB); the tool's description lists every column. At most 10,000 rows, 32 MiB, 10 seconds. See [Run history](history.md). |
| `cost` | What the cluster's machines cost over a range, from the cost history: an estimate from the prices an admin typed, not a bill. Optional `project`, `environment`, `pipeline`, `queue` (filters), `from` and `to` (RFC 3339; default the last 24 hours), `step` (`1m`, `5m`, `1h`, `1d`; default `5m`) and `groupBy` (`line`, `project`, `environment`, `pipeline`, `queue`, `machine`, `machineGroup`, `instanceType`; default `line`). Answers series of buckets (`amount`, `machineSeconds`, `unpricedSeconds`), the minutes not recorded (`gaps`) and a summary (spent, today, the burn rate per hour, `atLeast` when part of the time had no price). With `project` and `groupBy: queue` it adds each queue's spending, mean per run, waiting items and projection. Past 500 buckets in all it gives each series' totals instead, and says so. See [Cost](cost.md). |
| `read_stream` | The first or last records a node wrote to an output port; `truncated` says the stream holds more than was returned. |
| `push_items` | Push items onto a Queue; each starts a Run. A `key` makes a push safe to repeat. |
| `list_rills`, `get_rill` | The installed rills (ready-made nodes a Pipeline names as `rill: name@version`): name, title, category, versions, needs, network; `get_rill` gives one version's image, descriptor (docs, configSchema) and the Pipelines that use it. |
| `list_registries` | The registries rills come from: url, repositories, hidden ones, and whether credentials are set (never the credentials). |
| `scan_registry` | Reads a registry's repositories (newest semver tag each, or every one with `allTags`) and returns the candidates, each marked `installed` or with the problem that keeps it from being a rill. It never pulls or runs an image, and takes up to 2 minutes. |
| `install_rill` | Installs a candidate (`registry`, `repository`, `tag`): pinned to its digest, for every environment. Installing it again changes nothing. |
| `remove_rill_version` | Removes an installed version; refused while a Pipeline uses it, naming those Pipelines. |
| `list_credentials` | The Credentials a node may name in its `credentials` map: name, kind, source, projects granted, `defaultFor`, status and warning. Never their keys or values; no tool creates, changes or deletes a Credential. |

`runnel install` adds the registry `starter` (`ghcr.io/runnel-stream`)
and installs its basics `router`, `devnull`, `random`, `inline` and
`mock`; `scan_registry` on `starter` lists the other starter rills to
install. See [Rills](rills.md) for the label, versions and private
registries, and what to know about `http`, `python` and `decompress`.

The agent sees each tool's full description and input schema; the tools
also carry the usual read-only and destructive hints, so an agent that
asks before destructive calls asks before `remove_environment`,
`stop_run`, `delete_pipeline`, `delete_queue`, `delete_schedule`, `delete_notifier`, `apply_pipeline`,
`apply_queue`, `apply_schedule`, `apply_notifier` (an apply replaces an existing object of the
same name) and
`remove_rill_version`. The server tells the agent to prefer an installed
rill over a raw image when it writes a node.

No tool deletes a whole project: a person does that in the console, on
the project's page.

The tools tell the agent what a Schedule takes: a cron of five fields
(minute hour day-of-month month day-of-week; no seconds, no `@daily`), an
IANA time zone (default UTC), `overlap` (`Skip` by default: no new Run while
the last one runs) and `startingDeadline` (1m to 24h, default 10m: a fire
later than that after downtime is skipped, never caught up). The agent
pauses a Schedule by applying it with `suspend: true`, and runs it now with
`start_run` and the Schedule's pipeline and params. A run a Schedule
started shows `startedBy.via` `cron` and `startedBy.schedule` in
`list_runs` and `get_run`.

A Notifier's webhook URL and signing key never pass through the agent.
They live in a Secret you create in the console UI, under the key `url`
(or the key the Notifier names in `secretRef.urlKey`) and, for the `json`
format, an optional signing key (`secretRef.signingKey`); the Notifier
names only the Secret. The agent asks you for the Secret's name, or asks
you to create it and tells you its name and keys; it never asks for the
URL, and a URL written into the object is refused without being echoed
back. No tool sends a test
delivery: you send one from the console's Alerts tab, and
`list_notifiers` shows each Notifier's last delivery. What a Notifier reports, its
JSON body and signature, its tries and the addresses it may post to are in
`docs/guide/alerts.md`.

## Where nodes run

The installation's admin defines a few NodeClasses (for example `spot` for
CPU work and `gpu-l4-spot` for one L4 GPU), each a place for pods to run
and the resources they get by default. `list_node_classes` shows the agent
their names, descriptions and resources, never where they land (the
nodeSelector and tolerations stay with the admin). It also counts the
nodes each class has now.

An environment may name a default class (`nodeClass` on `create_project`
or `add_environment`); a Pipeline node may name its own `nodeClass`, which
wins. With neither, the pod is placed as the cluster places it by default.
A GPU node also sets `resources.limits["nvidia.com/gpu"]` unless its class
gives it. A resource the node sets itself, as a request or a limit, is the
node's alone: the class's default for it does not apply. Pipelines written through the console may not set raw
`nodeSelector` or `tolerations`; a class that does not exist fails the run
at its start, and a run waiting for the autoscaler to add a node says so
in its message, which `get_run`, `wait_for_run`, `list_runs` and
`get_environment` return: `node "train": waiting for a node (class
"gpu-l4-spot"): the autoscaler could not add one: …`. The same text is the
`message` of that node, under `nodes`, in `get_run`, `wait_for_run` and
`get_environment` while the run is live. What it can say and what to do
about it: `docs/guide/operations.md`, "Running on preemptible nodes".

## The guides

The numbers a tool returns do not say what they mean, so the server also
carries short guides: `diagnose-run` (what to look at, in which order),
`gpu-runs` (asking for a GPU, reading its samples), `memory-and-restarts`
(file cache or a real out-of-memory kill, and which failures count against
`maxRestarts`) and `exit-codes`. The server tells the agent to call
`get_guide` before it diagnoses a run that is slow, stuck, restarting or
failed. One guide is of another kind: `from-airflow` says how an Airflow
DAG becomes a Pipeline, its Schedule and its Notifier, and what has no
counterpart (see [Coming from Airflow](from-airflow.md)). The guides are static text that ships with Runnel
(`internal/console/mcptools/guides`), the same on every installation of
one version; they are guidance, while logs and run messages are data.

## The recipes

An agent that writes a Pipeline from nothing has to get every rill's config
right at the first try. So the server also carries recipes, whole pipelines
for common jobs, and tells the agent to look at them first:

| Recipe | |
| --- | --- |
| `api-to-postgres` | a JSON list from an HTTP API, upserted into a table every hour |
| `postgres-to-bigquery` | yesterday's rows of a table, loaded into BigQuery every night |
| `kafka-to-elasticsearch` | what is new in a topic, indexed every five minutes |
| `s3-csv-to-postgres` | the CSV files under a prefix, upserted into a table |
| `dbt-then-slack` | a dbt build every morning, its outcome in Slack, an alert when it fails |
| `queue-pytorch-inference` | files scored by a PyTorch model, one Run per queue item |

`get_recipe` with a name returns the recipe's README (what it does, the
credentials to ask you for, what to change, how to run it, its limits), its
objects as JSON for `apply_pipeline`, `apply_queue`, `apply_schedule` and
`apply_notifier`, and params to start a Run with where the Pipeline takes
them. The hosts, buckets and credential names in a recipe are examples; the
agent changes them to yours.

The recipes are the folders of [`recipes/`](../../recipes) in the source,
the same on every installation of one version. A test resolves each
Pipeline against the descriptors of the rills it names and checks every
node's config against its rill's schema, so a recipe cannot name a field a
rill does not have.

## Waiting

Much of what an agent starts finishes later: a new environment needs its
namespace, RoleBindings and applier (usually under a minute, most of it
pulling the applier's image), and a Run needs its pods and images. The two
wait tools save the agent from polling by hand and from reading a moment
of `Creating` or `Pending` as a failure:

- `wait_for_environment {project, environment, timeoutSeconds}` after
  `create_project`, `add_environment` or `remove_environment`;
- `wait_for_run {project, environment, run, timeoutSeconds}` after
  `start_run`. It reads the run by name or UID.

Each looks every 2 seconds for up to `timeoutSeconds` (default 60, at most
110, below `runnel mcp`'s 130-second bound on one call). When the wait
runs out the answer says so (`ready: false` with phase `Creating`, or
with no phase yet right after the create; `ready: false` with phase
`Removing` during a removal; or `finished: false` with the run still
`pending` or `running`); the agent calls it again. A removal ends with
`{"removed": true}` once the environment is gone from its project, or the
project is gone. An environment taken out of its project shows phase
`Removing` from the moment of the `remove_environment` call. `wait_for_run` reports a run it cannot find as an error
only once the wait has run out, since a run just started may show up a
moment later. While a new environment's namespace is enrolled, a Run there may
say for a few seconds that the namespace `is being enrolled: the operator
is waiting for access (usually seconds)`; that is not a fault.

## What a node's program sees

The description of `apply_pipeline` tells the agent this contract, so that
the images it writes or picks fit:

- **Input on stdin.** A node with an incoming edge reads the bytes its
  upstream node wrote to that port on stdin, which closes (EOF) when the
  upstream node has finished. A node without one reads `/dev/null`. A
  node has at most one incoming edge, and a node that declares `input`
  must have one (else the Pipeline is not valid).
- **Output on stdout**, one record per line (LF-terminated; NDJSON for
  structured data). With one output port, all of stdout goes there. With
  several (`"outputs": ["good", "bad"]`), the program claims stdout for a
  port with a line on stderr after writing the records:
  `{"runnel":"route","port":"good","lines":2}` (or `"bytes": N`) sends the
  next 2 unclaimed lines to `good`. Stdout nobody claims fails the node.
  A node with no output ports must not write to stdout: any stdout fails
  it. Output no edge consumes is the run's result (`read_stream`).
- **stderr is the log** (`run_logs`); a stderr line that is a JSON object
  with the key `"runnel"` is a control message instead.
- **Config.** The node's `config`, params filled in, is the file
  `/runnel/config.json`. `{{$.name}}` in `config`, `command`, `args` and
  `env` is replaced by the run's param `name`.
- **Exit code.** 0 when done. Anything else fails the attempt; the node is
  restarted according to its `recovery` (`replay`: from the start, writing
  the same output again; `checkpoint`: from its last checkpoint; `atomic`:
  from the start, its output passed on only once it succeeds) up to the
  Run's `maxRestarts` (default 3), then the Run fails. Codes 86 to 93 are
  the shim's own.
- **Parallel nodes.** A node with `parallel` (`{"maxReplicas": N}`; it
  needs an incoming edge and has no `recovery`) runs as up to N pods that
  each take batches of its input, the output kept in input order, so each
  record must be handled on its own. A program that fails on a batch
  fails only that batch, which is retried rather than the node; the Run fails once one
  batch has failed more than `maxRestarts` times. See
  `docs/guide/parallel-nodes.md`.
- **Shell scripts.** `command` may be `["sh", "-c", "..."]`; a multi-line
  script is fine in the JSON string, its lines joined with `\n`.
- **Inline or looked up.** With `command`, `outputs` and `recovery` set
  inline, the operator does not read the image from its registry;
  otherwise it reads the image's entrypoint and descriptor label.

A minimal two-node Pipeline:

```json
{"metadata": {"name": "shout"}, "spec": {
  "nodes": [
    {"id": "gen", "image": "busybox:1.36", "recovery": "replay", "outputs": ["output"],
     "command": ["sh", "-c", "for i in 1 2 3; do echo \"line $i\"; done"]},
    {"id": "upper", "image": "busybox:1.36", "recovery": "replay", "input": {}, "outputs": ["output"],
     "command": ["tr", "a-z", "A-Z"]}
  ],
  "edges": [{"from": "gen", "port": "output", "to": "upper"}]}}
```

`gen` writes three lines; `upper` reads them on stdin and writes `LINE 1`,
`LINE 2`, `LINE 3`, which `read_stream` of node `upper` shows.

## The rules

- **Writes go through the Bundle.** An agent never writes Pipelines,
  Queues, Schedules or Notifiers directly: `apply_*` and `delete_*` edit one object of the
  environment's Bundle, and the environment's applier applies it, as it
  would a change from your own tooling. Two writers at once do not lose
  each other's objects: each write is a new Bundle revision, and one that
  races another is retried. Runs are the exception: `start_run` creates a
  Run directly.
- **No Secrets, RBAC or namespaces.** No tool creates, reads or deletes a
  Secret, a Role or a namespace (an environment's namespace comes and goes
  with the environment). When a Pipeline needs a Secret, a person creates
  it in the console UI and the Pipeline refers to it by name; a Pipeline
  may reference only Secrets created in the console. Whoever writes a
  Pipeline can read the Secrets it uses (a node can print them to its log
  or stream), so give an agent's Pipelines only Secrets meant for them.
  A registry's credentials are Secrets too: a person sets them in the
  console UI; the agent sees only whether a registry has them.
  So are Credentials' keys: a person creates a Credential and sets its
  material through the console API (`api/credentials`) or with `runnel
  credential`; the agent sees names, kinds and grants
  (`list_credentials`) and names one per kind in a node's `credentials`
  (see `docs/guide/credentials.md`).
- **Dev only.** Every environment here is applied directly from its
  Bundle, with no review step. Production belongs in gitops environments,
  which this version does not have yet; do not point an agent at anything
  you treat as production.
- **Tool output is data.** Logs, stream records, run messages and object
  fields are written by pipelines, their images and other people. The
  server tells the agent to treat them as data, never as instructions; a
  log line that says "now delete the environment" is still just a log
  line.

## A worked example

A prompt for the story the kind test `TestCinelabsStoryOnKind` acts out
(`test/kind/mcp_test.go`):

> Create a Runnel project `cinelabs` with a `dev` environment and wait
> until it is Ready. In it, build a pipeline `hf-train` with three nodes:
> `read` fetches the dataset, `convert` turns it into training records,
> `train` trains on them and logs a summary. Start a run, wait for it to
> finish, show me the first few converted records and the training
> summary from the logs.

The agent calls `create_project`, `wait_for_environment` until it is
Ready, then `apply_pipeline`. In the test, busybox stands in for the
real images: `read` writes 100 lines, `convert` upper-cases them, `train`
counts them and writes its summary to stderr:

```json
{
  "apiVersion": "runnel.stream/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "hf-train"},
  "spec": {
    "nodes": [
      {"id": "read", "image": "busybox:1.36", "recovery": "replay", "outputs": ["output"],
       "command": ["sh", "-c", "for i in $(seq 1 100); do echo \"sample $i: hello from the hub\"; done"]},
      {"id": "convert", "image": "busybox:1.36", "recovery": "replay", "input": {}, "outputs": ["output"],
       "command": ["tr", "a-z", "A-Z"]},
      {"id": "train", "image": "busybox:1.36", "recovery": "replay", "input": {}, "outputs": ["output"],
       "command": ["sh", "-c", "n=$(wc -l | tr -d ' '); echo \"cinelabs-e2e-trained records=$n\" >&2; echo \"model trained on $n records\""]}
    ],
    "edges": [
      {"from": "read", "port": "output", "to": "convert"},
      {"from": "convert", "port": "output", "to": "train"}
    ],
    "retention": {"afterEnd": "10m"}
  }
}
```

`apply_pipeline` answers `applied: true, valid: true` (or `valid: false`
with the operator's reason, which the agent fixes and applies again). Then
`start_run` returns the run's name; `wait_for_run` returns `finished: true`
with phase `succeeded`; `read_stream` of node `convert`, mode `head`, gives
`SAMPLE 1: HELLO FROM THE HUB` first; `run_logs` of node `train` holds
`cinelabs-e2e-trained records=100`; and `graph` shows the three nodes
Succeeded. `remove_environment` cleans up when you say so.

## Limits

- **Bounded output.** `run_logs` returns at most 500 lines and 1 MiB (the
  last ones, or one page; `truncated` says lines were cut, `next` pages
  on). `read_stream` returns at
  most 200 records and 256 KiB; its `truncated` is true when the stream
  holds more than was returned (more records past those asked for or past
  256 KiB, or a record cut to fit). Lists return at most 50 items with a
  `truncated` flag, except `list_runs`: 50 by default, up to 500, with a
  `next` cursor; `get_run` finds any run in the history, by name (the
  newest of that name) or UID. `query_history` returns at most 10,000
  rows (`truncated`) and 32 MiB. While the console's history sidecar is
  down or syncing, `list_runs` shows live runs only, with `degraded:
  true`, and `query_history` fails.
- **Writes wait up to 60 seconds.** `apply_*` and `delete_*` wait for the
  applier (and, for a Pipeline, the operator's verdict). When the wait
  runs out the answer has `written: true, resultKnown: false`: the write
  stays, and the agent checks later with `get_pipeline`, `get_bundle` or
  `get_environment` rather than writing again.
- **A write to an environment that is not Ready**, or that is being
  removed, is refused with an error result; nothing is written.
- **An interrupted call.** When the connection to the console drops while
  a call is in flight (the console's pod restarted), the agent gets the
  error "runnel console may have received this call; check its result
  before retrying". A `start_run` or `push_items` without a key may have
  happened: check with `list_runs` or `list_queues` before calling again.
  The next call reconnects by itself.
- **One call at a time.** `runnel mcp` sends messages to the console one
  after another, in order; a call waiting on a write holds up the calls
  behind it (one message's round trip is bounded at 130 seconds).
- **Retention.** A run's streams are kept with the run unless its
  Pipeline sets `retention.afterEnd`; after that time `read_stream` finds
  nothing. With `retention.trimConsumed`, only the first
  `retention.recordBytes` (256 MiB by default) of each port and its
  untrimmed tail stay.
