# Coming from Airflow

How an Airflow DAG becomes a Runnel Pipeline: what maps to what, one DAG converted, and what has no counterpart yet.

You can do the conversion by hand with this page, or hand the DAG file to a
coding agent connected with `runnel mcp`. The agent reads the same rules
from the server (`get_guide`, topic `from-airflow`), so it does not need
this page pasted in.

## What differs

An Airflow DAG says which task runs after which. A Runnel Pipeline says
where rows go. That changes four things.

- **Edges carry rows.** In Airflow a task hands its result to the next
  through a table, a file or XCom. In Runnel a node writes rows to stdout
  and the next node reads them on stdin. Where two tasks pass data through
  a staging table or a temporary file, the table goes away and the two
  nodes are connected.
- **All nodes of a Run start together.** An edge does not mean "after"
  by itself. The next node sees its input end when the node before it has
  finished, so a node that reads its input to the end before it acts comes
  second without more. `dbt`, `sql` and `bigquery` in `mode: query`, and
  `http` in `mode: source` do not read their input and would start at
  once. Give such a node `startAfterInput: true` (engine 0.3.11 and
  later): its program then starts when the rows on the edge into it have
  ended, and gets none of them. That is Airflow's `a >> b`.
- **A node has at most one incoming edge.** There is no join and no
  `trigger_rule`. An output port may feed several nodes.
- **Retries belong to the Run.** `maxRestarts` is one number for every
  node of a Run, 3 unless the Schedule or Queue says otherwise. There is
  no retry delay to set.

## What maps to what

| Airflow | Runnel |
|---|---|
| DAG | a Pipeline |
| `schedule` | a Schedule: a `cron` of five fields and a `timeZone` |
| `{{ ds }}`, `data_interval_start` | the Schedule's `fireParams` (`date`, `previousDate`, `time`), used in a node's config as `{{$.day}}` |
| `params`, Variables | the Pipeline's params, checked against the JSON schema in `spec.params` |
| `a >> b`, when `b` reads nothing from `a` | an edge from `a` to `b`, and `startAfterInput: true` on `b` |
| `max_active_runs=1` | the Schedule's `overlap: Skip`, which is the default |
| `retries` | `maxRestarts` |
| `on_failure_callback`, `email_on_failure` | a Notifier: a webhook when a Run fails |
| Connection | a Credential. A person creates it; a node names it |
| XCom | the rows on the edge |
| `BranchPythonOperator` | the `router` rill: a port per route |
| `.expand()` (mapped tasks) | a node with `parallel`, or `queue-push` into a Queue: one Run per row |
| `TriggerDagRunOperator` | `queue-push` into a Queue of the other Pipeline |
| Pool | the Queue's `maxConcurrent` |
| `KubernetesPodOperator` | a node with its own `image` and `command` |

| Operator | Rill |
|---|---|
| `BashOperator` | `shell` |
| `PythonOperator` | `python` |
| `SQLExecuteQueryOperator` and the Postgres, MySQL and MsSql operators | `sql` |
| `BigQueryInsertJobOperator`, `GCSToBigQueryOperator` | `bigquery` |
| GCS and S3 operators | `gcs-list`, `gcs-read`, `gcs-write`, `s3-list`, `s3-read`, `s3-write` |
| `HttpOperator` | `http` |
| `SlackWebhookOperator`, `EmailOperator` | `slack`, `email` |
| `SFTPOperator` | `sftp` |
| dbt in a `BashOperator` | `dbt` |
| Kafka, Pub/Sub and SQS operators | `kafka`, `pubsub`, `sqs` |

## One DAG converted

A DAG that builds a dbt project every morning, says so in Slack, and
alerts when it fails:

```python
with DAG(
    "dbt_daily",
    schedule="0 6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "on_failure_callback": alert_slack},
):
    build = BashOperator(
        task_id="dbt_build",
        bash_command="cd /opt/dbt/shop && dbt build --select tag:daily",
    )
    tell = SlackWebhookOperator(
        task_id="tell",
        slack_webhook_conn_id="team_slack",
        message="dbt build finished",
    )
    build >> tell
```

The same in Runnel is three objects. The Pipeline:

```yaml
apiVersion: runnel.stream/v1alpha1
kind: Pipeline
metadata: {name: dbt-then-slack}
spec:
  nodes:
    - id: start
      rill: inline@0.1.1
      config: {value: go}
    - id: models
      rill: dbt@0.1.3
      credentials: {static: warehouse}
      config:
        project:
          git: {url: "https://github.com/runnel-stream/runnel.git", ref: main, subdir: examples/dbt-shop}
        credential: warehouse
        target: {type: postgres, host: warehouse.example.com, database: shop, user: dbt, schema: analytics}
        command: build
        select: ["tag:daily"]
    - id: tell
      rill: slack@0.1.2
      credentials: {static: team-slack}
      config:
        credential: team-slack
        channel: "#data"
        mode: summary
        text: "dbt built {{count}} models and tests; the last was {{last.name}}: {{last.status}}"
    - id: end
      rill: devnull@0.1.0
  edges:
    - {from: start, to: models}
    - {from: models, to: tell}
    - {from: tell, to: end}
```

The Schedule, for `schedule`, `catchup=False`, `max_active_runs=1` and
`retries`:

```yaml
apiVersion: runnel.stream/v1alpha1
kind: Schedule
metadata: {name: dbt-then-slack-daily}
spec:
  pipelineRef: {name: dbt-then-slack}
  cron: "0 6 * * *"
  timeZone: UTC
  overlap: Skip
  maxRestarts: 3
```

The Notifier, for `on_failure_callback`:

```yaml
apiVersion: runnel.stream/v1alpha1
kind: Notifier
metadata: {name: dbt-failed}
spec:
  format: slack
  events: [failed]
  pipelines: [dbt-then-slack]
  secretRef: {name: data-alerts-webhook, urlKey: url}
```

What changed on the way:

- The dbt project is no longer a folder on the worker. The `dbt` node
  fetches it from git at the start of every Run.
- `build >> tell` became an edge that carries rows: `dbt` writes one row
  per model, test and seed, and `slack` in `mode: summary` sends one
  message after the last row. The message can now say how many models
  were built, because it has the rows.
- The two Airflow connections became two Credentials, `warehouse` and
  `team-slack`. The pipeline's author names them and never sees the
  password or the token.
- `dbt` reads no input but needs an incoming edge, so `inline` gives it
  one.

This is the recipe [`dbt-then-slack`](https://github.com/runnel-stream/runnel/tree/main/recipes/dbt-then-slack): its
README says which Credentials to create and what to change.

## What has no counterpart yet

- **A join.** Two branches cannot meet in one node.
- **"After" two tasks.** `startAfterInput` waits for the one node that
  feeds the node. `[a, b] >> c` becomes a chain, `a`, then `b`, then `c`,
  each started after the one before.
- **Catchup and backfill.** A fire that comes later than the Schedule's
  `startingDeadline` is skipped. To backfill, start one Run per day with
  the day as a param.
- **Sensors.** Use a Schedule every few minutes whose first node lists
  what is there (`gcs-list`, `s3-list`, `sftp`, `sql`).
- **A retry delay**, and retries set per task.
- **Operators for systems without a rill**, such as Snowflake and
  Databricks. A `python` node with the vendor's client, or a node with
  your own image, does the work until there is one.

## Ask an agent to do it

With an agent connected ([Connect a coding agent](https://github.com/runnel-stream/runnel/blob/main/docs/guide/connect-agent.md)):

```
Convert dags/dbt_daily.py to a Runnel pipeline in project shop,
environment dev. Read the from-airflow guide first. Tell me what you
could not carry over.
```

The agent asks you for the Credentials, applies the Pipeline, runs it
once with small params, and adds the Schedule and the Notifier when the
Run has succeeded.
