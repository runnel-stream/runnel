# From an Airflow DAG
How to turn an Airflow DAG into a Pipeline with its Schedule and Notifier, and what has no counterpart.

## Read the DAG first

List its tasks, what each reads and writes, the edges, the schedule, the
retries, the connections and the callbacks. Then call `get_recipe` (no name
lists them): a recipe near the DAG is a better start than an empty file.

## What differs

- **Edges carry rows.** A task hands its result to the next through a
  table, a file or XCom. A node writes rows to stdout and the next reads
  them on stdin. Where two tasks pass data through a staging table or a
  temporary file, drop that and connect the nodes.
- **All nodes of a Run start together.** An edge does not mean "after".
  The next node sees its input end when the node before it has finished,
  so a node that reads its input to the end before it acts comes second.
  `dbt`, `sql` and `bigquery` in `mode: query`, and `http` in `mode:
  source` do not read their input and would start at once: for `a >> b`
  where b reads nothing, add an edge a to b and `startAfterInput: true`
  on b. Its program then starts when a's rows have ended and gets none.
  It waits for one node only: `[a, b] >> c` becomes the chain a, b, c.
- **A node has at most one incoming edge.** There is no join and no
  `trigger_rule`. An output port may feed several nodes.
- **A sink** (`gcs-write`, `s3-write`, `queue-push`, `devnull`) has no
  output port and ends its branch. `sql` in `mode: write` and `bigquery`
  in `mode: load` write no rows but keep their port: a node after them
  sees its input end when the load is done.

## The mapping

| Airflow | Runnel |
|---|---|
| DAG | a Pipeline; `apply_pipeline` |
| `schedule` | a Schedule: `cron` of five fields, `timeZone`. `@daily` is `0 0 * * *` |
| `{{ ds }}`, `data_interval_start` | Schedule `fireParams`: `date`, `previousDate`, `time`; in a node's config `{{$.day}}` |
| `params`, Variables | the Pipeline's params (`spec.params` is their JSON schema); Schedule `params` |
| `max_active_runs=1` | Schedule `overlap: Skip` (the default) |
| `catchup`, backfill | none. A fire later than `startingDeadline` is skipped. To backfill, `start_run` once per day with the day as a param |
| `retries` | `maxRestarts` of the Schedule or Queue, for every node of the Run; default 3. No delay setting |
| `on_failure_callback`, `email_on_failure` | a Notifier: a webhook when a Run fails (`apply_notifier`) |
| Connection | a Credential, which a person creates; `list_credentials`, then name it in the node's `credentials` |
| XCom | the rows on the edge |
| `BranchPythonOperator` | `router`: a port per route, an edge from each port |
| `.expand()` (mapped tasks) | a node with `parallel`, or `queue-push` into a Queue: one Run per row |
| `TriggerDagRunOperator` | `queue-push` into a Queue of the other Pipeline; `wait: true` waits for it |
| Pool | Queue `maxConcurrent` |
| Sensor | none. A Schedule every few minutes whose first node lists what is there (`gcs-list`, `s3-list`, `sftp`, `sql`) |
| `KubernetesPodOperator` | a node with `image` and `command` |

## Operators

| Operator | Rill |
|---|---|
| `BashOperator` | `shell` |
| `PythonOperator` | `python` (`packages` for pip) |
| `SQLExecuteQueryOperator`, Postgres, MySQL, MsSql | `sql` |
| `BigQueryInsertJobOperator`, `GCSToBigQueryOperator` | `bigquery` |
| GCS and S3 operators | `gcs-list`, `gcs-read`, `gcs-write`, `s3-list`, `s3-read`, `s3-write` |
| `HttpOperator` | `http` |
| `SlackWebhookOperator`, `EmailOperator` | `slack`, `email` |
| `SFTPOperator` | `sftp` |
| dbt in a `BashOperator` | `dbt` |
| Kafka, Pub/Sub, SQS | `kafka`, `pubsub`, `sqs` |
| `EmptyOperator` | leave it out |

Call `list_rills` for the versions installed and `get_rill` for a rill's
config before writing its node. A transform that reads no input still
needs an incoming edge: give it one from `inline` (`config: {value: go}`).

## Steps

1. Draw the DAG as rows moving: which task makes rows, which changes them,
   which stores them. Tasks that only move data between two systems become
   two nodes, a reader and a writer.
2. A task that only waits for the one before it (load tables, then
   `dbt`) gets the edge and `startAfterInput: true`. Where the DAG has a
   join of two branches that both carry rows, one Pipeline cannot say it.
   Split there: one Pipeline per stage, chained with `queue-push` where
   the first stage ends in rows. Tell the user about the split.
3. Ask the user for the Credentials the nodes need. Never ask for a
   password.
4. `apply_pipeline`, read the verdict, fix what it names. `start_run` with
   small params, `wait_for_run`, `read_stream` of the last node.
5. Then `apply_schedule` and `apply_notifier`.

## Tell the user

- which tasks became which nodes, and which staging tables are gone;
- what has no counterpart here (joins, sensors, catchup, a retry delay);
- that a node which failed runs again from its start: one that calls an
  API or writes to a table must be safe to repeat.
