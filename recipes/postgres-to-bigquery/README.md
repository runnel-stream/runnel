# PostgreSQL to BigQuery
Loads yesterday's rows of a PostgreSQL table into a BigQuery table every night.

`start` → `read` (sql, mode `query`) → `load` (bigquery, mode `load`).

## Objects

- Pipeline `postgres-to-bigquery`
- Schedule `postgres-to-bigquery-daily`: 01:30 UTC, and up to 6 hours late.
  Apply it last, or leave it out.

## Credentials to ask the user for

| Name | Kind | Keys or rights |
|---|---|---|
| `shop-db` | static | `password` of a database user that may read the table; `ca` when the server has a private certificate authority |
| `warehouse` | gcp | a service account with **BigQuery Job User** on the project and **BigQuery Data Editor** on the dataset |

## What to change

- `read`: `host`, `database`, `user`, and the query: its columns, its
  table, and the column of the day.
- `load`: `project`, `location`, `dataset`, `table`, and `schema`, one
  entry per column of the query in BigQuery's types. `numeric` columns
  arrive as strings, which `NUMERIC` takes.

## Run it

`apply_pipeline`, `start_run` with no params, `wait_for_run`. The log of
`load` says how many rows the job loaded. Then `apply_schedule`.

## Limits

- The load is one job: all rows or none. A load costs nothing; storage
  does.
- **A second Run for the same day appends the same rows again.** To make
  it safe, load into the day's partition and replace it: set `table` to
  `orders$YYYYMMDD` with `writeDisposition: truncate`. A Schedule cannot
  put the day into a param yet, so that takes a Run started by hand with
  the day.
- A day without a Run is not made up for: start a Run with the query's
  dates changed.

## Tested

**Not run end to end yet.** A test checks the Pipeline against the config
schemas of its rills, which finds a wrong field or value, not a wrong type
in the load. The `sql` and `bigquery` rills are each tested on their own.
