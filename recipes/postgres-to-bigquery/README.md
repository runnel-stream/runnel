# PostgreSQL to BigQuery
Loads one day's rows of a PostgreSQL table into a BigQuery table, every night for the day before.

`start` → `read` (sql, mode `query`) → `load` (bigquery, mode `load`).

## Objects

- Pipeline `postgres-to-bigquery`
- Schedule `postgres-to-bigquery-daily`: 01:30 UTC, and up to 6 hours late.
  Its `fireParams` give each Run the day before the fire as `day`. Apply
  it last, or leave it out.

## Credentials to ask the user for

| Name | Kind | Keys or rights |
|---|---|---|
| `shop-db` | static | `password` of a database user that may read the table; `hosts`: the database server the login is for, `host:port`; `ca` when the server has a private certificate authority |
| `warehouse` | gcp | a service account with **BigQuery Job User** on the project and **BigQuery Data Editor** on the dataset |

## What to change

- `read`: `host`, `database`, `user`, and the query: its columns, its
  table, and the column of the day.
- `load`: `project`, `location`, `dataset`, `table`, and `schema`, one
  entry per column of the query in BigQuery's types. `numeric` columns
  arrive as strings, which `NUMERIC` takes.

## Run it

`apply_pipeline`, `start_run` with `{"day": "2026-12-26"}`, `wait_for_run`. The log of
`load` says how many rows the job loaded. Then `apply_schedule`.

## Limits

- The load is one job: all rows or none. A load costs nothing; storage
  does.
- **A second Run for the same day appends the same rows again.** Delete
  the day's rows in BigQuery first. Replacing the day's partition
  (`orders$YYYYMMDD` with `writeDisposition: truncate`) would make it
  safe, but `day` has dashes and the partition's name has none.
- A day without a Run is not made up for: start a Run with that `day`.
- The day is a UTC day. For another zone change `timeZone` of the Schedule
  and both `AT TIME ZONE` of the query.

## Tested

**Not run end to end yet.** A test checks the Pipeline against the config
schemas of its rills, which finds a wrong field or value, not a wrong type
in the load. The `sql` and `bigquery` rills are each tested on their own.
