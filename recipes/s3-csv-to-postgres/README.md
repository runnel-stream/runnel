# S3 CSV files to PostgreSQL
Reads the CSV files under an S3 prefix and upserts their records into a PostgreSQL table.

`read` (s3-read) → `parse` (csv-json) → `write` (sql, mode `write`).

## Objects

- Pipeline `s3-csv-to-postgres`, with the param `prefix`: the folder to
  load, such as `exports/2026-12-26/`.

## Credentials to ask the user for

| Name | Kind | Keys or rights |
|---|---|---|
| `data-lake` | aws | a role that may `s3:GetObject` and `s3:ListBucket` on the bucket |
| `shop-db` | static | `password` of the database user; `hosts`: the database server the login is for, `host:port`; `ca` when the server has a private certificate authority |

## What to change

- `read`: `bucket` and `region`.
- `parse`: `columns`, the fields of a record in their order; `delimiter`
  for files that do not use a comma. For one file with a header line, give
  `read` a `key` instead of the `prefix`, and take `header` and `columns`
  out.
- `write`: `host`, `database`, `user`, `table`, `keyColumns`. The table
  must exist and have a unique index on exactly `keyColumns`.

## Run it

`apply_pipeline`, then `start_run` with params such as
`{"prefix": "exports/2026-12-26/"}`, then `wait_for_run`. `run_samples` on
`parse` shows the records.

## Limits

- Every file under the prefix is read, in key order, and joined byte for
  byte: each file must end with a line end and have the same columns.
- Use `decompress` between `read` and `parse` for `.gz` files.
- CSV has no types: every value arrives as text, and the database turns
  it into the column's type. A value that does not fit fails the node.
- A second Run writes the same rows again, which the upsert makes harmless.

## Tested

Run in part by `TestRecipes` in `test/localup`: `parse` and `write` on a local
cluster against a real PostgreSQL, twice, with the rows read back. **`read` is
not run there**: the test has no S3 and gives the files' content in its
place. Not covered either: TLS to the database.
