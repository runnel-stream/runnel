# HTTP API to PostgreSQL
Fetches a JSON list from an HTTP API every hour and upserts its items into a PostgreSQL table.

`start` → `fetch` (http) → `split` (json-split) → `pick` (json-map) → `write` (sql).

## Objects

- Pipeline `api-to-postgres`
- Schedule `api-to-postgres-hourly`: minute 5 of every hour, no new Run
  while the last one has not ended. Apply it last, or leave it out.

## Credentials to ask the user for

| Name | Kind | Keys |
|---|---|---|
| `orders-api` | static | `token`: the API's bearer token; and `hosts`: the server the token may be sent to, such as `api.example.com` |
| `shop-db` | static | `password` of the database user; `hosts`: the database server the login is for, `host:port`; `ca` when the server has a private certificate authority |

## What to change

- `fetch`: `url`, `params`, and `auth` (`bearer`, `header` or `basic`; take
  `auth` and the node's `credentials` out for an open API).
- `split`: `path`, the field that holds the list; leave it out when the
  answer is the list itself.
- `pick`: the table's columns, each with the dot path of its value in an
  item.
- `write`: `host`, `database`, `user`, `table`, `keyColumns`. The table
  must exist and have a unique index on exactly `keyColumns`.

## Run it

`apply_pipeline`, then `start_run` with no params and `wait_for_run`. Check
the rows with `run_samples` on `pick`. Then `apply_schedule`.

## Limits

- One request, one page, as written. For an API that pages, give the node
  `fetch` a `paging` block: the docs of the `http` rill list the five kinds
  (a `Link` header, a next URL, a cursor, a page number, an offset).
- An item that the API no longer lists stays in the table.
- A second Run writes the same rows again, which the upsert makes harmless.

## Tested

Run end to end by `TestRecipes` in `test/localup`: on a local cluster, against a
real PostgreSQL and an HTTP server, twice, with the rows read back. Not
covered there: the API's login and TLS to the database, which the servers of
the test do not have.
