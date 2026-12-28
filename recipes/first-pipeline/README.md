# First pipeline
Generates a thousand orders, keeps the paid ones, marks the big ones and writes them as CSV, with no credential and no server.

`orders` (mock) → `mark` (js) → `csv` (json-csv) → `end` (devnull).

It is the recipe to start with on a new cluster: every node runs in its own
pod and passes its rows to the next one as a stream, as in any other
pipeline, but nothing outside the cluster is needed.

## Objects

- Pipeline `first-pipeline`

## Credentials to ask the user for

None.

## What to change

- `orders`: `generate.count` for more rows (a million is fine), `delayMs` to
  watch them flow, `fields` for other columns.
- `mark`: the function. It gets one row and returns the row to pass on, or
  null to leave it out.
- `csv`: `columns`, in the order written.
- `end` discards what it reads. Put a node that writes somewhere in its
  place: `s3-write`, `gcs-write`, `sql`.

## Run it

`apply_pipeline`, then `start_run` with no params and `wait_for_run`. Look at
the rows with `run_samples` on `orders`, `mark` and `csv`: about half of the
thousand pass `mark`.

From a terminal, which starts the Run and waits for its end:

```sh
runnel recipe apply first-pipeline --project demo --env dev --create --install-rills --run
```

## Limits

- The rows are made up, and the same at every Run: each depends only on its
  number.
- Nothing is kept but the samples of each stream in the run history.

## Tested

Run end to end by `TestRecipes` in `test/localup`, on a local cluster,
through `runnel recipe apply --run`: once as it is here, and once with forty
orders, with every row of every node read back.
