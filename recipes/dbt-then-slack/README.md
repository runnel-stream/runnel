# dbt build, then Slack
Builds a dbt project on PostgreSQL every morning, posts the outcome to Slack, and alerts when the Run fails.

`start` → `models` (dbt) → `tell` (slack, mode `summary`) → `end`.

## Objects

- Pipeline `dbt-then-slack`
- Schedule `dbt-then-slack-daily`: 06:00 UTC. Apply it last, or leave it
  out.
- Notifier `dbt-failed`: tells a Slack webhook when a Run of the Pipeline
  failed. `tell` runs only when dbt succeeded, so the failure needs this.

## Credentials and Secrets to ask the user for

| Name | Kind | Keys |
|---|---|---|
| `warehouse` | static credential | `password` of the database user and `hosts`, the server it is for (`host:port`); `gitToken` and `gitHosts` (such as `github.com`) for a private repository; `ca` when the server has a private certificate authority |
| `team-slack` | static credential | `token`, a bot token whose app is in the channel; or `webhookUrl` |
| `data-alerts-webhook` | Secret, made in the console | `url`: a Slack incoming webhook |

## What to change

- `models`: the `target`, and `command`, `select` as you would give them
  to dbt. `project.git` is a small example project,
  [`examples/dbt-shop`](../../examples/dbt-shop/) (a seed, two models and
  six tests): it runs as it is on any PostgreSQL; put your own repository
  there. For BigQuery, see the `dbt` rill's docs: the
  target changes and the credential is a `gcp` one.
- `tell`: `channel`, and `text`. It reads `{{count}}`, and any field of
  the first and last result, such as `{{last.name}}`.
- Notifier: `secretRef.name`.

## Run it

`apply_pipeline`, `start_run` with no params, `wait_for_run`: the first
start pulls a large image, which can take minutes. `run_samples` on
`models` shows one row per model and test. Then `apply_notifier` and
`apply_schedule`.

## Limits

- **A dbt project is code**: it runs with the node's rights in the
  database. Run only projects the user trusts.
- A failed model or test fails `models`, so `tell` posts nothing and the
  Notifier fires. The failures are in the log of `models`.
- A selector that matches nothing succeeds without a row, and nothing is
  posted.

## Tested

The Pipeline is run end to end in a local cluster (`test/localup`), without
its Slack node: the example project is fetched from GitHub and built twice
by dbt on a real PostgreSQL, and the rows `tell` would read and the table
dbt made are read back. **The `tell` node and the Notifier are not part of
that run**: there is no Slack to post to. The `slack` rill is tested on its
own, and a test checks the whole Pipeline against the config schemas of its
rills.
