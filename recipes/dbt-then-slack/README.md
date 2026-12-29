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

- `models`: `project.git`, the `target`, and `command`, `select` as you
  would give them to dbt. For BigQuery, see the `dbt` rill's docs: the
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

**Not run end to end yet.** A test checks the Pipeline against the config
schemas of its rills, which finds a wrong field or value. The `dbt` and
`slack` rills are each tested on their own.
