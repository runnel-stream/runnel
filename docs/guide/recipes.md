# The recipe command

`runnel recipe` lists the ready-made pipelines that ship with the CLI, saves one to change, and applies it to an environment, up to a finished Run.

A recipe is a folder of [recipes](https://github.com/runnel-stream/runnel/tree/main/recipes)
in the source: a `pipeline.yaml`, a README that says what it does and what it needs, and
where the recipe has them a `queue.yaml`, a `schedule.yaml`, a
`notifier.yaml` and a `params.json`. The same recipes reach an agent through
the tool `get_recipe`.

## The commands

```sh
runnel recipe list
runnel recipe show api-to-postgres
runnel recipe save api-to-postgres
runnel recipe apply api-to-postgres --project shop --env dev
```

| Command | What it does |
|---|---|
| `list` | The recipes, with the kinds of objects each has. `-o json` for a program. |
| `show NAME` | The README and the objects. `--yaml` prints only the objects; `-o json` all of it as JSON. |
| `save NAME` | Writes the recipe's files to `./NAME`, or to `--dir DIR`. It overwrites no file. |
| `apply NAME` | Applies the recipe as it ships. |
| `apply DIR` | Applies a folder, usually a saved recipe you changed. An argument with a slash in it is a folder: `./api-to-postgres`. |

`apply` reaches the console with your kubeconfig, as `runnel console` does;
`--context` and `--kubeconfig` pick the cluster. `--local` is the cluster of
`runnel up`.

## What apply does

1. It checks that the environment exists and is Ready. With `--create` it
   makes the project and the environment when they are missing, and waits.
2. It checks that the rills the pipeline names are installed. With
   `--install-rills` it installs the missing ones from the starter registry;
   without it, it stops and names them.
3. It writes the Pipeline, then the Queue, the Schedule and the Notifier.
4. It says what is still missing: the Credentials the nodes name, and the
   pipeline's fault when the operator found one.
5. With `--run` it starts a Run and waits until it has ended.

Applying twice is harmless: the objects are written again as they are.

Two things are held back on purpose. A Schedule is applied suspended, so
that nothing fires before the credentials are there; `--start-schedule`
applies it as written. A Notifier whose Secret (the webhook URL) is not set
in the console yet is left out and named; set the Secret and apply again.

`--dry-run` prints the objects as they would be written and changes
nothing.

## Your own values

The hosts, buckets, tables and credential names in a recipe are examples.
For a few values, `--set` is enough:

```sh
runnel recipe apply api-to-postgres --project shop --env dev \
  --set fetch.url=https://orders.internal/v1/orders \
  --set write.host=db.internal --set write.database=shop
```

`--set NODE.FIELD=VALUE` sets a field in the config of that node. A dot
goes deeper: `fetch.params.limit`. A VALUE that reads as JSON is that value
(`50`, `true`, `["id","day"]`), anything else is text. For text that reads
as a number, quote it as JSON: `--set 'fetch.params.limit="50"'`.

`--set` changes a node's config only. To take a node out, change its
credentials or add an edge, save the folder and change the files:

```sh
runnel recipe save api-to-postgres
runnel recipe apply ./api-to-postgres --project shop --env dev
```

## Credentials

A recipe's README names the Credentials it needs and the keys of each.
`apply` names the ones that do not exist yet, or are not granted to the
project. Make them with `runnel credential create`; see
[Credentials](https://github.com/runnel-stream/runnel/blob/main/docs/guide/credentials.md).
A password or a key never goes through `runnel recipe`.

## Starting a Run

```sh
runnel recipe apply postgres-to-bigquery --project shop --env dev --run --param day=2026-12-27
```

`--run` starts a Run of the pipeline once everything is applied, prints its
phase as it changes, and at its end the nodes with what each wrote. The Run
gets the recipe's `params.json`, with each `--param KEY=VALUE` over it.

It starts nothing while a Credential is missing or the pipeline is not
valid. The exit code is 1 when no Run was started or the Run did not
succeed; the message names the node that failed and the command that
prints its log. It waits 30 minutes for the Run; after that it says so and
the Run goes on.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Done. With `--run`: the Run succeeded. |
| 1 | Something failed: the console refused, a rill is missing, no Run was started, the Run failed. |
| 2 | The command was written wrong. |
