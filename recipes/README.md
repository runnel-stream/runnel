# Recipes

Ready-made pipelines for common jobs. Each folder is one recipe:

| Recipe | |
|---|---|
| [`api-to-postgres`](api-to-postgres/) | a JSON list from an HTTP API, upserted into a table every hour |
| [`postgres-to-bigquery`](postgres-to-bigquery/) | yesterday's rows of a table, loaded into BigQuery every night |
| [`kafka-to-elasticsearch`](kafka-to-elasticsearch/) | what is new in a topic, indexed every five minutes |
| [`s3-csv-to-postgres`](s3-csv-to-postgres/) | the CSV files under a prefix, upserted into a table |
| [`dbt-then-slack`](dbt-then-slack/) | a dbt build every morning, its outcome in Slack, an alert when it fails |
| [`queue-pytorch-inference`](queue-pytorch-inference/) | files scored by a PyTorch model, one Run per queue item |

A folder has a `README.md` (what the recipe does, the credentials it needs,
what to change, how to run it, its limits), a `pipeline.yaml`, and where the
recipe has them a `queue.yaml`, a `schedule.yaml`, a `notifier.yaml` and a
`params.json` with params to start a Run with.

A recipe needs its rills installed: `runnel up` and `runnel install` install
only a few, and `runnel recipe apply --install-rills`, the console's Rills
page or the agent's `install_rill` adds the others from the starter registry.

The hosts, buckets, tables and credential names are examples. Change them,
then apply the objects in a project's environment. From a terminal:

```sh
runnel recipe list
runnel recipe save api-to-postgres            # writes ./api-to-postgres to change
runnel recipe apply ./api-to-postgres --project shop --env dev --create --install-rills
```

`apply` takes a recipe's name too, and applies it as written. It installs
the rills when asked, writes the objects, and names the Credentials the
pipeline still needs. A Schedule is applied suspended unless you add
`--start-schedule`; a Notifier waits until its Secret is set in the console.
Add `--local` for the cluster of `runnel up`. The same can be done in the
console, or through an agent, which gets the recipes from the console's MCP
tool `get_recipe`.

Each README ends with **Tested**: whether the recipe was run end to end, and
what that run did not cover. `test/localup` runs the three that need no cloud
account on a local cluster.

`recipes_test.go` resolves each Pipeline against the descriptors of the
rills in [`../rills`](../rills) and checks every node's config against its
rill's schema.
