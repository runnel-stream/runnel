# Runnel

Runnel is a pipeline engine that an AI agent can operate. It runs data and
GPU pipelines as plain containers on Kubernetes: in your own cloud account
or on your own machine, with your own bucket.

**Status: alpha.** It has had no third-party security audit.

## What it is

- A **pipeline** is a graph of container nodes. A node reads records on
  stdin and writes records on stdout; its code needs no SDK.
- A **rill** is a ready-made node with a typed config, installed once and
  named as `name@version`. The starter rills are in [`rills/`](rills/README.md):
  SQL, BigQuery, dbt, Kafka, MongoDB, Redis, Elasticsearch, HTTP, email,
  SFTP, Slack, S3, GCS, Python, JavaScript, shell, PyTorch and more.
- **Runs**, **queues** of work items, cron **schedules** and failure
  webhooks are built in.
- Nodes recover when a pod or a spot machine is lost.
- Every installation serves an **MCP endpoint**, so an agent can write
  pipelines, start runs and read their logs, samples and history. An agent
  cannot create or read secrets.

## Try it on your machine

You need Docker, with 4 GB of memory or more given to it.

    brew install runnel-stream/tap/runnel
    runnel up
    runnel demo

`runnel up` installs Runnel, starts a first Run (3,000 generated orders,
about a minute) and opens the console on it, so you see rows move from node
to node. `runnel demo` then starts a Run and deletes one of its pods halfway,
the way a spot machine is taken away: the node starts again where it had
stopped, and the command checks that no row was lost and none came twice.

To run the same first pipeline yourself, step by step:
[docs/guide/first-pipeline.md](docs/guide/first-pipeline.md).

`runnel up` creates a one-node kind cluster in Docker and installs Runnel
into it from the public images of the same release. `runnel mcp --local`
connects an agent to it, and `runnel down` stops it and keeps the data. See
[docs/guide/local.md](docs/guide/local.md) for what was tested and what was
not.

Without Homebrew, take the binary for your platform from the
[releases](https://github.com/runnel-stream/runnel/releases), or build it:

    go build -o bin/runnel ./cmd/runnel
    bin/runnel up --tag 0.3.10

A binary built from source has no release version, so it needs `--tag` to
say which images to install.

## Install on a cluster

`runnel install` installs Runnel on a Kubernetes cluster of your own, with
a GCS or S3-compatible bucket. See [deploy/README.md](deploy/README.md) and
[docs/guide/operations.md](docs/guide/operations.md).

## Documentation

Start with [your first pipeline](docs/guide/first-pipeline.md),
[how Runnel works](docs/guide/how-it-works.md),
[connect your agent](docs/guide/connect-agent.md) and
[the recipe command](docs/guide/recipes.md).

The guides are in [`docs/guide/`](docs/guide/): agents, the console,
credentials, queues, schedules, alerts, run history, cost, parallel nodes,
large data and rills. Measurements from development are in
[`docs/measurements/`](docs/measurements/); they use the project's old
working name, mflow.

## Layout

| Path | What |
|---|---|
| `cmd/` | the binaries: CLI, coordinator, operator, applier, console, broker, shim |
| `internal/` | the engine |
| `rills/` | the starter rills |
| `web/` | the console's user interface |
| `deploy/` | the Kubernetes manifests |
| `query/` | the run-history query sidecar |
| `sdk/` | a Go package for programs that run as nodes |
| `examples/` | small working examples |
| `recipes/` | ready-made pipelines for common jobs, which an agent gets with `get_recipe` |
| `website/` | the source of the public site |

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).

## Licence

Apache License 2.0; see [LICENSE](LICENSE) and [NOTICE](NOTICE).
