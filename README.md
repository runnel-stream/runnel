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

You need Docker. Build the command-line tool and start a local cluster:

    go build -o bin/runnel ./cmd/runnel
    bin/runnel up --tag 0.1.0
    bin/runnel console --local

`runnel up` creates a one-node kind cluster in Docker and installs Runnel
into it from the public images of release 0.1.0 (a binary built from
source has no release version, so it needs `--tag`). `runnel mcp --local` connects an agent to it,
and `runnel down` stops it. See [docs/guide/local.md](docs/guide/local.md)
for what was tested and what was not.

## Install on a cluster

`runnel install` installs Runnel on a Kubernetes cluster of your own, with
a GCS or S3-compatible bucket. See [deploy/README.md](deploy/README.md) and
[docs/guide/operations.md](docs/guide/operations.md).

## Documentation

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
| `website/` | the source of the public site |

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).

## Licence

Apache License 2.0; see [LICENSE](LICENSE) and [NOTICE](NOTICE).
