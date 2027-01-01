# Runnel

Data and GPU pipelines as plain containers on Kubernetes, built so that an
AI agent can write them, run them and find out why one failed. It runs in
your own cloud account or on your laptop, with your own bucket.

    brew install runnel-stream/tap/runnel
    runnel up
    runnel demo

You need Docker with 4 GB of memory or more given to it, and nothing else:
no cloud account, no cluster of your own. Linux and macOS.

**Status: alpha.** It has had no third-party security audit.

## What those three commands show

`runnel up` installs Runnel into a small cluster inside Docker, starts a
first Run (3,000 generated orders, about a minute) and opens the console on
it, so you see rows move from node to node.

`runnel demo` then starts a Run and deletes one of its pods halfway, the way
a spot machine is taken away:

```
Deleted pod survive-…-work-1 without warning, after work had written 45.6 KiB
  work: backoff, attempt 1, has written 45.6 KiB
  work: running, attempt 2, has written 45.6 KiB
Run survive-1798678143 succeeded
Checked what work wrote: rows 1 to 3,000, each once and in order. None lost, none twice.
```

That is a recorded run, with lines left out. The command exits with 1 when a
row is missing or doubled.

## A pipeline

A pipeline is a graph of containers. A node reads rows on stdin and writes
rows on stdout, so its code needs no SDK and can be in any language. This
one makes orders, keeps the paid ones and writes CSV:

```yaml
apiVersion: runnel.stream/v1alpha1
kind: Pipeline
metadata: {name: first-pipeline}
spec:
  nodes:
    - id: orders
      rill: mock@0.1.1
      config:
        generate:
          count: 1000
          fields: {id: seq, customer: string, total: float, paid: bool}
    - id: mark
      rill: js@0.2.1
      config:
        code: |
          function transform(row) {
            if (!row.paid) return null;
            row.size = row.total >= 500 ? "big" : "small";
            return row;
          }
    - id: csv
      rill: json-csv@0.1.1
      config: {columns: [id, customer, total, size]}
    - id: end
      rill: devnull@0.1.0
  edges:
    - {from: orders, to: mark}
    - {from: mark, to: csv}
    - {from: csv, to: end}
```

That is the recipe `first-pipeline`, a little shortened.
`runnel recipe apply first-pipeline --local --project demo --env dev --create --install-rills --run`
applies it and runs it. `runnel recipe list` prints the
other ready-made pipelines.

## What you get

- **Rills**: 43 ready-made nodes with typed config, named as
  `name@version`: SQL on PostgreSQL, MySQL and SQL Server, BigQuery,
  ClickHouse, dbt, Kafka, SQS, Pub/Sub, MongoDB, Redis, Elasticsearch, HTTP,
  email, SFTP, Slack, S3, GCS, Parquet, Python, JavaScript, shell, PyTorch.
  They are in [`rills/`](rills/README.md). Any other image works as a node
  too.
- **Nodes recover** when a pod or a spot machine is lost; `runnel demo`
  shows it.
- **Runs, queues** of work items, cron **schedules** and failure webhooks
  are built in, and every Run's logs, samples and trace are kept after its
  pods are gone.
- **An MCP endpoint in every installation.** `runnel mcp --local` connects
  an agent, which can then write pipelines, install rills, start runs, read
  logs and samples and query run history in SQL. It cannot create or read
  secrets. See [connect your agent](docs/guide/connect-agent.md).
- **Your data stays with you**: the cluster, the bucket and the credentials
  are yours.

Coming from Airflow? [From an Airflow DAG to a Pipeline](docs/guide/from-airflow.md)
has a table of operators and what replaces each, and says plainly what has
no counterpart. The site, with every rill and recipe on its own page:
[runnel.stream](https://runnel.stream).

## More on the local cluster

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
    bin/runnel up --tag 0.3.11

A binary built from source has no release version, so it needs `--tag` to
say which images to install.

## Install on a cluster

`runnel install` installs Runnel on a Kubernetes cluster of your own, with
a GCS or S3-compatible bucket. If pipelines have a pool of machines of their
own, name it with `--worker-node-selector K=V`: the rows then stay on that
pool, and pipeline load cannot take down the machines that run the operator
and the console. See [deploy/README.md](deploy/README.md) and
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
