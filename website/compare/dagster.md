# Runnel vs Dagster
How Runnel differs from Dagster: Dagster models data assets in Python, Runnel runs streams between plain containers and is operated by an agent. When to pick which.

Dagster and Runnel start from different questions. Dagster asks what data you want to exist: tables, files and models are assets, and it works out what to run to make them fresh. Runnel asks what should flow where: a pipeline is a graph of containers with records moving between them. If lineage across a warehouse is your problem, Dagster was built for it and Runnel was not.

## What is different

| | Runnel | Dagster |
|---|---|---|
| You describe | nodes and the edges between them, in YAML | assets and their dependencies, in Python |
| A step is | any container that reads stdin and writes stdout | a Python function; other languages through Dagster Pipes |
| Data between steps | a stream of records while both nodes run | values handed over by I/O managers after a step ends |
| Lineage, partitions, asset checks | none | built in |
| Where it runs | any Kubernetes, or one command on a laptop | your own deployment, or Dagster+ |
| Operated by an agent | 45 tools in the console's MCP server | check their docs for the current state |

## Where Runnel fits better

The work is long and heavy, not many small assets: video through a GPU model, a training run with checkpoints, a few hundred gigabytes pulled from a bucket. Nodes get their own machines by node class, and a node that loses a spot machine is replaced and goes on.

The code is not Python, or you do not want a framework in it. Nothing from Runnel is imported into your program. It reads stdin and writes stdout.

You want an agent to do the operating. Runnel's MCP server creates projects, applies pipelines, starts and stops runs, reads logs, samples what a node wrote, and answers SQL over run history. Secrets never pass through it.

## Where Dagster fits better

- You want to know which tables are stale and why. Runnel has no notion of an asset.
- You need partitions and backfills.
- Your team lives in Python and wants local development with types and tests around each step.
- You want a managed service. Dagster+ exists; a hosted Runnel does not.
- You need a product with years behind it. Runnel is alpha and one person builds it.

## They can sit side by side

A Dagster asset can start a Runnel run for the heavy part and wait for it. We have not built that integration, so today it means a call to the console's API from your own code.

```
brew install runnel-stream/tap/runnel
runnel up
```

Start from a [recipe](https://runnel.stream/recipes), or read [what an agent can do](https://runnel.stream/agents). Dagster moves fast, so check its docs before deciding on anything said here.
