# Runnel vs Prefect
How Runnel differs from Prefect: Prefect orchestrates Python functions, Runnel runs streams between plain containers on your Kubernetes and is operated by an agent.

Prefect is probably the shortest path from a Python script to something scheduled, retried and visible. You put `@flow` and `@task` on functions you already have. Runnel never looks inside your code at all: a step is a container, and what the engine knows about it is what goes in and what comes out.

## What is different

| | Runnel | Prefect |
|---|---|---|
| You write | a YAML graph of containers | Python functions with decorators |
| A step is | any image that reads stdin and writes stdout | a Python task |
| Data between steps | a stream of records while both run | return values of functions |
| Control plane | in your cluster, nothing outside it | Prefect Cloud, or a server you host |
| Where steps run | pods on any Kubernetes | workers you run, on several kinds of infrastructure |
| Ready-made pieces | 40 rills | a large set of integration packages |
| Operated by an agent | 45 tools in the console's MCP server | check their docs for the current state |

## Where Runnel fits better

More than one language is involved. A Go extractor, a JavaScript transform and a PyTorch job are three images in one pipeline, with no Python around them.

Rows go straight from one step to the next. Passing a few million records as a function's return value is not what Prefect is for; in Runnel that is the normal case.

Everything has to stay inside your account. With Prefect Cloud your code and data stay with you and the run metadata goes to Prefect. With Runnel the history, logs and traces are files in your own bucket, and there is no service of ours to send anything to.

You run GPU work on spot machines and need a step to survive losing one.

## Where Prefect fits better

- Your pipeline is Python and you want it to stay Python, with branches, loops and results handled in code.
- You do not have Kubernetes and do not want it. Runnel needs a cluster, even if `runnel up` makes a small one for you.
- You want a hosted control plane and support.
- You need the integrations. Runnel's list is on the [rills page](https://runnel.stream/rills).
- You want a mature product. Runnel is alpha, built by one person.

## Try it

```
brew install runnel-stream/tap/runnel
runnel up
```

Then pick a [recipe](https://runnel.stream/recipes) and change the names. Prefect changes quickly, so check its docs before deciding on anything said here.
