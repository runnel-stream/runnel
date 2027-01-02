# Runnel vs Argo Workflows
How Runnel differs from Argo Workflows: both run containers on Kubernetes, but Runnel streams records between running steps, recovers a step in place and has an agent interface.

Argo Workflows is the closest relative. Both are Kubernetes-native, both describe a pipeline as a YAML object, and in both a step is a container in any language. Argo is a graduated CNCF project with many years in production. If you run it and it does what you need, there is no reason to move.

The differences are in what happens between steps and when a machine goes away.

## What is different

| | Runnel | Argo Workflows |
|---|---|---|
| Data between steps | records stream while both steps run | parameters, and artifacts a step saves to object storage when it ends |
| A step loses its machine | the node is replaced and goes on | the step is retried by its retry strategy |
| Ready-made steps | 44 rills with typed config forms | templates you write or share yourself |
| Cloud credentials | short-lived, minted per node by a broker | what you configure for the pods |
| Run history | kept in your bucket, queried in SQL | workflow objects, with an optional archive in a database |
| Try it | one command with Docker | needs a cluster first |
| Operated by an agent | 45 tools in the console's MCP server | not part of Argo |

## Where Runnel fits better

Your steps pass a lot of rows. With artifacts, step one finishes, uploads a file, and step two downloads it. With a stream the sink is writing while the source still reads, and nothing sits in between but the engine's own segments in your bucket.

Runs are long and machines are cheap. Retrying a six-hour step from the start because a spot node went away is the expensive case. Runnel was tested against pod and node loss for exactly that.

You do not want to write every template. `sql`, `kafka`, `bigquery`, `s3-read` and the rest are installed once and used by name, each with a config schema an agent or a form can check.

## Where Argo fits better

- You already run Argo CD and Argo Events and want one family of tools.
- You need loops, conditionals and recursion in the workflow. A Runnel pipeline is a plain graph.
- You need exit handlers. Runnel tells a webhook when a run fails, but it has no step that runs on failure.
- You need something many companies have run for years. Runnel is alpha.

## Try it

```
brew install runnel-stream/tap/runnel
runnel up
```

That makes a small cluster in Docker with the engine in it. On a cluster of your own, `runnel install` does the same. The [recipes](https://runnel.stream/recipes) show whole pipelines. Check Argo's current docs before deciding on anything said here.
