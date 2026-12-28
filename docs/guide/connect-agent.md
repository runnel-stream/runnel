# Connect your agent

One command gives a coding agent the tools of a Runnel installation: it makes projects, writes pipelines, starts Runs and reads what they did.

`runnel mcp` is a small program on your machine that the agent starts. It
relays the agent's requests to the console in the cluster, which serves the
tools and applies the same checks as its own screens. It works with any
agent that speaks the Model Context Protocol.

## The cluster of runnel up

For Claude Code:

```sh
claude mcp add runnel -- runnel mcp --local
```

Any other agent that starts MCP servers over stdio takes the same command.
In the common JSON form:

```json
{
  "mcpServers": {
    "runnel": {
      "command": "runnel",
      "args": ["mcp", "--local"]
    }
  }
}
```

No cluster yet? [Your first pipeline](https://github.com/runnel-stream/runnel/blob/main/docs/guide/first-pipeline.md)
starts one in Docker.

## A cluster of your own

Name the context of your kubeconfig, so that the agent cannot end up on
another cluster:

```sh
claude mcp add runnel -- runnel mcp --context my-cluster
```

Your kubeconfig user needs what `runnel console` needs: to read the Secret
`runnel-console` in the namespace `runnel-system`, to list pods there and
to open a port-forward.

## Something to ask it

Start with a recipe that needs no credential:

```text
Set up the Runnel recipe first-pipeline in project demo, environment dev.
Run it and show me five rows that passed the node mark.
```

Then something of your own:

```text
In project demo, environment dev, build a pipeline that fetches
https://api.example.com/v1/orders every hour and upserts the items into
the table orders of my PostgreSQL. Ask me for the host and the names of
the credentials.
```

The agent finds the recipe that fits with `get_recipe`, installs the rills
it needs after asking you, writes the pipeline, starts a Run and waits for
it. When a Run fails it reads the logs and the trace, and `get_guide` tells
it how to find out what is wrong.

## What it cannot do

- It never sees a secret. A Credential and its keys, a registry's login and
  a Notifier's webhook URL are set by a person, in the console or with
  `runnel credential`. The agent names a Credential; it cannot read one.
- It works inside projects. Installing Runnel, making node classes and
  adding registries are not among its tools.
- Removing an environment waits for the Runs that are live in it.

[Coding agents](https://github.com/runnel-stream/runnel/blob/main/docs/guide/agents.md)
has every tool, the waits and the rules.
