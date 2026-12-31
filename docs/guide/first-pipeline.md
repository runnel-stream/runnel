# Your first pipeline

From nothing to a finished Run on your own machine, with three commands. You need Docker and nothing else: no cluster, no bucket, no cloud account.

## 1. Install the CLI

```sh
brew install runnel-stream/tap/runnel
```

Without Homebrew, take the binary for your platform from the
[releases](https://github.com/runnel-stream/runnel/releases).

## 2. Start Runnel

```sh
runnel up
```

This makes a Kubernetes cluster of one node inside Docker and installs
Runnel into it. Give Docker 4 GB of memory or more. The first time it
downloads the images, which is most of the wait.
[Runnel on your machine](https://github.com/runnel-stream/runnel/blob/main/docs/guide/local.md)
says what it makes and where the data is kept.

`runnel up` opens the console and stays in the foreground; Ctrl-C closes
the console and leaves Runnel running. Use a second terminal for the next
step, or start it with `runnel up --no-console`.

On a new cluster it also starts a first Run for you, of the same pipeline
as in the next step with 3,000 orders, and opens the console on it:
`--no-sample` leaves that out. The next step does by hand what `up` did.

## 3. Run a pipeline

```sh
runnel recipe apply first-pipeline --local --project demo --env dev --create --install-rills --run
```

`first-pipeline` is one of the recipes that ship with the CLI. It has four
nodes: `orders` makes a thousand orders, `mark` keeps the paid ones and
marks the big ones, `csv` writes them as CSV, `end` discards what it reads.
Each node is a container in its own pod, and the rows go from one to the
next as a stream.

The command makes the project `demo` with the environment `dev`, installs
the two rills that are not there yet, writes the pipeline, starts a Run and
waits for its end:

```text
Environment dev of project demo made; waiting until it is Ready
Rill js@0.2.1 installed
Rill json-csv@0.1.1 installed
Pipeline first-pipeline applied

Run first-pipeline-1798452269 started
Run first-pipeline-1798452269: pending
Run first-pipeline-1798452269: running
Run first-pipeline-1798452269 succeeded in 21s
  orders  succeeded  wrote 94.9 KiB
  mark    succeeded  wrote 54.4 KiB
  csv     succeeded  wrote 23.0 KiB
  end     succeeded  wrote 0 B
```

This is the output on an empty cluster (`runnel up --no-sample`). After
the sample Run of `runnel up` the first three lines are missing: the
environment and the rills are there already.

On the Mac this page was written on, with the images downloaded already,
`runnel up` took 65 seconds and this command 31.

## Look at what it did

```sh
runnel console --local
```

The console shows the Run as a graph. Click a node for its log and the
rows it wrote. From a terminal:

```sh
runnel runs list --local
runnel runs get RUN --local --project demo --env dev
runnel runs logs RUN --local --project demo --env dev --node mark
```

## Change it

A value in a node's config can be set on the command line. A million
orders:

```sh
runnel recipe apply first-pipeline --local --project demo --env dev --run \
  --set orders.generate.count=1000000
```

For more than a value or two, save the recipe's files, change them, and
apply the folder:

```sh
runnel recipe save first-pipeline
# change ./first-pipeline/pipeline.yaml: the function of the node mark, for one
runnel recipe apply ./first-pipeline --local --project demo --env dev --run
```

A Run that fails makes the command exit with 1 and name the node that
failed and the command that prints its log.

## What next

- The other recipes read and write real systems: PostgreSQL, BigQuery,
  Kafka, S3. `runnel recipe list` prints them, and
  [The recipe command](https://github.com/runnel-stream/runnel/blob/main/docs/guide/recipes.md)
  says how to give them your hosts and credentials.
- [Connect your agent](https://github.com/runnel-stream/runnel/blob/main/docs/guide/connect-agent.md)
  and let it write the next pipeline.
- A node can be any container that reads stdin and writes stdout; see
  [Rills](https://github.com/runnel-stream/runnel/blob/main/docs/guide/rills.md).

## Stop it

```sh
runnel down
```

It stops the cluster and keeps your runs; `runnel up` brings them back.
`runnel down --delete-data` removes everything.
