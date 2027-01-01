# How Runnel works

What a pipeline is made of, how rows get from one node to the next, and what runs underneath: which program does what, where the rows rest, and what a lost machine costs you.

## The words

- A **Pipeline** is a graph: nodes, and edges between them.
- A **node** is a container. Its program reads rows on stdin and writes rows
  on stdout. It needs no SDK and does not know that Runnel exists.
- A **rill** is a ready-made node, installed once for the whole cluster and
  used by name, such as `sql@0.1.4`.
- A **Run** is one execution of a Pipeline, with its params.
- A **project** has **environments**, and an environment is one Kubernetes
  namespace. Pipelines, Queues, Schedules and Runs live in an environment.

## A pipeline, as you write it

A Pipeline is a list of nodes and a list of edges. This one makes a thousand
orders, keeps the paid ones and writes them as CSV:

```yaml
apiVersion: runnel.stream/v1alpha1
kind: Pipeline
metadata: {name: first-pipeline}
spec:
  nodes:
    - id: orders
      rill: mock@0.1.1
      config:
        generate: {count: 1000, fields: {id: seq, customer: string, total: float, paid: bool}}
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
  edges:
    - {from: orders, to: mark}
    - {from: mark, to: csv}
```

Read it left to right: `orders` writes rows, `mark` reads them and writes
fewer, `csv` reads those and writes text. Nothing else joins the nodes. There
is no code that describes the graph, and no node imports anything of Runnel's.

### A node

A node is one step, and one container. You say what it runs and what it
needs:

| Field | What it says |
|---|---|
| `rill` or `image` | What runs. A rill is a ready-made node used by name and version, such as `sql@0.1.4`. An image is any container of yours that reads stdin and writes stdout. |
| `config` | The node's settings: the query, the URL, the code. A rill's page lists its fields, and a config that does not fit them fails the Run at its start, before any node runs. |
| `credentials` | Which Credential the node may use, by name. The secret itself is never in the pipeline. |
| `resources`, `nodeClass` | How much CPU and memory the node gets, and what kind of machine it runs on: a cheap one, or one with a GPU. |
| `recovery` | What the node does when it is started again: see below. A rill brings its own. |
| `parallel` | Run the node as several pods that share the input. |
| `outputs` | The node's output ports, when it has more than the one named `output`. |
| `startAfterInput` | Start the node's program only when its input has ended. See below. |

### An edge

An edge joins the output of one node to the input of another. It is a
stream: the second node gets each row soon after the first one wrote it, while
both are running. Nobody waits for a finished file, and a stream may be larger
than any machine's memory or disk.

- A row is a line. For structured data it is one JSON object per line, and
  the rills all speak it, which is why any rill can follow any other.
- A node reads from at most one node. It may write to several: a node with
  more than one output port sends each port down its own edge.
- A node that reads more slowly than the one before it writes loses nothing.
  The rows wait.
- What a node writes to a port that no edge leaves is the result of the Run.
  You can read it afterwards.

The `router` rill is how a pipeline branches. It has a filter per port, so
big orders can go one way and the rest another:

```yaml
  nodes:
    - id: split
      rill: router@0.1.1
      outputs: [big, rest]
      config:
        routes: [{port: big, filter: "row.total >= 500"}]
        default: rest
  edges:
    - {from: mark, to: split}
    - {from: split, port: big, to: review}
    - {from: split, port: rest, to: load}
```

All nodes of a Run start together, so an edge by itself does not say
"first this, then that". A node that reads its input comes second anyway:
its input ends when the node before it has finished. A program that reads
no rows, a `dbt` run or a query, would start at once. `startAfterInput: true`
holds it back until the rows on the edge into it have ended, and it then
gets none of them (engine 0.3.11 and later):

```yaml
  # each config is cut short here
  nodes:
    - id: load
      rill: sql@0.1.1
      config: {mode: write, table: raw.orders}
    - id: models
      rill: dbt@0.1.3
      startAfterInput: true
      config: {command: build}
  edges:
    - {from: orders, to: load}
    - {from: load, to: models}
```

The node's pod is there from the start of the Run and waits, so it holds
its machine while the node before it works. If that node fails, the
program never starts. It waits for one node, the one its edge comes from;
it is not for a `parallel` node.

### Params

A pipeline can take values at the start of a Run. `{{$.day}}` in a node's
`config`, `command`, `args` or `env` is replaced by the Run's param `day`, so
one pipeline loads any day you name.

### What starts a Run

- You do, from the console, with `runnel` in a terminal, or by asking an agent.
- A **Schedule** does, on a cron.
- A **Queue** does, once per work item pushed to it, a few at a time.

And a **Notifier** tells a webhook when a Run fails.

### What you get back

Every Run is kept: each node's state, its log, how much it read and wrote,
samples of its memory and CPU, and the rows it wrote for as long as the
pipeline's retention keeps them. A Run that fails names
the node and the reason. The console draws the Run as the graph you wrote,
and each node there opens its log and its rows.

## The parts

So far the pipeline as you see it. This is what carries it.

Everything below runs in your cluster. There is no service of ours that it
calls.

| Part | What it does |
|---|---|
| console | The API, the screens in a browser, and the MCP server with the tools an agent uses. |
| applier | One per environment. Takes the environment's desired state (its Bundle) and applies it. |
| operator | Says whether a Pipeline is valid. For a Run it makes one pod per node, on the machines the node asked for, and writes the Run's status. |
| shim | A small program that starts yours inside the pod. It feeds your stdin, takes your stdout, hands your program its credentials and sends your stderr on as the node's log. |
| coordinator | Carries the rows. It takes them from the shim of the node that writes, stores them in your bucket and gives them to the shim of the node that reads. It also keeps the queues and the run history. |
| credential broker | Mints short-lived Google Cloud and AWS credentials for the nodes that need them. |
| query | Answers SQL over the run history. |
| your bucket | GCS or S3. On your machine, `runnel up` puts MinIO there. |

On a cluster the console, the operator and the credential broker run on the
machines you keep for them, the system machines. The coordinators, which
carry the rows, can run in one of two places.

By default `runnel install` puts two coordinators beside the operator and the
console. All rows of all Runs then pass through the system machines, so those
must be large enough for that traffic.

With `runnel install --worker-node-selector K=V` a coordinator runs on each
machine that runs pipelines. Their number follows the number of machines, and
the rows do not pass through the system machines. One small coordinator
remains beside the operator. It serves the queue API and cleanup, and carries
a Run only while no other coordinator is there, for example while the pool
for pipelines is scaled to zero.

Use the second layout when your cluster has a separate pool for pipelines: pipeline
load then cannot take down the machines that run the operator and the
console. It has two costs. Each of those machines gives some of its memory
(1Gi by default) to its coordinator, and when a machine joins or leaves, some
Runs move to another coordinator and pause for 10 to 17 seconds, without
losing data. The [operations guide](https://github.com/runnel-stream/runnel/blob/main/docs/guide/operations.md#coordinators-on-the-worker-machines)
has the details. On your own machine, `runnel up` runs one coordinator.

## What happens in a Run

1. **You write a Pipeline**, in the console, with the CLI, or by asking an
   agent. It goes into the environment's Bundle, the applier applies it, and
   the operator answers whether it is valid, with the reason when it is not.
2. **You start a Run.** The operator makes a pod for every node. The Run is
   `Pending` while the images are pulled, then `Running`.
3. **Rows move.** In each pod the shim starts the node's program. What a
   program writes to stdout goes through its shim to the coordinator, which
   stores it in your bucket and passes it on to the shim of the next node,
   which writes it to that program's stdin. A node that reads slowly does not
   lose rows: they wait in the bucket.
4. **Nodes end.** A program that exits 0 has finished its output, and the
   next node sees the end of its input. When every node has ended, the Run is
   `Succeeded`. A program that fails is started again, three times unless
   the Run says otherwise; after that the Run is `Failed` and says which
   node and why.
5. **The Run is kept.** Its logs, samples of its rows, its trace and its
   counts stay in the run history after the pods are gone, and you can ask
   about them in SQL.

## When a machine is taken away

Cheap machines are taken back by the cloud with little warning, so a node
has to survive losing its pod. The operator makes a new pod, and the
coordinator knows what the old one had already passed on. If a coordinator
was on that machine, another one, or its replacement, takes over its Runs and
reads what was passed on from the bucket. What the node does then is its
`recovery` mode:

| `recovery` | What a restarted node does |
|---|---|
| `atomic` | Starts again from its first row. Its output is passed on only once it has succeeded, so the next node never sees half of a failed try. |
| `replay` | Reads its input again and writes its output again. The part of the output that was already passed on is dropped, so the program must write the same rows for the same input. |
| `checkpoint` | The program saves its own state as it goes and carries on from the newest save. The `pytorch` rill works this way. |

The rest of the Run does not start again. The nodes before it keep their
output in the bucket, and the nodes after it wait.

## Where your data is

- Rows travel between your pods and the coordinator inside your cluster, and
  rest in your bucket. The run history is in the same bucket.
- A node that calls Google Cloud or AWS gets credentials that expire, minted
  for that node. Static secrets, such as a database password, reach a node as
  files, and only the nodes that name the credential.
- An agent that operates Runnel never sees a secret: it names a credential,
  and a person puts the value in.

## More than one pod, and more than one Run

- A node can run as **many pods** at once, each taking batches of the
  input: see [parallel nodes](https://github.com/runnel-stream/runnel/blob/main/docs/guide/parallel-nodes.md).
- A **Queue** starts one Run per work item, a few at a time: see
  [queues](https://github.com/runnel-stream/runnel/blob/main/docs/guide/queues.md).
- A **Schedule** starts Runs on a cron: see
  [schedules](https://github.com/runnel-stream/runnel/blob/main/docs/guide/schedules.md).

To see all of this happen, run
[your first pipeline](https://github.com/runnel-stream/runnel/blob/main/docs/guide/first-pipeline.md).
