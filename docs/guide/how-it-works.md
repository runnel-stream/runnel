# How Runnel works

What happens between writing a pipeline and a finished Run: which program does what, where the rows go, and what a lost machine costs you.

## The words

- A **Pipeline** is a graph: nodes, and edges between them.
- A **node** is a container. Its program reads rows on stdin and writes rows
  on stdout. It needs no SDK and does not know that Runnel exists.
- A **rill** is a ready-made node, installed once for the whole cluster and
  used by name, such as `sql@0.1.3`.
- A **Run** is one execution of a Pipeline, with its params.
- A **project** has **environments**, and an environment is one Kubernetes
  namespace. Pipelines, Queues, Schedules and Runs live in an environment.

## The parts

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
coordinator knows what the old one had already passed on. What the node does
then is its `recovery` mode:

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
