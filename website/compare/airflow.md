# Runnel vs Apache Airflow
How Runnel differs from Apache Airflow: containers and streams instead of Python DAGs, an agent interface built in, and far fewer integrations. When to pick which.

Airflow is the default answer for scheduled data work, and for good reasons. It has been in production since 2014, it has provider packages for nearly every database and cloud service, and you can buy it managed from Astronomer, Google (Cloud Composer) or Amazon (MWAA). Runnel is a few months old and built by one person. If the question is which one is safer to bet a data team on today, the answer is Airflow.

So this page is about where the two are built differently, because that decides whether Runnel is worth a look for your case.

## What is different

| | Runnel | Airflow |
|---|---|---|
| A pipeline is | a YAML object in Kubernetes | Python code that builds a DAG |
| A step is | any container that reads stdin and writes stdout | an operator or a Python function |
| Data between steps | records stream from node to node while both run | small values through XCom; anything large goes through storage you set up |
| Where it runs | any Kubernetes, or one command on a laptop | workers of several kinds, Kubernetes among them |
| Scheduling | cron, queues of work items | cron, data intervals, backfills, assets, sensors |
| Integrations | 44 ready-made nodes | hundreds of operators and hooks |
| Operated by an agent | 45 tools in the console's MCP server | through separate projects |

## Where Runnel fits better

Your steps are not Python. A Runnel node is an image with a command, so a Go binary, a shell script and a PyTorch job sit in one pipeline without a wrapper. Airflow can run containers with `KubernetesPodOperator`, but the pipeline around them is still Python you maintain.

Records should flow instead of landing in files between steps. In Runnel a source can still be reading while the sink already writes.

You want spot machines. A node that loses its machine is replaced and goes on; in our test a GPU training job resumed 31 seconds after its pod was deleted.

An agent should run the thing. The MCP server covers creating projects, writing pipelines, starting runs, reading logs and traces, and SQL over run history.

## Where Airflow fits better

- You need a connector Runnel does not have. The list is on the [rills page](https://runnel.stream/rills), and it is short.
- You need backfills by date. A Runnel Schedule gives each run its date, but nothing starts the runs of past days for you.
- Your team already writes Python and likes pipelines as code.
- You want somebody else to run it. There is no hosted Runnel.
- You need a large community and people you can hire.

## Try it next to Airflow

Nothing stops you from running one pipeline on Runnel and leaving the rest where it is.

```
brew install runnel-stream/tap/runnel
runnel up
```

[Coming from Airflow](https://runnel.stream/docs/from-airflow) says what maps to what and converts one DAG. The [recipes](https://runnel.stream/recipes) are whole pipelines to start from. Airflow changes quickly, so check its current docs before you decide on anything said here.
