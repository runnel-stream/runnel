# Runnel vs Modal
How Runnel differs from Modal: Modal is hosted compute you call from Python, Runnel is a pipeline engine you install in your own cloud account. When to pick which.

Modal and Runnel get compared because both get people onto GPUs without much ceremony. They are different kinds of thing. Modal is a hosted platform: you decorate Python functions and they run on Modal's machines, starting in seconds. Runnel is software you install on a Kubernetes cluster you own, and it runs pipelines there.

So the first question is simple. Do you want somebody else's computers, or your own?

## What is different

| | Runnel | Modal |
|---|---|---|
| Where it runs | your cluster, in your cloud account | Modal's cloud |
| You pay | your cloud provider, at its prices | Modal, for what you use |
| You write | a YAML graph of containers | Python with Modal's SDK |
| A step is | any image that reads stdin and writes stdout | a Python function in an image you describe in code |
| Shape of the work | pipelines: sources, transforms, sinks, queues | functions, jobs, web endpoints |
| Open source | yes, Apache 2.0 | the client is; the platform is not |
| Operated by an agent | 45 tools in the console's MCP server | check their docs for the current state |

## Where Runnel fits better

The data may not leave your account. Records, checkpoints, logs and history stay in your pods and your bucket. There is no control plane of ours.

You already pay for a cloud, with committed spend or credits, and want GPU work to use it. Runnel schedules nodes on the node classes you define, spot ones included, and a node that loses its machine is replaced and goes on.

The work is a pipeline. Read from Kafka or a bucket, transform, run a model, write to a warehouse, on a schedule or from a queue. Runnel has those parts ready.

## Where Modal fits better

- You have no cluster and do not want to run one. This is the big one: Modal has nothing to install.
- You serve models behind an endpoint. Runnel runs pipelines to an end; it does not serve requests.
- You need capacity that appears in seconds and costs nothing when idle, without setting up autoscaling yourself.
- You write Python and want infrastructure to be a few decorators.
- You want a company with a support team behind it. Runnel is alpha, built by one person.

## Try it

You can see whether Runnel suits you without a cloud account. With Docker on a laptop:

```
brew install runnel-stream/tap/runnel
runnel up
```

The [recipes](https://runnel.stream/recipes) include a GPU one, batch inference from a queue. Modal changes quickly, so check its docs before deciding on anything said here.
