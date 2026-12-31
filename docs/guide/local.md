# Runnel on your machine

`runnel up` runs Runnel on one machine, in Docker. It is for trying Runnel
and for writing pipelines, not for data you cannot lose. You need Docker
and the `runnel` binary; you need no Kubernetes cluster, no bucket and no
cloud account.

**Tried on one machine.** One end-to-end test has passed, on macOS with
Apple Silicon and Docker Desktop: `up`, a run, `down`, `up` again with the
run still in the history, `down --delete-data`. Linux, Windows,
`runnel queue --local` and the console in a browser are untried. What this
page says beyond that test comes from the code.

Under it is a Kubernetes cluster of one node, made with kind and named
`runnel-local`. It runs in one Docker container,
`runnel-local-control-plane`. Installing Runnel on a cluster of your own is
in `deploy/README.md`.

- [What it needs](#what-it-needs)
- [Start it: runnel up](#start-it-runnel-up)
- [See a Run survive a lost pod: runnel demo](#see-a-run-survive-a-lost-pod-runnel-demo)
- [See it: runnel status](#see-it-runnel-status)
- [Stop it: runnel down](#stop-it-runnel-down)
- [The other commands: --local](#the-other-commands---local)
- [Queues](#queues)
- [Files and access](#files-and-access)
- [When it does not work](#when-it-does-not-work)
- [Limits](#limits)

## What it needs

- Docker, running, with the `docker` command on your `PATH`.
- At least 2 CPUs and 4 GB of memory given to Docker. On a Mac this is
  what Docker Desktop's virtual machine is given, in its settings. Docker
  may report less than you set, so `runnel up` refuses only below 3.5 GiB
  as Docker reports it.
- The internet: the images of Runnel come from `ghcr.io/runnel-stream`, and
  the images of the cluster and of MinIO from their own registries. Nothing
  is built on your machine.

## Start it: runnel up

```text
$ runnel up
Docker: ok (… CPUs, … GiB)
Creating the local cluster runnel-local ... done
Installing Runnel 0.1.0 ... done
A new cluster: starting a sample Run (recipe first-pipeline) in project demo, environment dev
Environment dev of project demo made; waiting until it is Ready
Rill js@0.2.1 installed
Rill json-csv@0.1.1 installed
Run first-pipeline-… started: 3,000 generated orders, about a minute. Find it in the console under project demo.
For an agent: runnel mcp --local
Stop it with: runnel down   (keeps your data; --delete-data removes it)
Ctrl-C closes the console; Runnel keeps running.
Opening the console of context kind-runnel-local (cluster https://127.0.0.1:PORT)
Console: http://127.0.0.1:PORT/?key=…
The link works once, within 10 minutes. Ctrl-C stops runnel console.
```

This is what the code prints, not a recorded run. After each `done` it also
prints how many seconds the step took. The first start has every image to
pull.

It creates the cluster, or starts it when it is stopped, installs Runnel
and waits until it is available. Then it opens the console in your browser
and serves it until you press Ctrl-C. **Ctrl-C closes the console only: the
cluster, and the runs in it, go on.** Open the console again with `runnel
console --local`, and stop the cluster with `runnel down`.

On a cluster that has no project yet, `up` also starts a sample Run, so
that the console has something to show: it makes the project `demo` with
the environment `dev`, installs the two rills the recipe `first-pipeline`
needs, starts a Run of it with 3,000 orders (about a minute), and opens the
console on that Run. If the sample does not start, `up` says why and goes
on: Runnel is installed either way. A cluster that already has a project
gets no sample, and `--no-sample` leaves a new one empty.

You can run `runnel up` again at any time. With a newer `runnel` binary it
brings the installed Runnel to that version. A released binary does not
install over a newer Runnel; a development build installs over any release,
with a warning.

The install has one coordinator, a MinIO as its object store, and the rills
`router`, `devnull`, `random`, `inline` and `mock`. Install the other rills
from the console (see [Rills](rills.md)).

| Flag | Default | Meaning |
|---|---|---|
| `--no-console` | off | end once Runnel is available, without the console |
| `--no-sample` | off | start no sample Run on a cluster that has no project yet |
| `--tag T` | the version of the binary, without its `v` | the tag of Runnel's images. A binary that is not a release has no default and needs the flag |
| `--registry R` | `ghcr.io/runnel-stream` | the registry of Runnel's images |
| `--wait D` | `5m` | how long to wait for Runnel to be available. The installer and then `runnel up` itself each wait this long at most, so it can take up to twice the time. With `0` it does not wait: Runnel may not run yet when `up` ends, and the console may not open |

If the first pull takes longer than `--wait`, run `runnel up` again: it goes
on where the first one stopped.

## See a Run survive a lost pod: runnel demo

```text
$ runnel demo
Starting a Run of three nodes in project demo, environment dev: orders writes 3,000 rows, work marks each, end takes them
Run survive-1798677746 started (about 1m0s). Watch it: runnel console --local
work is writing; its pod is deleted in 15s
Deleted pod survive-1798677746-351852f8-work-1 without warning, after work had written 54.5 KiB
  work: backoff, attempt 1, has written 57.5 KiB
  work: running, attempt 2, has written 57.5 KiB
Run survive-1798677746 succeeded
  orders  succeeded  attempt 1  wrote 138.5 KiB
  work    succeeded  attempt 2  wrote 169.0 KiB
  end     succeeded  attempt 1  wrote 0 B
Checked what work wrote: rows 1 to 3,000, each once and in order. None lost, none twice.
```

This is a recorded run on one Mac (Runnel 0.3.9 images), with the progress
lines shortened.

`runnel demo` starts a Run of three nodes in project `demo`, environment
`dev` (made when missing): `orders` writes numbered rows, `work` marks each
with a JavaScript function, `end` takes them. After `work` has written for
15 seconds the command deletes its pod with no grace period, which is what
the node sees when its machine is taken away. Runnel starts the node again
and it reads on from the row it had reached; `orders` and `end` keep
running meanwhile. At the end the command downloads everything `work`
wrote and checks that the rows are 1 to N, each once, in order. It exits
with 1 when the Run fails or a row is missing or doubled.

It deletes a pod in the cluster of `runnel up` and in no other: it takes no
`--kubeconfig` and no `--context`. `--rows N` (1000 to 20000, default 3000)
sets how long the Run takes, at 20 ms a row.

What it does not show: the loss of the whole machine with the coordinator
on it (the local cluster has one node), and a node that keeps state of its
own between rows.

## See it: runnel status

```text
$ runnel status
Local cluster runnel-local: running
Runnel: v0.1.0
Open the console with: runnel console --local

NODE CLASS  NODES  GPUS  OLDEST  IDLE SINCE
(other)     1
```

The table counts the nodes of each node class ([Are my GPU nodes
gone?](operations.md#are-my-gpu-nodes-gone)); the local cluster has one node
and, unless you make some, no node classes. `runnel status --context C`
shows the same of another cluster.

The first line says `running`, `stopped`, `not created`, `create did not
finish`, `being created or deleted` (another `runnel up` or `runnel down`
is running) or `not in this Docker` (see [Another
Docker](#another-docker)); the next ones say more. The console has no fixed address: it
is served only while `runnel up` or `runnel console --local` runs, on a free
port.

## Stop it: runnel down

```text
$ runnel down
Stopped. Your data is kept; runnel up starts it again.
```

It stops the container. Projects, pipelines, the run history and what MinIO
holds are kept in it, for the next `runnel up`. A run in progress stops with
the container; how it goes on after the next `runnel up` is untried, so let
your runs end first.

```text
$ runnel down --delete-data
Deleting the local cluster runnel-local and all its data (runs, history, MinIO objects).
```

This deletes the cluster with everything in it. It does not ask first. All
the data, MinIO's too, is on a volume of the container, so nothing of it is
left. The kind node image stays in Docker; remove it with `docker image rm`
if you want the space.

## The other commands: --local

These commands take `--local` in place of `--kubeconfig` and `--context`,
and then act on the local cluster:

```sh
runnel console --local --open
runnel mcp --local
runnel runs list --local
runnel cost --local
runnel credential list --local
runnel queue stats videos --local --namespace demo-dev --service-account queue-user
```

`--local` together with `--kubeconfig` or `--context` is an error. Without
`--local` the commands work as before and never use the local cluster by
themselves.

For a coding agent, Claude Code here (see [Coding agents](agents.md)):

```sh
claude mcp add runnel -- runnel mcp --local
```

`runnel cost` shows no amounts until you make a price list (see
[Cost](cost.md#prices)).

## Queues

`runnel queue --local` finds the coordinator and its CA by itself, but you
must give `--namespace` and `--service-account`. The namespace of an
environment is `<project>-<environment>`. The service account does not
exist until you create it, as [Queues](queues.md#access) says. This needs
`kubectl`. For the environment `dev` of the project `demo`, on a Mac:

```sh
KC="$HOME/Library/Application Support/runnel/local/kubeconfig"
kubectl --kubeconfig "$KC" --context kind-runnel-local -n demo-dev \
  create serviceaccount queue-user
kubectl --kubeconfig "$KC" --context kind-runnel-local -n demo-dev \
  create rolebinding queue-user --clusterrole=runnel-queue-admin --serviceaccount=demo-dev:queue-user

runnel queue push videos -f links.txt --param link \
  --local --namespace demo-dev --service-account queue-user
```

You can also push items from the console or through `runnel mcp --local`,
without a service account.

## Files and access

The kubeconfig of the local cluster is in a directory of its own:

| System | File |
|---|---|
| macOS | `~/Library/Application Support/runnel/local/kubeconfig` |
| Linux | `$XDG_CONFIG_HOME/runnel/local/kubeconfig`, or `~/.config/runnel/local/kubeconfig` |

Only your user can read it. It gives full access to the local cluster.
`runnel up`, `down`, `status` and `--local` never read or change
`~/.kube/config`, and they ignore the variable `KUBECONFIG`.

Before they use the kubeconfig they check that it names the context
`kind-runnel-local` and an address of this machine, and refuse it
otherwise.

Beside it, the file `owner` records which container `runnel up` created. A
container named `runnel-local-control-plane` that is not the recorded one is
never started, stopped or deleted; the one exception, after a creation that
did not finish, is [below](#when-it-does-not-work). Do not delete `owner`:
without it Runnel no longer takes the cluster for its own.

MinIO's credentials are public. It is reached only from inside the cluster.

### Another Docker

`owner` also records which Docker the cluster was made in. If you switch to
another one (`docker context use`, the variable `DOCKER_HOST`, or another
program that provides Docker), the cluster is still in the first. `runnel
up` and `runnel down`, also with `--delete-data`, then do nothing and fail,
and `runnel status` reports it: `the local cluster was created under another
Docker context or daemon`. Switch back and run the command again. If that
Docker is gone for good, and the cluster with it, remove the file `owner`;
then `runnel up` makes a new cluster.

## When it does not work

- **`Docker has …; Runnel needs 2 CPUs and 4 GiB`**: give
  Docker more in its settings, then run `runnel up` again.
- **`Docker is not running`**: start Docker.
- **`the Docker container runnel-local-control-plane exists, but Runnel did
  not create it`**: nothing was done to it. If you do not need it, remove it
  by hand as the message says, then run `runnel up`.
- **``a previous `runnel up` did not finish creating the local cluster``**:
  `runnel up` does not repair this by itself. Run `runnel down
  --delete-data`, then `runnel up`. The first deletes the kind cluster named
  `runnel-local` and its data, whoever made it.
- **`the local cluster was created under another Docker context or
  daemon`**: see [Another Docker](#another-docker).
- **`the cluster runs Runnel …, newer than this CLI`**: use a `runnel`
  binary of that version or later. Your data is not affected.
- **`another runnel up or runnel down is running`**: wait until it ends.
- **The cluster does not answer, or Runnel does not become available**: run
  `runnel up` again. If it stays like this, `runnel down --delete-data` and
  then `runnel up` start over; that deletes all local data.
- **`starter rills not installed`**: Runnel works, but the registry could
  not be reached. Run `runnel up` again later.

`runnel up`, `down` and `status` exit with 0 when all went well, 1 when
something failed and 2 when the command line is wrong. `runnel status` exits with 0 also when the
cluster is stopped, not created or in another Docker.

## Limits

- One machine: the loss of a node and the behaviour of spot machines cannot
  be shown.
- No GPU.
- Rills built only for amd64 (`pytorch`) do not run on Apple Silicon.
- `runnel up` asks for 4 GB of memory for Docker. How much Runnel uses has
  not been measured; your own pipelines need theirs on top.
- Not for data you cannot lose: there is one copy, in a Docker container.
- Not for production.
- No platform has been tried yet: not macOS, not Linux, not Windows, with
  or without WSL2. On Windows two `runnel up` or `runnel down` at the same
  time are not kept apart.
