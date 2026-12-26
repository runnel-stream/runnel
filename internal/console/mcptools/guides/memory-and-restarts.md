# Memory and restarts
How to read memory samples, tell a real out-of-memory kill, and know which failures use up a run's restarts.

## Memory in `run_samples`

- `memCurrent`: the container's memory at that moment.
- `memPeak`: the most it has been so far. 0 when the machine's kernel does
  not report it.
- `memLimit`: its limit. 0 means no limit.
- `oom`: a process of the container was killed for memory since the sample
  before.

**Memory at the limit is not by itself a problem.** `memCurrent` and
`memPeak` include the file cache: a program that reads or writes large
files fills it up to the limit, and the kernel gives it back when memory
is needed. No tool splits file cache from the program's own memory. Do not
raise a limit only because `memPeak` equals `memLimit`.

## A real out-of-memory kill

- `get_run`: the node's `lastFailure.reason` is `OOMKilled`. If the run
  failed for it, `failureClass` is `oom`.
- `run_samples`: a sample with `oom` true. It can be missing when the whole
  container was killed at once, so trust `lastFailure` first. `oom` true
  without a failure means that a child process was killed and the program
  went on: look in `run_logs` for a lost worker.

What to do: have the program hold less at once (smaller batches, fewer
workers, streaming instead of loading whole files), or raise
`resources.limits.memory` of the node. Shared memory (`/dev/shm`) counts
against the limit too.

## The limit must fit the machine

A limit above what the class's machine has protects nothing: the machine
runs out first, and Kubernetes may evict the pod. `lastFailure.reason` is
then `Evicted`. Such an eviction does not count as a failure, so the node
can start again and be evicted again without the run ever failing.

Before raising a limit, read the class in `list_node_classes`. Its
`description` is written by the installation's admin and may name the
machine's size; `resources` are only the defaults for its pods. If the size
is not there, ask the user: no tool shows it. For more memory than the
machine has, choose another class. Set the memory request too, near what
the program really needs, so that the pod is placed where it fits.

## What counts against `maxRestarts`

A run fails when a node has failed more than `maxRestarts` times (default
3) in a row without progress. Progress is more released output than at any
counted failure before, or more input read for a node that no other node
reads from. An `atomic` node releases nothing until it succeeds, so, when
other nodes read from it, its counted failures simply add up.

Counted (`lastFailure.counted` is true):

- the program exits non-zero, or is killed by a signal of its own;
- `OOMKilled`;
- the shim's exits 87, 88 and 93;
- an eviction for going over the pod's own limits, such as its disk
  (`ephemeral-storage`).

Not counted (`counted` is missing or false):

- the machine was lost, or a spot machine was taken back;
- the pod was deleted, preempted, or evicted for the machine's sake;
- the shim was told to stop (exit 91), or a replica was replaced (exit 92).

Uncounted restarts never fail the run, however many. The wait before each
new attempt grows while there is no progress, to 2 minutes by default. Many
of them on a spot class mean that machines are taken back often: suggest
checkpoints or a class that is not spot.

No restart at all: exits 86 and 89, and an image that cannot be pulled past
the deadline. The node and the run fail at once.

In a parallel node, a failure while a replica holds a batch is charged to
that batch, not to the node: `lastFailure.message` starts with `charged to
the batch the replica held` (after its slot) and `counted` is missing. The
run fails once one batch has failed more than `maxRestarts` times.

`start_run` has no argument for `maxRestarts`; a Queue and a Schedule have
`spec.maxRestarts` for the runs they start. More restarts do not repair a
program that fails the same way each time.
