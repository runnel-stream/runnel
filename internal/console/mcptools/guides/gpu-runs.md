# GPU runs
How to ask for a GPU, how to read a GPU node's samples, and what low GPU use means.

## Asking for a GPU

- Call `list_node_classes`. Read each class's `description` (the machine)
  and `resources` (what its pods get by default). Put the class's name in
  the node's `nodeClass`.
- Set `resources.limits["nvidia.com/gpu"]` on the node, unless the class's
  `resources` already have it. Without either, the pod is given no GPU.
- A resource the node sets itself, as a request or a limit, replaces the
  class's default for that resource.
- The same answer counts the nodes (machines) each class has now: `nodes` 0
  means the GPU nodes are gone, `idleSince` since when no run is on them.

If the machine is not there yet, the run waits. Spot GPU machines can be
scarce: the run's `message` in `get_run` then says `the autoscaler could
not add one: …` with the cloud's reason. It keeps waiting and is not
failed for that. See the guide `diagnose-run`.

## What `run_samples` shows

One sample every 30 seconds. On a GPU node each has `gpus`, one entry per
GPU: `index`, `utilPercent` (0 to 100), `memUsed`, `memTotal` (bytes).

- The numbers are of the whole GPU, whichever process uses it.
- Each is one short reading per 30 seconds, not an average over them. Work
  that comes in bursts shows zeros between spikes. Never judge by one
  sample: read ten or more and look at how many are near zero.
- `gpus` is missing in an attempt's last sample, in attempts shorter than
  30 seconds, when a reading failed, and when the container has no
  `nvidia-smi`. Missing is not zero.
- Samples arrive every 5 minutes and at the attempt's end. A run that just
  started has none yet, and the newest can be 5 minutes old.
- The tool returns the first 500 samples of an attempt, about 4 hours. It
  cannot show what came later.

To see whether the program found the GPU at all, have it write that to
stderr (`torch.cuda.is_available()` in PyTorch) and read `run_logs`.

## Low GPU use

First compute the cores in use between two samples: the difference of
`cpuSeconds` divided by the seconds between their `ts`. Compare with the
CPU the node asked for (`pipelineSpec` in `get_run`, or its class).

- **GPU low, CPU near what the node may use.** The GPU waits while the CPU
  prepares data (decoding, augmenting, tokenising). Give the node more CPU
  and the program more loader workers, or prepare the data in a node
  before this one.
- **GPU low, CPU low.** The program waits for input or output: a download,
  a bucket, a disk, or its stdin. If the node before it still runs and
  `lagBytes` in `get_run` stays near 0, that node is too slow. Otherwise look
  at how the program reads its data: many small reads one after another
  are a common cause. Read ahead, or read in parallel.
- **GPU zero in every sample, `memUsed` near zero.** The program probably
  does not use the GPU. Check its log.
- **GPU high.** The GPU is the limit; more CPU will not help.

What you cannot see through these tools: whether the CPU was throttled,
disk and network rates, and which process used the GPU. Say so instead of
guessing, or have the program log the time it spends loading and computing.

## GPU memory

`memUsed` far below `memTotal` in every sample means room for a larger
batch, which often raises GPU use as well. Go up in steps: a peak between
two samples is not seen, and a program that asks for more than the GPU has
fails by itself. That error is in `run_logs`; it is not `OOMKilled`, which
is about the machine's memory.

## Checkpoints with the `pytorch` rill

- Save into `RUNNEL_CHECKPOINT_DIR`: write a `.tmp` name, rename it, a new
  name for each checkpoint, and keep at least two.
- A saved file reaches the bucket up to two sync intervals later (about two
  minutes by default). Exit 0 copies everything; any other end copies
  nothing more.
- A restarted node starts from the beginning with that folder filled from
  the bucket: the program must load the newest checkpoint itself.

Read the rest with `get_rill` before writing the node. On spot machines a
GPU node without checkpoints repeats all its work after each loss.
