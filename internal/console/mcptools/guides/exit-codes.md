# Exit codes
What a node's exit code means, whether it is retried, and what to do next.

Read the code in `get_run`: `nodes[].lastFailure.exitCode`, with `reason`
and `message` beside it. A code that is missing is 0 or unknown: use
`reason`. For earlier attempts, `run_spans` has `exit_code` on each `node
attempt` span.

A node's program runs under Runnel's shim. Codes 86 to 93 are the shim's
own; every other code is the program's.

## The program's own exit

- **0**: done. If the shim was told to stop first, the attempt still ends
  with 91.
- **Any other code**: the attempt failed. It counts, and the node is
  started again until it has failed more than `maxRestarts` times in a row
  without progress. Read the end of `run_logs`, with `attempt` for an
  earlier one.
- **128 + N**: the program was killed by signal N. 137 is SIGKILL: check
  `reason` for `OOMKilled` (the guide `memory-and-restarts`).
- **A program that exits with 86 to 93 itself** is reported as exit 1. The
  shim's line in `run_logs` names the real code.

If `reason` is `Unknown` or `ContainerStatusUnknown`, the machine was lost
and the code says nothing. The restart is not counted.

## The shim's codes

**86: the replayed output differs.** The run fails at once. A `replay` node
that was restarted wrote other output than the first time (random numbers,
the time, an order that changes, a source that changed). Make the program
write the same output for the same input, or give the node another
`recovery`: `atomic` passes output on only once the node succeeds.

**87: unclaimed stdout.** Counted. The program wrote to stdout on a node
without outputs, or, with several outputs, wrote lines that no `route`
message claimed. Send logging to stderr, or declare the output, or fix the
route messages. The description of `apply_pipeline` has their form.

**88: a bad control message.** Counted. A line on stderr with the key
`runnel` was malformed or not allowed there, such as a checkpoint from a
node whose `recovery` is not `checkpoint`. Fix the program.

**89: fatal.** The run fails at once. The run's `message` has the reason:

- a command that cannot start: check `command` and what the image holds;
- an authentication or protocol error between the node and Runnel: not the
  program's fault, tell the user;
- data the node needs is gone from the store: a retry cannot bring it back.

**90: superseded.** A newer attempt of the node exists. An older attempt
that ends so is ignored. If the newest one does, the run fails.

**91: told to stop.** Not counted. The pod was stopped from outside (its
machine drained or taken back, the pod deleted), or the shim could not
reach Runnel's coordinator in time after its start. The node is started
again; there is nothing to fix in the program. If it repeats, read
`run_logs`: a line about no handshake within the connect deadline means
that the coordinator was not reached. Tell the user.

**92: replace this replica.** Only parallel nodes. Not counted: the batch's
failure was already reported, or its batch was taken away. Look for the
batch's failure in the log, not at this code.

**93: the worker failed before it was ready.** Only parallel nodes whose
worker announces that it is ready. Counted against the node, not a batch:
the worker cannot start or load. Read `run_logs` with the `slot`.

## Which to act on

- 86, 88 and most of 87: fix the program or the node, then `apply_pipeline`
  and `start_run`. Another run without a change will fail the same way.
- 89: read the reason first.
- 91, 92: no action.
- 1 and other codes of the program: the log decides.
