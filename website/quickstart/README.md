# The recordings behind the quick start on the home page

The two terminal windows on the home page are built by `../build.py` from the
four files here. The build stops when a line it shows is not in a recording.

Recorded on 30 December 2026 on a Mac with Docker Desktop, with the released
`runnel` 0.3.7 and Claude Code 2.1.358.

| File | What ran |
|---|---|
| `1-brew-install.cast` | `brew install runnel-stream/tap/runnel`, with `y` given to Homebrew's question about trusting the tap |
| `2-runnel-up.cast` | `runnel up --no-console` |
| `3-claude-mcp-add.cast` | `claude mcp add runnel -- runnel mcp --local` |
| `4-claude-session.jsonl` | one Claude Code session in print mode (`claude -p`, `--output-format stream-json`), every event with the second it arrived |

The `.cast` files are asciicast v2: play one with `asciinema play`.

## The session

The agent had the tools of `runnel mcp --local` and no others from outside
Claude Code, allowed in advance (`--allowedTools mcp__runnel`). Its first
line in the file holds the whole command, the prompt included. It was the
first and only take.

## What was changed in the files

- Paths of the machine: the home folder is `~`, the working folder `/tmp/demo`.
- In the Homebrew recording, the names of the other taps on that machine are
  `other/tap`.
- In the session's first event, only the model, the versions, the servers and
  the tool names are kept. From its last event the session id and the date the
  sign-in ends are removed.

Nothing else: no line was added, reordered or reworded.

## What the page leaves out

- It plays faster than it happened: the install took 51 seconds, the session 62.
- From Homebrew's output it shows five lines.
- Claude Code's own `ToolSearch` calls, which load tool definitions, are not
  shown. Each call to Runnel is, in order, with a summary of its result that
  the build computes from the recorded JSON.
- Of the agent's answer it shows the first paragraph and the note on the CSV
  node, as they were written.
