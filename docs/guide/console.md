# The console

The console is a web page for Runnel's projects: you make projects and
environments there, see what each environment holds and runs, build and
edit Pipelines on a canvas, make and change Queues, start runs, read a
node's logs and store Secrets. It runs in the cluster, as the
Deployment `runnel-console` in `runnel-system`, and you open it from your
machine with `runnel console`.

Installing it is part of `runnel install`; opening it is in
`deploy/README.md`, "Open the console". This guide says what each screen
shows, where the data comes from, how the page stays current, and how the
console is protected.

Contents:

- [The screens](#the-screens)
- [The pipeline editor](#the-pipeline-editor)
- [Where the data comes from](#where-the-data-comes-from)
- [Live updates](#live-updates)
- [Security](#security)
- [Known limits](#known-limits)

## The screens

The page is a single-page app (React, built into the console binary). The
address bar holds the screen after `#` (`#/projects`,
`#/projects/<project>/<environment>?tab=runs`, …), so any screen can be
bookmarked or reloaded. Every screen has its own loading, empty and error
state; when the run history cannot be read, a banner says so and the
screens show what is live.

- **Shell:** a sidebar with the dashboard, the projects and the cluster
  settings, and a light, dark or system theme. The dashboard shows the
  install's run statistics, its newest runs and a cost card: the
  cluster's burn rate, today's amount (since 00:00 UTC), and the last
  day's amount of each project and of the overhead lines `system` and
  `idle` (see [Cost](cost.md)). Projects lists every
  Project with its environments and their phases (Creating, Ready, Failed,
  Removing), and makes a new project with an optional first environment.
  Cluster holds the install's settings, a tab each (see below).
- **Cluster settings: Credentials:** each Credential with its kind, source
  (and its service account or role ARN), the projects it is granted to,
  the projects it is the default for, its last mint and its last failure,
  and the warning of an `aws-keys` source. Create or edit one (the kind is
  fixed once made; saving sends every field, so nothing left unchanged is
  cleared), write its material, or delete it (refused while live Runs use
  it, naming them). Material is write-only: it is typed into a dialog,
  sent once, never shown again and dropped when the dialog closes; a
  second write replaces the first. A new Credential opens the material
  dialog after it is saved (except `gcp-impersonate`, which may use the
  broker's own identity), and so does an edit whose answer says the
  material must be written again. Whether material was written shows only
  as a last failure once a mint has failed.
- **Cluster settings: Node classes:** the node classes, with what each
  requests and is limited to, the nodes it has now, their GPUs and since
  when they are idle ([Are my GPU nodes
  gone?](operations.md#are-my-gpu-nodes-gone)).
- **Cluster settings: Prices:** the price list the cost meter prices each
  minute by ([Cost](cost.md#prices)): its entries in order (a machine
  takes the first whose labels all match its own), each with its labels,
  price per hour and whether it is shared; add, edit, move up or down, or
  remove one, and set the currency (a label only). Every change writes
  the whole list with the revision it was read at; when someone else
  changed it meanwhile, the change is refused and the list can be read
  again. Below it, the machine groups seen in the last 24 hours (instance
  type, spot, zone, the entry that priced them, machines and
  machine-hours), where a group without a price has **Set price**, which
  opens a new entry selecting its instance type and spot label; and the
  cluster's cost of the last 24 hours by line (projects, system, idle).
- **Cluster settings: Rills:** the installed rills with their name (and
  title), category, latest version, number of versions, registry and the
  kinds of credential they need (a "network" badge when they may reach
  the network), searched by name, title or description and filtered by
  category. **Install from registry** picks a registry and opens its scan
  (see Registries). A row opens the rill, one version at a time (the
  newest first): its pinned image and install time, its ports (input
  media type, or none for a source; each output with its media type;
  dynamic outputs), the credentials it needs (kind, name, optional,
  scopes, permissions), whether it may reach the network, its config
  schema (as the form it draws in the editor, a preview that saves
  nothing, or as written: **Form** and **Schema**), the Pipelines that use it (`<namespace>/<pipeline>`) and its
  docs, shown as plain text (Markdown is not rendered). **Delete this
  version** is refused while a Pipeline names the version, and the
  refusal names them; after a delete the newest remaining version shows,
  or the dialog closes when none remains.
- **Cluster settings: Registries:** each RillRegistry with its url, its
  repositories ("all" when it names none, so the registry's own list is
  read) and badges for `private` (pull credentials are set) and
  `insecure` (read over plain HTTP). Add one (name, url without a scheme,
  repositories and hidden ones, one path per line, and insecure), edit
  one (only its repositories and hidden ones; the url and insecure are
  fixed once made, and saving sends them as stored), set its pull
  credentials, or remove it (refused while rills installed from it
  remain, naming them; a pull secret Runnel did not make is left in place
  and the toast says so). Credentials are the text of a
  `~/.docker/config.json` with an `auths` object; they are write-only,
  typed into a dialog, sent once, never shown again and dropped when the
  dialog closes; a second write replaces the first.
  **Scan** opens a dialog that reads the registry's newest version of
  each repository (every version with **All versions**), listing each
  repository as it is read with its tag count and time, or its error.
  Then it lists the candidates: name (and title), category, version and
  size, with **Install** for a rill not yet installed, "Installed" for one
  that is, and the reason for an image that is not a rill. Install pins
  the tag to its digest; several may run at once, and a refusal shows
  under its row. A scan that fails, or whose stream ends before its
  result (a dropped connection), says so and offers **Scan again**.
  Closing the dialog ends the scan. Titles come from image labels and are
  shown as text.
- **Cluster settings: History:** read-only SQL over the run history
  (see [Run history](history.md)). Beside the editor are the views
  `runs`, `run_records`, `mints` and `cost`, each opening to its columns and
  their DuckDB types, read from `information_schema.columns` through the
  same query route; a view's name fills an empty editor with
  `SELECT * FROM <view> LIMIT 100`, or goes in at the cursor. **Run** (or
  Ctrl/Cmd+Enter) sends the text as it is; **Cancel** stops the request.
  The result shows each column with its type, 500 rows a page; `null` is
  shown apart from an empty string, and a long value is cut to one line
  and opens whole, as text (JSON pretty-printed), on a click. A result
  past 10,000 rows (or 32 MiB) says it was cut. A refused query shows
  the server's text and keeps the SQL; a timeout or a busy or starting
  sidecar offers **Run again**. The SQL is kept only while the page is
  open. Without run history the tab says it is not configured.
- **Project hub:** one environment of a project at a time, picked in the
  header, with a tab each:
  - **Home:** the environment's phase, Bundle revision and node class, a
    graph of its Pipelines and Queues (arrows where data flows, nodes
    coloured by the newest Run's phase), the project's run statistics and
    the newest runs.
  - **Pipelines:** each Pipeline, whether the operator found it valid (and
    why not), its size and its last run; open it, start a run (with params
    when the Pipeline declares them) or delete it.
  - **Runs:** the environment's runs from the run history, filtered and
    paged; a run opens in the run view.
  - **Queues:** each Queue, its Pipeline, whether it is Ready, its counts
    and the age of the oldest item; push items; create, edit and delete
    the Queues the Bundle holds (see [Queues](#queues)).
  - **Schedules:** each Schedule, its Pipeline, cron and time zone, its
    next fire, its last run and last skipped fire, and whether it is
    Active, Paused or Not ready; pause, resume or run one now; create,
    edit and delete the Schedules the Bundle holds (see
    [Schedules](#schedules)).
  - **Alerts:** each Notifier, its events, pipelines and format, its last
    delivery and counts, and whether it is Active, Paused or Not ready;
    send a test delivery, pause or resume one; create, edit and delete the
    Notifiers the Bundle holds (see [Alerts](#alerts)).
  - **Secrets:** the names of the Secrets the console made; save one (a
    name and key/value rows) or delete one. Values are write-only.
  - **Cost:** what the project, or this environment, cost over the last
    hour, day, 7 days or 30 days ([Cost](cost.md)): spent in the range,
    the burn rate now and today's amount (UTC); bars of the amount per
    step stacked by environment, pipeline or queue (a switch), the
    overhead lines apart, with the minutes the meter did not record
    hatched; the project's queues with what each spent, its mean per
    run (over its runs that ended in the last day, at least 5), its
    waiting items and a projection ("about"); and the cluster's machines
    of the range by type, spot, zone and price group, with their hours
    and amount. When part of the
    time had no price, a note says how many machine-hours and links to
    the Prices tab, and the money figures read "at least". Every money
    figure's tooltip says it is an estimate from the price list. The tab
    reads again every 30 seconds.
  - **Settings:** add or remove environments (with the live runs a
    removal waits for, and a way to stop them) and delete the project.
- **Pipeline canvas:** a Pipeline drawn as a graph from its spec in the
  Bundle, full screen, and edited there: see
  [The pipeline editor](#the-pipeline-editor).
- **Run view:** the same canvas for one run, each node coloured by its
  phase, under the run's header (phase, times, its cost when the run
  history has points of it, run again, stop). Below
  it are the pipeline's runs and the run's timeline. A node clicked opens its panel:
  its output streams, its log (followed while the pod runs, else read
  from the run history, with an attempt picker), its metrics and its
  config. The Metrics tab's **Resources** charts the attempt's memory and
  CPU and, on a node with an NVIDIA GPU, **GPU** (the percent of the time
  the GPU was busy, on an axis of 0 to 100) and **GPU memory** (used, with
  the GPU's total as a dashed limit line), one line per GPU. These are of
  the whole GPU, not of the node's program alone. They need `nvidia-smi` in
  the container (GKE provides it); without it, or without a GPU, there is
  no GPU chart (see "What is kept" in [Run history](history.md)). The Config tab draws the config the run recorded through the
  form of its rill's config schema, read-only whatever the run's phase (a
  run's config is never edited), or as JSON (**Form** and **JSON**); a
  custom image's config, and that of a rill version no longer installed,
  is JSON only. **Resolved**, under it, holds the node as the run resolved
  it: pinned image, argv, ports, resources. The Output tab (its trigger shows the bytes the node's ports
  hold) reads one port's stream whole, a page of 256 KiB at a time as it
  is scrolled: a finished run's from the start, a live run's from the end,
  followed (**Follow**) until you scroll up (**Jump to latest** follows
  again). Lines that are all JSON objects (the first 100 decide, once per
  port) make a table, a row clicked shows the whole record; anything else
  is shown as text lines. The table and its columns are decided from the
  lines first read, so a live run opened at its end may decide from few
  lines. A line over 256 KiB is shown cut, with how much of it was read. Under
  a stream longer than a page, a position bar jumps anywhere in it, with
  **Start** and **End**; **Download** saves the port as a file. A stream
  trimmed at its start says so above its first line; one that keeps a
  head marks where the bytes after the head were trimmed, and offers
  **Go to start** while the head is not in view. An atomic port of a live
  run releases nothing until its node finishes, and says so.

  The Timeline tab draws the run's trace as bars on one time axis: the
  run, then each node attempt by start (a parallel node's slots apart,
  "node · slot 2"; a retry "node · attempt 2"), and under each attempt its
  sessions (the first 5, then a row that shows the rest). A session whose
  attempt span is not in yet (a live attempt, a span dropped, or an older
  operator) still goes under its attempt, found by node, slot and attempt:
  the record's row, or a row drawn from its sessions, which keeps its
  place when the span comes. A node with more
  than 20 attempts (a parallel node's slots) shows the first 20 and every
  failed one, then a row that shows the rest. Spans that name no node are
  listed under the run, the first 5 and then a row that shows the rest. A failed row's bar is red
  and the row shows its error type (`oom`, `timeout`, …). The engine marks
  only failed spans; a node attempt with no status takes its node's phase
  from the run record, and once the run has ended an attempt the record
  still has running is green if the run succeeded and grey (cancelled) if
  it failed or was cancelled, as the node was stopped with the run. An
  earlier attempt of a retried node with no status is grey, and a session
  with no status is green or cancelled with its attempt, else grey. The
  run's bar keeps the run's phase unless its span failed. The
  rows come from the run's spans; until a node's attempt has one (a live
  run, or spans not yet written), its row is drawn from the run record,
  and a node that never started has a row with no bar. A row clicked shows
  its details beside the bars: start, end, duration, status and message,
  every attribute and the events in time order; a row from the record
  says "No span yet". While the run is live the spans are read again every
  10 s, and after it ends every 5 s (at most 6 times) until the run's own
  span is in. At most 5,000 spans (8 MiB) are shown; when some are cut, a
  line under the rows says "Not every span is shown." A run that has
  ended with no span at all, once its spans are read for the last time,
  says "No trace was kept for this run." under the rows.

  While a running run's page is open, its counters update every second
  from the run's live stream: an edge moves, and its label shows a rate
  beside the bytes, only while bytes flow along it (its node's dot pulses
  only then too), and a node's card shows the bytes waiting for it to
  read. The node panel's header names the rill and version, or the image
  tag, the node ran. Without the live stream the page falls back to the
  counters of the run read again every 3 seconds, which move an edge but
  give no rate.

The API behind the screens, in short:

- `GET /api/envs/{project}/{env}/pipelines/{name}` gives one Pipeline as
  written in the Bundle (`object`), the operator's verdict (`valid`,
  `message`; `valid` is null until the Pipeline is applied) and the
  Bundle's `revision` and `appliedRevision`, and the object's
  `objectRevision` (also sent as `ETag`, see below); 404 when the Bundle
  holds no Pipeline of the name.
- Object revisions and conditional writes. An object's `objectRevision`
  is the first 16 hex digits of the SHA-256 of its canonical JSON (decoded
  with numbers as written, encoded again with sorted keys and no HTML
  escaping), so it does not change when the API server reorders keys or
  escapes text. The API server may rewrite a number (`1.0` as `1`), so a
  write answers the revision of the object as stored, never the body's.
  `GET .../pipelines/{name}` answers it as `objectRevision` and as
  `ETag: "<rev>"`; `GET .../bundle` answers
  `objectRevisions`, one per entry of `objects`, in the same order; every
  `PUT .../bundle/{kind}/{name}` answer (200, 202, and the 504 whose write
  stays) carries the revision of the object as stored by that write (with
  a kept layout, so not always the body's) as `objectRevision` and `ETag`.
  When a Bundle holds two objects of one kind and name, the first counts.
  `PUT` and `DELETE` take `If-Match: "<rev>"`: the write happens only when
  the stored object's revision is `<rev>`, else 412 with
  `{"message": "<Kind> <name> was changed since it was read",
  "objectRevision": "<current, or empty when the object is gone>"}` (and
  the same text in `error`), nothing written. `PUT` takes `If-None-Match:
  *`: created only when absent, else 412 `"<Kind> <name> already exists"`
  with the current revision. The check runs on each attempt of the write's
  optimistic-lock loop. A weak tag, a list, a tag that is not 16 lowercase
  hex digits in double quotes, any `If-None-Match` but `*`, both headers
  at once, or `If-None-Match` on `DELETE` is 400. Without either header a
  write is unconditional, as `runnel mcp`'s tools send it.
- Starting a run creates a Run of a valid Pipeline (named
  `<pipeline>-<unix time>`).
- The console writes a Pipeline or Queue into the Bundle when asked (the
  canvas's saves, the queue forms, a delete); your tooling (or a person with
  `kubectl`) may write the Bundle too, and the applier in the namespace
  applies it. The console's project controller creates each
  environment's (empty) Bundle and empties it when the environment is
  removed, and the console records the names of the Secrets it made in
  the Bundle's annotation `runnel.stream/console-secrets`.
- The canvas keeps its node positions in the Pipeline's annotation
  `runnel.stream/layout`: a JSON object `{"<nodeId>": {"x": n, "y": n}}`
  (finite numbers, nothing else in a position) of at most 64 KiB (65536
  bytes). The operator ignores it. A Bundle write of a Pipeline checks it
  and refuses (400) a value that is too large or not of that shape. A
  write that leaves the annotation out keeps the stored layout (other
  annotations are stored as sent, not carried over); a write that sets it
  to `{}` removes it. This is the write every caller goes through (the
  canvas, `runnel mcp`'s `apply_pipeline`, any other client of the API),
  so a tool that does not know about the layout does not lose it. A
  Queue's annotations are stored as sent. `kubectl` writes of the Bundle
  bypass the rule.
- Removing an environment empties its Bundle, waits for its Queues to be
  pruned and its runs to end, then deletes the namespace; deleting a
  project does the same for every environment.
- Secrets: the console never reads a Secret's values; it lists only the
  names of the Secrets it made (`GET /api/envs/{project}/{env}/secrets`,
  sorted, from the Bundle's annotation). It replaces or deletes only
  Secrets it made itself (it records their names on the Bundle and labels
  them); a Secret of the same name made by anyone else is left alone, and
  the save fails saying so. Names starting with `runnel-` are Runnel's own
  and refused (among them `runnel-pull-*`, the copies of registry
  credentials Runnel makes for rill nodes).

Building the console image needs Node: the Dockerfile's `web` stage builds
the app (`web/`) and the Go stage embeds it. `go build` alone needs no
Node; it embeds a placeholder page that says the UI is not built (`make
web` builds it locally; see `web/README.md`).

## The pipeline editor

The canvas edits a Pipeline in place. Every change is saved and applied
to the environment: there are no drafts, no revisions and no review step.
A save writes the whole Pipeline into the Bundle (`PUT
api/envs/{project}/{env}/bundle/pipeline/{name}?wait=10`, the route
everyone uses), and the applier applies it.

### Making a pipeline

**New pipeline** on the Pipelines tab asks for a name and opens an empty
canvas. Nothing is written until the pipeline has a node: the top bar says
`Add a node to save.`. If a pipeline of that name is already stored, the
canvas opens it instead and says so.

**Add node** opens the palette: the installed rills, grouped as Sources,
Transforms and Sinks, searched by name, title and description, and
**Custom image**, which asks for an image reference. A new card is named
after its rill or image and placed to the right of the others. **Auto
layout** lays the whole graph out again.

Drag from a card's output to another card's input to connect them. The
canvas refuses, as the engine would, a node feeding itself, a second edge
into one input, a cycle, and, where both media types are known, types
that do not match (equal, or either side `*/*`) or anything but
`application/x-ndjson` or `*/*` into a parallel node. The operator's
verdict on save decides the rest. Delete or Backspace removes the
selected card or edge; a card goes with its edges.

Card positions are kept in the layout annotation (see the API list
above). A pipeline written elsewhere without one is laid out
automatically; the first move, connection, added or deleted card stores
every card's position.

### The node panel

A card clicked opens its panel. The name at the top is the node's id:
renaming it moves its edges and position along; a name in use, one that
is not a DNS label, or one over 32 characters is refused with a message. The tabs:

- **Config:** a form drawn from the rill's config schema, or the config
  as JSON (**Form** and **JSON**). A custom image's config is JSON. A
  part of the schema the form cannot draw is edited as JSON, and keys the
  form does not know are kept. The console checks the config against the
  schema as you type (the validate route under
  [Rills and registries](#rills-and-registries)) and shows the problems
  at their fields; the check never blocks a save. A rill without a schema
  says its config is not checked before a run.
  Fields follow the schema's hints (see
  [what a config schema may use](rills.md#form-hints)): a string with
  `x-lang` `sql`, `javascript` or `json` is a code editor (each
  highlighted), and one with `x-lang: text` or
  `format: textarea` a multiline text box; an object whose
  `additionalProperties` are scalars or an enum is edited as key and
  value rows, where an empty or repeated key is marked at its row and
  not written; selects label their choices with `x-enumTitles`; a new
  list item starts with its properties' defaults, and `x-key` names each
  item by one of its properties. Under a field, after its description,
  a number's range (`0 to 255`, `At least 0`) and a select's default
  are shown; a text or number field's default is its placeholder. These
  hints never block anything: the server still checks the config.
- **Ports:** a custom image declares its input and outputs here. A rill
  with dynamic outputs declares only its outputs here; its input is the
  rill's. Other rills list their descriptor's ports.
- **Runtime:** the rill version (or a custom image's image, command and
  args), node class, resources, recovery mode and the parallel block.
- **Environment:** environment variables, each a value or **From
  Secret** (a Secret made in the console, picked by name, and its key).
  A switch to a Secret is saved once both the Secret and the key are set;
  until then the variable keeps its value. Below them, the Credential the
  node gets for each kind it needs: only Credentials granted to the
  project are offered, and **Project default** leaves the choice to the
  project.

A config field marked `x-sensitive` (at any depth) is a password input
with the note "Stored in the pipeline as written; masked in run history.
For a secret, use a sensitive parameter ({{$.name}}) or a Secret." That
is what happens: the value is stored in the Pipeline as typed and is in a
downloaded YAML as written, and run records and views write it `***` (see
[the history guide](history.md#sensitive-values)).
In the JSON view, a config whose schema has sensitive fields (or whose
rill is not installed) stays hidden until **Show and edit as JSON** is
pressed.

### Saving

A save starts 800 ms after the last change. One save is in flight at a
time; changes made meanwhile are sent together when it answers, an undo
back to the pipeline as it was before that save included. The top bar
says where the newest change is:

| Top bar | Meaning |
| --- | --- |
| `Saving…` | A save is waiting or in flight. |
| `Applied` | Applied, and the operator found the pipeline valid (or has not judged it yet). |
| the operator's message, in red | Applied, but not valid. The node the message names is marked on the canvas. |
| the server's message and **Retry** | The save failed, timed out or was not applied. Nothing typed is lost: the next change or Retry sends the newest pipeline. |
| `Add a node to save.` | A new pipeline with no nodes yet: nothing is sent. |
| `Not saved: a pipeline needs at least one node. The stored pipeline keeps its nodes.` | Every card of a stored pipeline was deleted: nothing is sent. |

**Run** is enabled once the pipeline is saved and not found invalid. The
back arrow (`Back to pipelines`) saves first; if that save fails it asks
`Leave without saving?`. Leaving by another route sends the pending save
on its way; if that save fails, the only sign is the toast `Pipeline
"<name>" in <env>: the last changes were not saved.`. Closing the tab with
unsaved changes brings up the browser's leave prompt.

A pipeline needs at least one node, so deleting the last card of a stored
pipeline is not saved: the stored pipeline keeps its nodes, and the top
bar says so. **Run** and **Download as YAML** are disabled until a card is
added, and so is **Copy to environment…**. The back arrow then asks
`Leave without saving?`: "A pipeline needs at least one node, so this
change was not saved; the stored pipeline keeps its nodes. To remove the
pipeline, use Delete pipeline." Leaving by another route shows the toast
`Pipeline "<name>" in <env>: the last changes were not saved.`. A new
pipeline with no nodes has nothing stored, and the back arrow leaves
without asking. To remove a pipeline, use **Delete pipeline** (below).

Undo and Redo (Cmd/Ctrl+Z, Cmd/Ctrl+Shift+Z) keep the last 200 changes of
the open canvas, in memory; typing in a field counts as one change per
pause. Each undo is saved like any change.

When the environment's Bundle changes (another tab, `runnel mcp`'s
`apply_pipeline`, `kubectl`, or a write to any other object of the
environment), the canvas hears it on the event stream and reads the
pipeline again. With no unsaved changes it shows the pipeline as read,
positions included; when that differs from the one shown, the undo
history is cleared. With unsaved changes, the local version is kept and
the read only tells what happened. If the stored pipeline is the local
version, or the one the canvas sent last (a save whose answer was lost
but that landed), it counts as saved, and nothing is said. If it is the
one last saved from this canvas, the change was to another object, and
nothing is said. Otherwise the local version is saved whole over the
other change, with no merge, and a toast says "This pipeline was changed
elsewhere; your version was saved over it." (with no cards left: "This
pipeline was changed elsewhere. Your version has no nodes and is not
saved."). The toast is shown once until the local version is saved. The
other change is then lost: ask whoever made it (an agent, another tab)
what it needed, and make that change again. If the pipeline was deleted
elsewhere, the toast says "This pipeline was deleted elsewhere. Saving
will create it again." and the next save does. A read that fails changes
nothing.

### Pipeline actions

The `…` menu of the top bar:

- **Pipeline settings:** the params schema (with a preview of the run
  form), retention and labels. Labels under `runnel.stream/` are kept as
  they are. **Apply** makes one change.
- **Copy to environment…:** saves first, then writes the whole pipeline,
  under the same name, to another environment of the project. A pipeline
  of that name there is replaced after a confirm (`Replace pipeline
  "<name>" in <env>?`). The positions go with it; when the copy has none,
  the target's stored layout is removed. Only a saved, valid pipeline is
  copied (on the Pipelines tab too: a row's **Copy to environment…** is
  disabled for an invalid pipeline). Secrets and Credentials are referred
  to by name only.
  Credentials are granted per project, so they hold in the target, but a
  Secret is the environment's: if the target has no Secret of that name
  set in the console, the copy is refused there (400) and nothing is
  written. The dialog shows the target's answer: applied, not valid
  there, not applied yet, or not copied.
- **Download as YAML:** `<name>.pipeline.yaml`, the object a save sends
  (no status), sensitive config values included as written, with every
  string quoted so that YAML 1.1 readers (`kubectl apply -f`) and YAML
  1.2 readers read the same values.
- **Delete pipeline:** removes it from the Bundle after a confirm
  (`Delete pipeline "<name>"?`), which says: "Runs that have started go
  on; queues that start it fail to start new runs." Saves not yet sent
  are dropped first; if the server refuses the delete, the canvas stays
  and saves resume. The answer is a toast that names the environment, as
  it may come after you have moved on: `Pipeline "<name>" deleted in
  <env>.`, `Pipeline "<name>" removed from the bundle of <env>.` (not
  applied yet), `Pipeline "<name>" was not deleted in <env>.` (refused),
  or, when the answer is unknown (a timeout, the console out of reach),
  `Pipeline "<name>" may not have been deleted in <env>.`. The canvas goes
  back to the list only if it is still showing that pipeline. The same
  delete from a row of the Pipelines tab shows a refusal, or `Pipeline
  "<name>" may not have been deleted in <env>: <reason>`, in its
  dialog.

### Queues

The Queues tab makes and changes Queues through the Bundle as well.
**New queue** and each row's Edit open a form: the name, the pipeline
(`None (items wait)` leaves items waiting), and the run, retry and
retention fields of the Queue, each with its limits. An empty field takes
the default shown in it; max concurrent 0 pauses the queue. A change
applies to attempts that start after it.

A Queue the Bundle holds that is not live (its apply failed or has not
happened yet) is listed after the others as `Not applied`, with the
applier's message. Edit and Delete are offered only for Queues the Bundle
holds. Deleting a Queue (`Delete queue "<name>"?`) deletes its Runs,
those in progress too (their pods stop), without reporting how they
ended; later its items are deleted from the object store (see
[Queues](queues.md)). The toasts name the environment: `Queue "<name>"
saved in <env>.`, `Queue "<name>" deleted in <env>.`, `Queue "<name>"
removed from the bundle of <env>.`; a delete whose answer is unknown says
`Queue "<name>" may not have been deleted in <env>: <reason>` in its
dialog. Secrets likewise: `Secret "<name>" saved in <env>.`, `Secret
"<name>" deleted in <env>.`.

### Schedules

The Schedules tab lists the environment's Schedules and makes and
changes them through the Bundle, as the Queues tab does. Each row shows
the Schedule's pipeline, its cron and time zone, its next fire, its last
run (a link to the run, with its phase; `Pending` until the run has one),
its state and its last skipped fire. Times are shown in the Schedule's
own time zone with that zone's offset (`2026-12-17 02:00 +01:00`). The
state is `Active`, `Paused` (no next fire is shown) or `Not ready`, with
the operator's reason when you hover it (a bad cron, an unknown time
zone, a missing pipeline, a Run name already taken). A skipped fire reads
`<time> · missed deadline` or `<time> · previous run still running`, with
the operator's message when you hover it.

Each row offers **Pause** or **Resume**, **Run now**, Edit and Delete.
Pause and Resume write the Schedule as the Bundle holds it with
`suspend` changed, and only if no one changed it since the tab read it:
otherwise the toast says it changed elsewhere, the tab reads the
Schedule again, and you look at it and try again. Resuming does not catch up on the fires it missed. **Run
now** starts one run of the Schedule's pipeline with its params, as a
run started from the console (it is not a fire of the Schedule and does
not move its next fire); the toast names the run.

**New schedule** and Edit open a form: the name (a DNS label of at most
63 characters, fixed once made), the pipeline, the cron (five fields:
minute, hour, day of month, month, day of week; no seconds, no `@`
macros), the time zone (an IANA name, picked from the list your browser
knows or typed; empty means UTC), the params (a JSON object, or empty),
overlap (`Skip`, the default: no new run while the last has not ended;
or `Allow`), the starting deadline (default 10m, 1m to 24h: a fire later
than that is skipped), max restarts (0 to 1000, copied to every run)
and Paused. The browser does not read the cron itself: under the field
the console shows the next five fire times, or the operator's message
for a cron or time zone it refuses, and Save stays off until the cron
is accepted. An empty field takes its default; fields the form does not
know are kept as they are.

A Schedule the Bundle holds that is not live is listed as `Not applied`
with the applier's message, as for Queues. Deleting a Schedule (`Delete
schedule "<name>"?`) stops its future fires; its runs are kept, those in
progress too, and stay in the run history. The toasts read `Schedule
"<name>" saved in <env>.`, `Schedule "<name>" paused in <env>.`,
`Schedule "<name>" resumed in <env>.`, `Schedule "<name>" deleted in
<env>.` and `Schedule "<name>" removed from the bundle of <env>.`.

### Alerts

The Alerts tab lists the environment's Notifiers and makes and changes
them through the Bundle, as the Schedules tab does. A Notifier posts to
a webhook when a run of the environment ends: a top-level run that
failed (or succeeded, when asked), or a queue item's run once the item
has ended for good (failed, or done when succeeded is asked for; an
attempt that will be retried is not reported). A queue item whose last
attempt timed out is reported as failed. A run a person cancels is
never reported. A Notifier reports only runs that end after it was
made, and never more than an hour late: runs that ended while the
operator was down for longer are not reported. Each row shows the Notifier's
events, its pipelines (`all` when it names none), its format (`Slack`,
`JSON` or `JSON · signed`), its last delivery, its counts and its state.
The last delivery reads `<time> · <run>` (a link to the run; `test` for
a test delivery) over `delivered · 204` or `not delivered · <message>`.
The counts are `<delivered> / <failed>` runs; tests count in neither.
The state is `Active`, `Paused` or `Not ready`, with the operator's
reason when you hover it (a missing Secret or key, a Secret not set in
the console, a URL it refuses).

Each row offers **Send test**, **Pause** or **Resume**, Edit and Delete.
**Send test** asks the operator for one test delivery and waits up to
15 seconds for it; the button stays off while it waits. The toast reads
`Test delivered (204)`, `Test not delivered: <message>`, or, when the
operator has not answered in time, `Test asked for; the result shows in
Last delivery.`: the request is recorded, and the test may not have been
sent yet. The operator sends at most one test per 5 seconds per
Notifier, and the console serves one caller at a time: a second test
asked while one is waiting, or one replaced by a later one, is answered
with the console's reason under `No answer to the test of notifier
"<name>".` Send test is off on a row the Bundle does not manage. A paused Notifier can be tested; a Notifier that is not ready
answers with its reason. Pause and Resume write the Notifier as the
Bundle holds it with `suspend` changed, and only if no one changed it
since the tab read it, as for Schedules. Resuming never reports the runs
that ended while it was paused.

**New notifier** and Edit open a form: the name (a DNS label of at most
63 characters, fixed once made), the format (`Slack`: one line of text;
`JSON`: the run's details, signed with HMAC-SHA256 when a signing key is
set), the events (`Failed`, `Succeeded`; at least one), the
pipelines (none checked means every pipeline of the environment), the
Secret, the URL key (default `url`), the signing key (for JSON only) and
Paused. No field takes the webhook URL or the signing secret:
create a Secret on the Secrets tab (the form's link opens it in a new
tab, so the form stays; the list of Secrets is read again when you come
back) with the URL under the URL key (and the signing secret under the
signing key), then pick it here by name. The form says which keys the
Secret needs, and flags a URL, or anything with a `/`, typed into a key
field (`Put the URL in the Secret, not here.`). An empty field takes
its default; fields the form does not know are kept as they are.

A Notifier the Bundle holds that is not live is listed as `Not applied`
with the applier's message. Deleting a Notifier (`Delete notifier
"<name>"?`) stops its reports and drops deliveries still being retried;
its Secret is kept. The toasts read `Notifier "<name>" saved in
<env>.`, `Notifier "<name>" paused in <env>.`, `Notifier "<name>"
resumed in <env>.`, `Notifier "<name>" deleted in <env>.` and
`Notifier "<name>" removed from the bundle of <env>.`.

## Rills and registries

Rills are ready-made nodes: container images that carry Runnel's
descriptor label. They are installed once, for every environment, and a
Pipeline node names one as `rill: name@version`. The console's API keeps
them:

| Route | What it does |
| --- | --- |
| `GET api/rills` | The installed rills: name, registry, title, description, category, versions, needs, network, and `ports`, one entry per version in the order of `versions`: `{version, input, outputs, dynamicOutputs, hasConfigSchema}`, where `input` is `{mediaType}` or null (a source), `outputs` are `{name, mediaType}`, and `hasConfigSchema` says whether the descriptor has a `configSchema`. |
| `GET api/rills/{name}/{version}` | One version in full: pinned image, entrypoint, cmd, the descriptor (docs, configSchema) and `usedBy`, the Pipelines (`<namespace>/<pipeline>`) that name it, in a Bundle or as a Pipeline object. |
| `POST api/rills/{name}/{version}/validate` | Checks `{config}` (any JSON; absent or null is `{}`, as at run start) against the version's `configSchema`, as the operator checks the rendered config when a Run starts, and answers `{valid, errors, truncated}`: at most 100 errors, ordered by path then message, and `truncated: true` when more were dropped (left out otherwise); each error is `{path, message}`, `path` a JSON Pointer into the config (`""` for the config itself; a missing property at its own pointer, such as `/url`). Placeholders are allowed: a string that is exactly one `{{$.name}}` may stand for any value, and a string holding one within other text is checked as a string but not against its string constraints (pattern, format, lengths, and an enum or const that allows a string). Messages come from the schema and never quote the config. A version without a `configSchema` answers `{"valid": true, "errors": []}` without looking at the config at all. The version's schema is held to the subset and limits of [the rills guide](rills.md#what-a-config-schema-may-use); one outside them is not compiled and is answered 500 naming the keyword or limit (`rill <name>@<version>: invalid schema: schema uses the keyword "$ref", which is not allowed`). Against a schema, a config over any of five limits is answered 400 with a fixed message ending `not checked` and quoting none of the config (the limits are looked at before the schema is compiled, so the answer is the same for a schema that does not compile): larger than 256 KiB; nesting objects and arrays more than 32 deep; holding more than 10,000 values (every object, array, string, number, `true`, `false` and `null`; keys do not count); with an object key longer than 256 bytes (its raw bytes between the quotes, so `é` counts two and `\u00e9` six); or with a number longer than 64 bytes as written, or whose exponent is over 400 in absolute value (`1e0400` is 400). A config too large to check against its schema is answered 400 too (`config is too large to check against this schema: not checked`). The operator's check at run start holds the same schema subset and limits, with wider limits for the rendered config (512 KiB, 48 deep, 20,000 values; keys and numbers as here), and fails a Run whose config is over one or too large to check; when it fails a Run, the Run's message names the location and what the schema wants, as here, and never quotes the rendered config (which holds the params' values, sensitive ones too); an error inside a value a placeholder put in whole (an object or array param) is reported at the field holding the placeholder as `does not match the schema`, naming none of the value's keys. Errors are collected up to 20,000; past that, checking stops, and the answer holds the first of those collected, which are not necessarily the first of all. A config that only a later `oneOf` branch would excuse (for a placeholder) may then be refused; a config is never called valid because of the cap. The config limits, the schema subset and limits, and the estimate of what a check costs bound it together: the worst pairs measured stay under 64 MB of heap and 2 s. The console checks one config at a time; other calls wait their turn. An unknown rill or version answers 404; a body over 300 KiB, 400 (`invalid JSON body`). It changes nothing and is not audited. |
| `POST api/rills/install` | Installs `{registry, repository, tag}`: the tag is pinned to its digest and the descriptor kept, so an installed version never changes. |
| `DELETE api/rills/{name}/{version}` | Removes a version; refused (409) while a Pipeline names it (in any Bundle, or as a Pipeline object), listing them in `users` as `<namespace>/<pipeline>`. |
| `GET api/registries` | The registries: url, repositories, hidden, `private` (whether credentials are set) and `insecure` (read over plain HTTP). |
| `PUT api/registries/{name}` | Adds a registry `{url, repositories?, hidden?, insecure?}`, or changes its repositories and hidden ones. The url is a host and optional path, no scheme (400 otherwise); repositories and hidden ones have no empty, `.` or `..` segments. The url and `insecure` never change (409): add another registry instead. Without `insecure` the registry is read over HTTPS only, even at a private address; with it, over plain HTTP, credentials included. |
| `PUT api/registries/{name}/credentials` | Writes `{dockerconfigjson}` (the text of a `~/.docker/config.json` with `auths`) as the Secret `<name>-pull` in `runnel-registries`. Answers 204 and never returns the value. |
| `DELETE api/registries/{name}` | Deletes a registry and its credentials; refused while rills installed from it remain. A Secret named `<name>-pull` that Runnel did not write for the registry is left in place, and the answer (200, `warning`) says so. |
| `POST api/registries/{name}/scan` | Scans the registry: Server-Sent Events, a `progress` event per repository (`repository`, `tags`, `ms`, `error`) then one `result` event with the candidates, each marked `installed`. `?wait=1` answers the result alone as JSON; `?allTags=1` reads every semver tag, not only the newest. A scan never pulls or runs an image and stops after 2 minutes. |

A registry that does not list its repositories (no catalog, or one that
needs credentials) fails its scan with a message saying to name them in
the registry's `repositories`.

A rill's title, description and docs come from the image's label, so
from whoever built the image: the API returns them as JSON and never as
HTML, and lists cut title and description to 200 characters.

A registry's credentials are the one exception to "the console never
reads a Secret's values": it reads them back to scan a private registry,
only in `runnel-registries`. Each Secret records the host of its
registry's url; a scan or an install refuses credentials written for
another host (say a registry deleted and added again under the same name
with another url). Every install, removal, registry change, scan and
credentials write is logged by the console as an audit line (`component=audit`),
without the credentials.

In an environment's view and in the project graph (its tooltip) a rill
node shows its `rill` and, once a Run has started it, the pinned image the
Run resolved it to.

## Credentials

Credentials are what the broker mints short-lived cloud credentials from
for the nodes of the projects they are granted to (a node declares
`needs` and may name one per kind in its `credentials`). The console
manages them by name; their long-lived material is written and never
returned or read back.

| Route | What it does |
|---|---|
| `GET api/credentials` | The Credentials: `name`, `kind` (`gcp`, `aws`, `static`), `source` (`type`, and `serviceAccount`, `roleARN`, `externalID`, `region` where set), `projects`, `defaultFor`, `description`, `status` (`lastMint`, `lastFailure`, `lastFailureTime`), and for `aws-keys` the `warning` "plain keys: sessions cannot be narrowed to the node's permissions". Never a value. |
| `PUT api/credentials/{name}` | Creates a Credential `{kind, source, projects?, defaultFor?, description?}` (201), or changes its source, grants, defaults and description (200). The kind never changes (409). `defaultFor` may name only projects in `projects`. A change of source type answers with `note` "source type changed: write material again". |
| `PUT api/credentials/{name}/material` | Writes `{values: {key: value}}` as the Secret `cred-<name>` in `runnel-credentials` and answers 204; a second write replaces the first whole. The Secret is owned by the Credential, so it goes when the Credential does, and the broker mints only from material its Credential owns (never from a leftover of an earlier Credential of the same name). The keys are checked against the source: `gcp-key` exactly `key.json` (a service-account key file); `gcp-impersonate` `key.json` or nothing (the broker's own identity); `aws-keys` and `aws-assume-role` exactly `accessKeyId` and `secretAccessKey`; `static` any valid Secret keys, 512 KiB in all. The body is at most 1 MiB; errors name keys, never values. |
| `DELETE api/credentials/{name}` | Deletes a Credential and its Secret; refused (409) while a Run that has not ended froze it, naming up to 10 of those Runs (`runs`). |

The console holds create, update and delete on Secrets in
`runnel-credentials` and no get or list: it writes the material without
reading it, and only the broker reads it. Every change is an audit line
naming the keys, never the values. The same can be done from a terminal
with your kubeconfig: `runnel credential create NAME --kind K --source T
[--role-arn ARN] [--service-account EMAIL] [--project P]... [--default-for
P]... --from-file key=path...`, `runnel credential rotate NAME --from-file
key=path...`, `runnel credential delete NAME` and `runnel credential list`.

A Pipeline written through the Bundle comes back with warnings in
`validMessage` for a node whose aws need lists actions but no resources
(the session allows all resources for those actions) or whose gcp need
lists no scopes (it gets the full cloud-platform scope).

## Where the data comes from

Everything on the screens is Kubernetes objects, read by the console with
its own service account:

| Screen part | Objects |
| --- | --- |
| Projects, environments, their phases | `Project` (cluster-scoped), its spec and status |
| Bundle | `Bundle` `runnel` in the environment namespace |
| Pipelines, graph | `Pipeline` objects there |
| Queues | `Queue` objects there, their status (counts are written there by Runnel) |
| Runs | the run history (the `runs` view of the sidecar `runnel-query`), with the `Run` objects there laid over it |
| Logs | a live attempt's pod log, through the Kubernetes API (`pods/log`); earlier attempts and ended runs from the run history, through the coordinator's read API |

The screens work while the coordinators restart: only a stream's
reads, queue pushes and the history of logs and samples go through the
coordinator, and the runs list reads the sidecar's mirror. The screens' requests (`api/projects`,
`api/envs/...`, the graph, logs) read from the API server each time,
uncached. Only the event stream (below) reads from a cache of Projects,
Bundles, Pipelines, Queues and Runs that the console's watches keep
current; Runs, Pipelines and Queues are kept there trimmed to what the
screens show.

What the console writes, it writes as objects too: Projects (create,
change, delete), Runs (create) and Secrets (create, replace, delete) in
environment namespaces, Rills, RillRegistries and Credentials
(cluster-scoped), registry credentials in `runnel-registries`, and the
Credentials' material in `runnel-credentials` (write-only). The admission policy `runnel-console-scope` admits
the Run and Secret writes only in namespaces the console owns. It never
writes Pipelines or Queues; the applier does, from the Bundle.

## Run history

Every run is kept in the bucket after its Run is deleted (a day after it
ends) or its environment removed: its records, logs, samples and program
metrics, and the credentials minted for it. The console reads them for
everyone with console access, and lays the live Runs over them, so a run
that has not ended shows as it is now. Its routes (all under the
console's token):

- `GET /api/runs` lists runs across projects, newest first, with filters
  (`project`, `env`, `pipeline`, `phase`, `startedBy`, `label`, `q`,
  `from`, `to`), 50 a page (500 at most) and a `next` cursor.
- `GET /api/envs/{project}/{env}/runs/{run}` gives one run by name or UID,
  also once its Run and environment are gone (while it is live, each of its
  `nodes` that has something to say has a `message`); `…/logs` and `…/samples`
  page through one node attempt's history (`after`, `limit`), `…/logs`
  without them answers a live pod's last lines. `…/spans` gives the run's
  spans from the history, `{spans, truncated}`, as the coordinator's read
  API answers them (at most 5,000 spans and 8 MiB; 2 such reads at once,
  `429` otherwise); the run page's Timeline draws them.
- `GET /api/envs/{project}/{env}/runs/{run}/live` is Server-Sent Events of
  a running run's counters, read from the coordinator once a second while
  the run is watched (one reading per run, however many pages watch it):
  a `progress` event when they changed (`{at, nodes}`, each node's
  `inputBytes`, `lagBytes`, `ports` with `durable`, `released`, `sealed`,
  and `parallel` for a parallel node), then `end` once the run has ended
  or its Run is gone; `error` after 10 failed reads in a row. A run that
  has already ended gets one `end` at once. `503` when 50 runs are already
  watched.
- `GET /api/envs/{project}/{env}/runs/{run}/streams/{node}/{port}/bytes?offset&limit`
  gives a byte range of a node's output port (default 256 KiB, at most
  1 MiB), with the headers `Runnel-Released`, `Runnel-Sealed` and
  `Runnel-Head-End`; below the trim point it answers `410
  {"trimmed": T}`. The Output tab reads through it.
- `GET /api/envs/{project}/{env}/runs/{run}/streams/{node}/{port}/download`
  sends the port as a file named `<run>-<node>-<port>.ndjson`; at most 2
  downloads run at once (`429` otherwise). The sample route `…/streams/{node}/{port}?mode&records`
  (first or last records, which `runnel mcp`'s `read_stream` uses) stays.
- `GET /api/run-stats` counts runs by phase.
- `POST /api/history/query` runs one read-only SQL `SELECT` (DuckDB) over
  the views `runs`, `run_records` and `mints`: at most 10,000 rows,
  32 MiB, 10 seconds.

The sidecar `runnel-query` mirrors the history into the pod's
`history-cache` volume and answers on the pod's loopback only. While it is
starting or down, the lists answer from live Runs alone with
`degraded: true` and SQL answers `503`. `runnel runs list|get|logs` and
the MCP tools (`list_runs`, `get_run`, `run_logs`, `run_samples`,
`run_spans`, `run_stats`, `query_history`) use these routes. What is kept, the views
and example SQL: [Run history](history.md).

## Live updates

The page opens one event stream (`api/events`, Server-Sent Events) and
keeps it open. On connect the console sends a snapshot: the project list,
and the views of every environment of the project on screen. After that it
sends an event whenever a Project, Bundle, Pipeline, Queue or Run changes:
the new project list, or the new view of the environment that changed.
Changes are folded together for a quarter of a second, so a burst of
status updates becomes one event. A comment every 15 seconds keeps idle
connections open.

If the stream breaks (`runnel console` reconnecting its port-forward, a
new console pod, a leader change), the browser reconnects and gets a fresh
snapshot; nothing is missed, because every event carries the whole view,
not a change to it. The page also reads its data again every 60 seconds
and after every change made from it. The console ends each stream after
30 minutes; the browser reconnects at once.

## Security

In plain words:

- **The console listens only inside its pod.** Its page and API are on
  `127.0.0.1:8081` in the pod: no Service, no Ingress, no other pod can
  reach them. The only way in is a port-forward through the Kubernetes API,
  which needs a kubeconfig user allowed to make one in `runnel-system`.
- **Every request needs a token.** The console accepts a request only with
  `Authorization: Bearer <token>`, the token kept in the Secret
  `runnel-system/runnel-console` (key `token`, 32 random bytes in hex,
  made by `runnel install`). The pod reads it from a mounted file, and
  reads it again when it changes, so rotating the Secret takes effect
  without a restart; with no token, every request is refused.
- **`runnel console` holds the token, not the browser.** It reads the
  Secret with your kubeconfig, opens the port-forward, and serves a small
  proxy on `127.0.0.1` on your machine that adds the token to each request.
  The browser never sees the token.
- **The browser gets a session once.** The printed link carries a key that
  works once, within 10 minutes; opening it sets an HttpOnly,
  SameSite=Strict cookie and the key leaves the address bar. Requests
  without the cookie are refused.
- **Other web pages cannot use it.** Three layers, each on its own:
  - The local server of `runnel console` refuses a request whose `Host`
    is not `127.0.0.1:<port>` or `localhost:<port>` (which stops DNS
    rebinding), one with an `Origin` other than its own, and one whose
    `Sec-Fetch-Site` is anything but `same-origin` or `none`; and it
    needs the session cookie.
  - Its proxy strips `Origin`, `Referer`, `Cookie` and every
    `Sec-Fetch-*` header from what it forwards, and adds the token.
  - The console in the pod refuses a request with a non-loopback `Host`,
    with any `Origin` at all, or with a `Sec-Fetch-Site` other than
    `none`: only the proxy or a CLI reaches it, never a browser directly.

  Changes that carry a body need a JSON one, which a plain form on
  another site cannot send. The pages are served with
  `Content-Security-Policy: default-src 'self'; style-src 'self'
  'unsafe-inline'; img-src 'self' data:; font-src 'self'; frame-ancestors
  'none'`: no outside or inline scripts, no framing. The page is a build
  embedded in the console binary, with its fonts and libraries, and
  fetches nothing from the internet.
- **Open the link from the terminal, not from another page.** Type or
  paste the link into the browser's address bar, click it in the
  terminal, or let `--open` open it. A link clicked on another web page
  (webmail, a chat web app, a ticket) arrives with
  `Sec-Fetch-Site: cross-site` and is refused with "forbidden: cross-site
  request".
- **The console's own rights are narrow.** Its service account can create
  namespaces, and act only in the namespaces it owns, as
  `runnel-console-namespace-guard` and `runnel-console-scope` enforce. It
  cannot read Secret values anywhere but `runnel-registries`, where it
  writes and reads registry credentials by name (it cannot list them);
  in `runnel-credentials` it writes the Credentials' material and cannot
  read it at all. Two rights are cluster-wide: it reads
  (lists and watches) every Pipeline, Queue and Run in the cluster, for
  its views and its event stream, and it creates, changes and deletes
  Projects, which are cluster-scoped. Pods and their logs it reads only in
  its environment namespaces.

Anyone who can read the Secret `runnel-console` and port-forward in
`runnel-system` can use the console, and through it act on every project.
Grant those rights as you would cluster-wide rights over Runnel's projects.

### Framed by the platform

Served directly, the console refuses to be
framed (`frame-ancestors 'none'`). Behind the Runnel platform it is
framed by the platform's page alone, and the two share the console's
route so the address bar shows it: the console posts
`{runnel: 'route', hash: '#/…'}` to its parent at the start and on each
change, and goes to the hash of a `{runnel: 'navigate', hash: '#/…'}` it
gets. It posts nothing when it is not framed, takes a navigate only from
its parent window, and only a hash route (`#/…`, at most 2,048
characters): no more than the framing page could do by setting the
frame's address.

## Known limits

- The cookie is not scoped by port (browsers do not do that): while
  `runnel console` runs, other servers on `127.0.0.1` or `localhost` you
  open in the same browser receive it. It is useless once `runnel console`
  exits.
- There is one console token for everyone; the console does not know who
  is using it, and logs no user.
- The console lists only the names of Secrets it made; to change one,
  save it again whole under its name.
- A followed log keeps the newest lines only; older ones are read from the
  run history (see [Run history](history.md)), also through
  `runnel runs logs` and the MCP tools.
