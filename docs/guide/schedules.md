# Schedules

A schedule starts a Run of a pipeline on a cron: every night at two, every
fifteen minutes, on weekdays at nine. Each fire time starts at most one
Run, and an operator that was down for a while does not start a burst of
Runs to make up for the fire times it missed.

This guide is for people who want a pipeline to run by itself at set
times. Installing Runnel and enrolling a namespace are in
`deploy/README.md`; what an operator of the platform needs to know (who
does what, the rights, upgrading) is in `docs/guide/operations.md`,
"Schedules".

Contents:

- [Declaring a schedule](#declaring-a-schedule), [the fields](#the-fields)
- [The cron](#the-cron) and [time zones](#time-zones)
- [When a schedule fires](#when-a-schedule-fires)
- [The Run of a fire](#the-run-of-a-fire)
- [Status](#status) and [what `Ready` says](#what-ready-says)
- [Pause, resume and run now](#pause-resume-and-run-now)
- [Changing a schedule](#changing-a-schedule)
- [Deleting a schedule](#deleting-a-schedule)
- [The console and agents](#the-console-and-agents)
- [What to know](#what-to-know)

## Declaring a schedule

A `Schedule` lives in an enrolled namespace (an environment), beside the
pipeline it runs. `pipelineRef` and `cron` are required; the other values
below are the defaults, except `params`, `fireParams` and `maxRestarts`,
which have none:

```yaml
apiVersion: runnel.stream/v1alpha1
kind: Schedule
metadata:
  name: nightly                 # a DNS label of at most 63 characters
  namespace: team-a
spec:
  pipelineRef: {name: etl}      # every fire starts a Run of this pipeline
  cron: "0 2 * * *"             # minute hour day-of-month month day-of-week
  timeZone: Europe/Berlin       # an IANA name; default UTC
  params: {source: daily}       # passed to every Run
  fireParams: {day: previousDate}  # params taken from the fire time
  suspend: false                # true: nothing fires
  overlap: Skip                 # Skip: no new Run while the last has not ended; or Allow
  startingDeadline: 10m         # how late a fire may still start a Run
  maxRestarts: 3                # copied to every Run
```

In a Runnel project environment, write it into the environment's Bundle
(the console's Schedules tab, or the agents' `apply_schedule`): the
environment's applier applies it, as it does Pipelines and Queues.

```sh
kubectl get sched -n team-a
```

```
NAME      PIPELINE   CRON        TIMEZONE        SUSPEND   LAST   NEXT   AGE
nightly   etl        0 2 * * *   Europe/Berlin   false     9h     14h    3d
```

`sched` is the short name.

### The fields

| Field | Type | Default | Limits and meaning |
|---|---|---|---|
| `pipelineRef.name` | string | none | required; a pipeline of the same namespace. A Schedule cannot name a pipeline of another namespace |
| `cron` | string | none | required; five fields, at most 128 characters (see [the cron](#the-cron)) |
| `timeZone` | string | `UTC` | an IANA name, at most 64 characters (see [time zones](#time-zones)) |
| `params` | JSON object | none | passed to every Run. The console checks them when they are written, as a direct start does (a JSON object within the params limits); the pipeline's params schema checks them when each Run starts. Stored and shown in plain text: in the Bundle (and MCP `get_bundle`), the console's editor, the Schedule object and every Run it starts. Never put a secret here: keep secrets in the console's Secrets and in credentials |
| `fireParams` | object | none | at most 16 params whose value comes from the fire: a param's name to `time`, `date` or `previousDate` (see [params from the fire time](#params-from-the-fire-time)) |
| `suspend` | bool | `false` | `true`: nothing fires |
| `overlap` | `Skip` or `Allow` | `Skip` | `Skip`: a fire is skipped while a Run of this Schedule has not ended (a Run that ended a moment before the fire time may still count as running: that fire is skipped). `Allow`: it starts a Run anyway |
| `startingDeadline` | Go duration | `10m` | `1m` to `24h`; how late after its fire time a fire may still start a Run |
| `maxRestarts` | integer | the Run's own default | `0` to `1000`; copied to every Run: the restarts allowed per node inside one run |

Durations are Go durations (`90s`, `1h30m`; not `7d`). Every field can be
changed at any time (see [changing a schedule](#changing-a-schedule)).

### Params from the fire time

A nightly load wants to know which day it loads. `fireParams` names params
that each Run gets from its fire time, added to `params`:

| Value | The param is | For a fire at 01:30 on 27 December, `timeZone: Europe/Berlin` |
|---|---|---|
| `time` | the fire time, RFC 3339, in UTC | `2026-12-27T00:30:00Z` |
| `date` | the fire's date in the Schedule's time zone | `2026-12-27` |
| `previousDate` | the date of the day before | `2026-12-26` |

```yaml
spec:
  pipelineRef: {name: etl}
  cron: "30 1 * * *"
  fireParams: {day: previousDate}
```

- The time is the one the cron names, not when the Run was made: a fire
  that starts late, within `startingDeadline`, gets the same values.
- A param of `fireParams` wins over one of the same name in `params`.
- The pipeline's params schema must have the param, as for any other: a
  Run with a param the schema does not know fails at its start.
- There is still no catch-up: a fire that was skipped is not made up for.
  Start a Run by hand with the param set to that day.
- The console's schedule form does not show `fireParams`; it keeps them
  when it saves. Write them in the Bundle's YAML or with `apply_schedule`.
The console refuses at the write a cron, time zone or params the operator
would refuse, with the operator's message.

## The cron

Five fields, separated by spaces: minute (0-59), hour (0-23), day of the
month (1-31), month (1-12) and day of the week (0-6, Sunday is 0). A field
is a number, a range (`1-5`), a list (`1,15`), a step (`*/15`, `10-50/10`)
or `*`. As in standard cron, when both the day of the month and the day of
the week are restricted, a day that matches either one fires.

| Cron | Fires |
|---|---|
| `0 2 * * *` | every day at 02:00 |
| `*/15 * * * *` | every fifteen minutes |
| `0 9 * * mon-fri` | weekdays at 09:00 |
| `30 6 1 * *` | on the first of every month at 06:30 |
| `0 0 1 JAN *` | on 1 January at midnight |

Accepted besides numbers: day and month names in any case (`MON`, `mon-fri`,
`JAN`), and `?`, read as `*`.

Refused (the Schedule is not Ready, reason `InvalidCron`, and the console
refuses the write):

- day of the week `7`: use `0` for Sunday;
- a sixth field for seconds;
- macros such as `@daily`, `@hourly` or `@every 1h`;
- `L`, `W` and `#`;
- a `TZ=` or `CRON_TZ=` prefix: put the zone in `timeZone`;
- a cron that never fires, such as `0 0 30 2 *` (30 February): one that
  finds no fire time within five years is refused.

The console's cron preview shows the next five fire times of a cron in a
time zone, or the operator's message (`POST /api/schedules/preview`, body
`{"cron": "0 2 * * *", "timeZone": "Europe/Berlin"}`, answers
`{"times": [...]}` with five RFC 3339 times in that zone, or `400` with
`{"error": ...}`).

### Time zones

`timeZone` is an IANA name such as `Europe/Berlin`, `America/New_York` or
`Asia/Kolkata`; empty means `UTC`. The operator embeds the time zone
database, so it does not depend on the files of its image or node. `Local`
is refused as an unknown time zone (reason `UnknownTimeZone`), and so is
any name the database does not hold.

**Daylight saving.** Fire times are read on the clock of the time zone,
and a day on which the clock jumps behaves as follows (pinned by
`TestDST` in `internal/schedule`, on 2026 `Europe/Berlin`):

- **A fire time in the skipped hour does not fire that day.** In Berlin
  the clock jumps from 02:00 to 03:00 on 2026-03-29: `30 2 * * *` has no
  fire that day, and fires again at 02:30 on 2026-03-30.
- **A fire time in the repeated hour fires twice.** In Berlin the clock
  goes back from 03:00 to 02:00 on 2026-10-25: `30 2 * * *` fires at
  02:30+02:00 and again an hour later at 02:30+01:00. Those are two
  instants, so two Runs with two names.

For a job that must run once a day, use `UTC`, or a time outside 01:00 to
03:00 local time, the hours in which most zones change their clocks.

## When a schedule fires

The operator (its elected leader) works on each Schedule as follows:

1. **The base.** Fires count from the latest of: the last fire time acted
   on (`status.lastScheduleTime`), the Schedule's creation, the last
   change of `cron` or `timeZone`, and the last resume from `suspend`. A
   change or a resume never fires for a time before it.
2. **The latest due fire time.** It takes the latest fire time after the
   base and not after now. If there is none, it waits until the next one.
   Earlier fire times after the base are not looked at: **there is no
   catch-up**.
3. **The deadline.** If that fire time is more than `startingDeadline`
   ago, the fire is skipped and recorded (`lastSkipped`, reason
   `MissedDeadline`, and a Warning event). A fire exactly
   `startingDeadline` late still starts.
4. **Overlap.** With `overlap: Skip`, if a Run of this Schedule has not
   ended, the fire is skipped and recorded (reason `PreviousRunning`, a
   Normal event). A Run being deleted counts as ended.
5. **The Run.** Otherwise it creates the Run named for the fire time
   (below). The name is fixed by the fire time, so a fire that is tried
   again, after an operator restart for example, finds its Run already
   there and records it: **a fire time never starts two Runs**.
6. **Recorded.** `lastScheduleTime` becomes that fire time, whether it
   fired or was skipped, so it is never considered again.

After downtime of the operator, then, a Schedule starts at most one Run:
for the latest fire time it missed, if that is within `startingDeadline`;
otherwise it records one `MissedDeadline` skip and waits for the next.

The operator wakes for a Schedule at its next fire time (and at least
once an hour), and when the Schedule, its pipeline or one of its Runs
changes.

## The Run of a fire

The Run is named `<schedule>-<fire time in Unix minutes>`, for example
`nightly-29957820`: at most 72 characters for a Schedule name of 63. It
carries:

| | Key | Value |
|---|---|---|
| label | `runnel.stream/schedule` | the Schedule's name |
| label | `runnel.stream/schedule-uid` | the Schedule's UID |
| label | `runnel.stream/started-via` | `cron` |
| annotation | `runnel.stream/scheduled-time` | the fire time, RFC 3339, UTC |

Its spec is the Schedule's pipeline, a copy of its `params` and its
`maxRestarts` when set. It has no owner reference to the Schedule and no
finalizer of its own: it is a plain Run, deleted `--keep-ended-runs` (24
hours by default) after it ends, once its final record is in the run
history (`docs/guide/operations.md`, "Ended Runs and the history
finalizer"). The run history keeps it after that: it shows `startedBy`
`{via: cron, schedule: <name>}` (`docs/guide/history.md`), and
`GET /api/runs?startedBy=cron` lists the cron runs.

Params are checked against the pipeline's params schema when the Run
starts, as for any Run: params the schema refuses make a Run that fails
at its start, with the schema's message.

## Status

The operator alone writes `status`:

| Field | Meaning |
|---|---|
| condition `Ready` | whether the Schedule can fire; see below |
| `lastScheduleTime` | the last fire time acted on, fired or skipped |
| `nextScheduleTime` | the next fire time; absent while suspended or not Ready |
| `lastRun` | `name` and `phase` of the last Run it started; the phase is copied from the Run, empty until the Run has one (the console shows `Pending`) |
| `lastSkipped` | the last fire skipped: `time` (the fire time), `reason` (`MissedDeadline` or `PreviousRunning`) and `message` (`missed by 14m3s (startingDeadline 10m0s)`, or `run nightly-29957820 has not ended`) |
| `observedGeneration` | the generation the operator last acted on |
| `anchor` | how the operator remembers the base (its time, and the cron, time zone and suspend it saw then); read it, do not write it |

Events on the Schedule (`kubectl describe sched nightly`), action
`Schedule`: `Fired` (Normal, with the Run's name), `MissedDeadline`
(Warning), `PreviousRunning` (Normal) and `RunNameTaken` (Warning, once
when the condition becomes `RunNameTaken` for a fire, not on every
retry).

### What `Ready` says

While `Ready` is `False` nothing fires and nothing is recorded. When it
becomes `True` again, the rules above run from the same base: a fire time
missed meanwhile and older than `startingDeadline` is one `MissedDeadline`
skip, never a burst. A suspended, valid Schedule is Ready.

| Reason | Message (examples) | What to do |
|---|---|---|
| `Ready` | | nothing |
| `NotEnrolled` | `namespace "team-a" is not enrolled: label it runnel.stream/environment=enabled and apply deploy/project …`, or `… is labelled but the operator has no access there …`, or, just after enrolment, `namespace "team-a" is being enrolled: the operator is waiting for access (usually seconds)` | enrol the namespace (`deploy/README.md`, "Enrol a namespace"); in a project environment, check that `runnel-console` runs: it restores the label and the bindings |
| `NoAccess` | `the operator may not create Runs in namespace team-a: apply deploy/project again …` | apply `deploy/project` in the namespace; in a project environment, check `runnel-console`. Found only when a fire creates its Run |
| `InvalidCron` | `cron "@daily": macros such as @daily are not allowed; use five fields: minute hour day-of-month month day-of-week`, `cron "0 0 30 2 *" never fires within five years` | fix `cron` (see [the cron](#the-cron)) |
| `UnknownTimeZone` | `unknown time zone "Mars/Base"` | fix `timeZone` |
| `NoPipeline` | `pipeline etl not found: nothing fires until it exists` | create the pipeline, or fix `pipelineRef`. A pipeline that exists but is not valid does not make the Schedule not Ready: its Runs fail at their start |
| `RunNameTaken` | `run nightly-29957820 for fire time 2026-12-17T01:00:00Z cannot be created: a Run of that name belongs to another Schedule of this name` (or `was not made by a Schedule`) | delete the Run that holds the name, if it is yours to delete. The foreign Run is never touched. The fire is tried again every 30 s while within `startingDeadline`; after that it is an ordinary `MissedDeadline` skip and the condition returns to what the rest says |

A Schedule that is not Ready is tried again every 30 s.

## Pause, resume and run now

**Pause**: set `suspend: true`. Nothing fires; `nextScheduleTime` goes;
the Schedule stays Ready. Runs in progress go on.

**Resume**: set `suspend: false`. Fires count from the moment the
operator sees the resume: the fire times that passed while it was paused
are not made up, not even the latest one.

```sh
kubectl patch sched nightly -n team-a --type merge -p '{"spec":{"suspend":true}}'    # pause
kubectl patch sched nightly -n team-a --type merge -p '{"spec":{"suspend":false}}'   # resume
```

In a project environment, change the Schedule in its Bundle instead (the
console's Pause and Resume do): the applier puts back what the Bundle
holds.

**Run now** (the console's button, or `start_run` with the Schedule's
pipeline and params) starts an ordinary run, not a fire of the
Schedule: it is recorded as started by the console (or the agent), has
no schedule labels, does not move `lastScheduleTime` or the next fire,
and with `overlap: Skip` it is not counted as a previous Run of the
Schedule.

## Changing a schedule

Any field can be changed at any time. A change of `pipelineRef`,
`params`, `overlap`, `startingDeadline` or `maxRestarts` applies to the
fires after it. A change of `cron` or `timeZone` moves the base to the
moment the operator sees it: **an edit never fires for a time before
it**, and the next fire is the first fire time of the new cron after the
edit. A change that only moves spaces between the fields is not a change.

The operator counts from when it *sees* a change, not from when it was
made. An edit made while no operator runs counts from when the operator
next sees it (see [what to know](#what-to-know)).

## Deleting a schedule

Deleting a Schedule stops its future fires and leaves its Runs alone:
those in progress go on, and every one is deleted later as a plain Run
(`--keep-ended-runs`) and stays in the run history. There is no finalizer
on the Schedule.

A Schedule made again under the same name is a new Schedule, with a new
UID: it counts from its own creation, and its predecessor's Runs, even
those still running, are not previous Runs of it for `overlap: Skip`
(they carry the old UID). Its fire times come after its creation, so
they do not take the names of its predecessor's Runs. With clock skew
(the creation time is the API server's clock, fire times the
operator's), its first fire time can be one its predecessor already
fired: that Run's name is then taken (`RunNameTaken`), and the fire is
skipped once its `startingDeadline` passes. A fire can be lost that way,
never made twice.

## The console and agents

- **The console**: the Schedules tab of an environment lists, makes,
  edits, pauses, resumes, runs now and deletes Schedules, with a preview
  of the next fire times (`docs/guide/console.md`, "Schedules"). The
  environment view (`GET /api/envs/<project>/<env>`) holds `schedules`.
- **Agents** (MCP): `apply_schedule`, `delete_schedule` and
  `list_schedules`; `get_environment` shows them too
  (`docs/guide/agents.md`).
- **History**: `startedBy.schedule` names the Schedule of a cron run;
  `docs/guide/history.md` has a query for the runs of one Schedule.

## What to know

- **The cron dialect is five fields.** Day and month names are accepted
  and `?` is read as `*`. Refused: day of the week `7` (use `0` for
  Sunday), seconds, `@` macros, `L`, `W`, `#`, `TZ=` or `CRON_TZ=`
  prefixes, and a cron that never fires.
- **Daylight saving.** A fire time in the skipped hour does not fire that
  day; one in the repeated hour fires twice (two Runs). For a
  once-a-day job, use `UTC` or a time outside 01:00 to 03:00 local time.
- **No catch-up.** After downtime only the latest missed fire time is
  considered, and it runs only if it is within `startingDeadline`;
  otherwise it is skipped as `MissedDeadline`. The fire times before it
  are neither run nor recorded.
- **Edits and resumes count from when the operator sees them.** A change
  of `cron` or `timeZone`, or a resume, moves the base to the operator's
  clock at the pass that sees it. So an edit of `cron` or `timeZone` made
  while the operator is down, and still there when it comes back, counts
  from its return: the fire times between the edit and the return are not
  made, of the old cron or the new. A change made and undone entirely
  while the operator is down, such as a pause and resume, is not seen at
  all: when the operator comes back the Schedule looks as it was, so the
  latest fire time of that gap still runs (once) if it is within
  `startingDeadline`, even though the Schedule was paused at that time.
- **Deleting a Run by hand can make it fire again.** Deleting a Schedule
  leaves its Runs. But if you delete one of its Runs within
  `startingDeadline` of its fire time, before the operator recorded the
  fire in `lastScheduleTime` (normally a moment after it creates the
  Run), the next pass finds no Run of that name and can create it again.
  Once the fire is recorded, no pass of that Schedule creates its Run
  again, whether the Run is there or deleted, not even a pass working
  from a cached copy of the Schedule older than the record: before it
  creates a Run, the operator reads the Schedule from the API server and
  creates nothing for a fire time at or before the stored
  `lastScheduleTime`.
- **Run now is an ordinary run**, not a cron run: it does not count as a
  fire, carries no schedule labels and shows `startedBy.via` `console`
  (or `mcp`), not `cron`.
- **No notification of skips yet.** A `MissedDeadline` or
  `PreviousRunning` skip is recorded in `lastSkipped` and as an event,
  but nothing tells anyone; watch `lastSkipped` yourself. A fire whose
  Run fails is reported by a Notifier like any other top-level Run
  (`docs/guide/alerts.md`).
- **One fire at a time per Schedule.** Only the elected operator fires,
  and the Run name fixed by the fire time keeps a fire from starting two
  Runs, through restarts and lost status writes alike (pinned by
  `TestScheduleRestartAfterCreate` and `TestScheduleStaleCacheDoesNotRefire`
  in `internal/operator`).
