# Cost

Runnel keeps a minute-by-minute record of what the cluster's machines
cost and who used them: per project, environment, pipeline, queue and
run, and per machine. The operator meters it once a minute from the
prices an admin types into one `PriceList`, so the figures are an
estimate, not the cloud's bill. They are read in the console, through
the MCP tool `cost`, with `runnel cost`, and with SQL over the run
history.

- [What is counted](#what-is-counted)
- [Which machines count](#which-machines-count)
- [The split](#the-split)
- [Prices](#prices)
- [Unpriced machines and "at least"](#unpriced-machines-and-at-least)
- [Gaps](#gaps)
- [Reading it](#reading-it)
- [SQL](#sql)
- [Limits](#limits)
- [The operator's access, the flag and the metric](#the-operators-access-the-flag-and-the-metric)

## What is counted

Machine money: what the cloud charges for the Kubernetes Nodes Runnel
used, minute by minute, split among the pods that ran on them. On a
machine that is not `shared`, the unreserved part is not left out: it is
spread over the Runnel pods on it, so that the lines of the machine add
up to its price. On a `shared` machine each pod pays only for what it
reserved, so its lines add up to less than its price (see [The
split](#the-split)).

Not counted:

- storage (the bucket, disks), network traffic, load balancers and the
  control plane's fee;
- the pods of other products, which Runnel cannot see (see `shared`
  under [Prices](#prices));
- the applier of each environment: its pods are in none of the
  operator's caches and request 10m CPU each, so its share of a machine
  goes to the other pods there;
- anything before the version that brought the meter: nothing is
  back-filled.

## Which machines count

In each minute a machine counts when either holds:

- it runs at least one Runnel pod: a pod of a Run in an environment
  namespace, or a pod of Runnel's own namespace (`runnel-system`: the
  operator, the coordinators, the console, the broker);
- its labels match the `nodeSelector` of a NodeClass, or of a PriceList
  entry that is not `shared`: a machine kept for Runnel's work, whether
  it runs anything or not.

Other machines of the cluster are not recorded.

A pod counts for the part of the minute it held its machine: from its
binding (the time of its `PodScheduled` condition) to the end of its last
container, or to its deletion. A pod that is not bound yet counts
nothing.

## The split

For one machine and one minute, with price `P` for the minute:

- each Runnel pod on it weighs the larger of its CPU request over the
  machine's allocatable CPU and its memory request over the machine's
  allocatable memory (at most 1); a pod without requests weighs as 10m
  CPU; a pod there for part of the minute weighs that part;
- on a machine that is not `shared`, each pod takes its weight over the
  sum of the weights, of the machine's 60 seconds and of `P`; a machine
  with no Runnel pod puts its whole minute on the line `idle`;
- on a `shared` machine, each pod takes its weight times the 60 seconds
  and times `P` (at most the whole minute in all), and the rest is not
  recorded: it belongs to the other products or to nobody;
- a pod of a Run puts its share on the line `project`, with the Run's
  project, environment, pipeline, queue (when a queue started it) and
  UID; a pod of `runnel-system` puts it on the line `system`.

Shares are kept to the millisecond and amounts to the millionth of the
currency (micros, integers). The rounding remainder goes to the largest
share, so on a machine that is not `shared` the lines of a minute sum to
exactly 60 seconds and exactly the minute's price.

**A worked example.** A machine with 4,000m CPU and 16 GiB allocatable,
priced `0.12` an hour: `P` is 0.002, or 2,000 micros, a minute. In one
minute it runs:

| Pod | Requests | Weight | Time in the minute | Weighted |
|---|---|---|---|---|
| a pod of Run A (project `cinelabs`) | 1,000m CPU, 2 GiB | max(0.25, 0.125) = 0.25 | 60 s | 0.25 |
| a pod of Run B (project `ingest`) | 500m CPU, 6 GiB | max(0.125, 0.375) = 0.375 | 30 s | 0.1875 |
| the console | 250m CPU, 512 MiB | max(0.0625, 0.03125) = 0.0625 | 60 s | 0.0625 |

The weights sum to 0.5, so half of the machine is reserved. Not
`shared`, the machine is Runnel's whole and the unreserved half is
spread in proportion:

| Line | Machine-seconds | Amount |
|---|---|---|
| `project`, Run A | 0.25 / 0.5 × 60 = 30 | 1,000 micros (0.001) |
| `project`, Run B | 0.1875 / 0.5 × 60 = 22.5 | 750 micros |
| `system` | 0.0625 / 0.5 × 60 = 7.5 | 250 micros |
| total | 60 | 2,000 micros, the machine's minute |

Were the machine `shared`, each pod would pay only its weight: Run A 15
seconds and 500 micros, Run B 11.25 seconds and 375 micros, `system`
3.75 seconds and 125 micros, and the other 1,000 micros would not be
recorded.

The two overhead lines, `system` and `idle`, belong to no project. The
console shows them beside the projects, so that projects plus overhead
are the machines kept for Runnel plus Runnel's part of the shared ones.

## Prices

There is one PriceList, cluster-scoped and named `default`. The admin
writes it in the console (Cluster settings, **Prices**) or with
`kubectl`:

```yaml
apiVersion: runnel.stream/v1alpha1
kind: PriceList
metadata: {name: default}
spec:
  currency: USD            # a label only; nothing is converted
  machines:
    - name: spot-cpu
      nodeSelector: {runnel.stream/pool: spot-cpu}
      perHour: "0.031"
    - name: system
      nodeSelector: {cloud.google.com/gke-nodepool: runnel-system}
      perHour: "0.040"
    - name: general
      nodeSelector: {cloud.google.com/gke-nodepool: pool-2}
      perHour: "0.017"
      shared: true         # other products run here too
```

| Field | Meaning |
|---|---|
| `currency` | 1 to 8 characters, default `USD`; kept with each point and shown beside the amounts |
| `machines[].name` | the entry's name (a DNS label), kept with each point as `machineGroup` |
| `machines[].nodeSelector` | 1 to 10 labels; a machine matches when it has each of them with the same value |
| `machines[].perHour` | the price of one machine for one hour: a decimal string of zero or more, at most 6 decimals (`"0.031"`) |
| `machines[].shared` | default `false`; `true` says the machine also runs pods that are not Runnel's (see the split) |

A machine takes the first entry, in order, whose `nodeSelector` all
match its labels; at most 200 entries. A machine no entry matches is
*unpriced*.

Runnel sees only its own pods, in environment namespaces and in
`runnel-system`: the operator has no cluster-wide access to pods. On a
machine shared with other products, those products' pods are invisible
to the meter, and `shared: true` is how the admin says they exist. Left
`false`, such a machine would be charged whole to Runnel's pods on it.

A change of price applies from the next minute metered on. Past points
keep the price they were written with.

## Unpriced machines and "at least"

An unpriced machine's time is recorded, its money is not: its points
have machine-seconds and no amount (`amountMicros` is null, which is not
0: `perHour: "0"` is a price of 0). Every answer that sums money also
sums the machine-seconds without a price (`unpricedSeconds`), and says
`atLeast: true` when there were any: the amount is then at least what it
says. The summary's `todayAtLeast` says the same of `today`, from
today's own points, so a short range does not hide unpriced time earlier
in the day. The console marks such figures "at least" and says how many
machine-hours (or, under a hundredth of an hour, machine-minutes) have
no price, with a link to the Prices tab. A figure whose time had no
price at all reads "no price" instead.

The Prices tab lists the machine groups seen in the last day (instance
type, spot or not and the label that said so, zone, the entry that
priced them) with their machine-hours; a group without a price has a
**Set price** button that opens a new entry selecting its instance type
(and its spot label). Once an entry of the list selects the group (its
instance type, and its spot label when the entry names one), the button
gives way to "priced from the next minute": the group's past minutes keep
no price.

## Gaps

Each minute the meter runs, it also writes one point `line: tick`, with
no machine and no amount. A minute with a tick and nothing else had
nothing to charge; a minute without a tick was not metered (the
operator was restarting, a leader was changing, or no coordinator took
the minute). Such minutes are *gaps*: their cost is unknown, never
estimated, and the console's chart draws them hatched, not as zero. The
meter never meters a past minute.

Gaps are counted from the first tick ever: the time before the meter
first ran is not a gap.

## Reading it

### The console

- **Project page, Cost tab.** For the project, or for the environment in
  view, over the last hour, day, 7 days or 30 days: three figures (spent
  in the range, the burn rate now, and today since 00:00 UTC); bars of
  the amount per step stacked by environment, pipeline or queue (a
  switch), with gaps hatched; the project's queues with what each spent,
  its mean per run and a projection; and the machines the project's pods
  ran on in the range, with the project's share of their hours and
  amount. It reads again every 30 seconds.
- **Dashboard.** A cost card: the cluster's burn rate and today's
  amount, and the last day's amount of each project and overhead line.
- **Run page.** The run's cost in its header, when the history has
  points of it. Run lists do not show it.
- **Cluster settings, Prices.** The price list, edited whole (add, edit,
  move, remove an entry; the currency), the machine groups seen in the
  last day with **Set price**, and the cluster's cost of the last day by
  line (projects, system, idle).
- **Cluster settings, History.** The view `cost` among the views, for
  SQL.

Every money figure's tooltip says it is an estimate from the price list.

### The API

| Route | Does |
|---|---|
| `GET /api/cost?from&to&step&project&environment&pipeline&queue&line&groupBy` | the amounts over a range, as series of buckets |
| `GET /api/cost/queues?project&environment` | what each queue of a project spent, and its projection |
| `GET /api/cost/machines?from&to&project&environment` | the machine groups seen in a range |
| `GET /api/pricelist` | the price list: `{currency, machines, revision}` (`revision` `""` when there is none) |
| `PUT /api/pricelist` | writes the price list whole: `{currency, machines}`, with `If-Match: "<revision>"` once it exists |
| `GET /api/envs/{p}/{e}/runs/{run}` | a run, with `cost: {amount, machineSeconds, unpricedSeconds, atLeast, currency}` when the history has points of it |

**`GET /api/cost`** takes:

| Parameter | Meaning |
|---|---|
| `from`, `to` | the range, RFC 3339; by default the last 24 hours, or a day before `to`, or from `from` up to now |
| `step` | the bucket: `1m`, `5m` (default), `1h` or `1d`; buckets start at multiples of the step since the Unix epoch (a day at 00:00 UTC). A range may be at most 31 days at `1m` and `5m`, 366 days at `1h` and `1d` |
| `project`, `environment`, `pipeline`, `queue` | filters; each keeps only the line `project` |
| `line` | `project`, `system` or `idle`; without it every line but `tick` |
| `groupBy` | what a series is: `line` (default), `project`, `environment`, `pipeline`, `queue`, `machine`, `machineGroup` or `instanceType` |

It answers `{currency, from, to, step, groupBy, series, gaps,
gapsTruncated, summary}`. Each series is `{key, buckets: [{ts, amount,
machineSeconds, unpricedSeconds}]}`, the largest amount first; past 50
series the rest are summed under the key `other`. Grouped by project,
environment, pipeline or queue, the overhead lines come as the keys
`overhead: system` and `overhead: idle`, and a point without the value
(a run no queue started, an unpriced machine's group) as `(none)`.
Environment, pipeline and queue names repeat across projects: pass
`project` with those groupings, or equal names are summed together.
`gaps` are `{from, to}`, the minutes without a tick, at most 500
(`gapsTruncated` past them), up to the last minute surely metered. The
`summary` is `{amount, machineSeconds, unpricedSeconds, atLeast, today,
todayAtLeast, burnPerHour, burnFrom, burnTo}`: `today` is since 00:00
UTC of `to`'s day, whatever `from`, with the same filters, and
`todayAtLeast` is true when part of that time had no price.

**The burn rate** is the amount of the newest metered minutes at or
before `to` (at most 15, within the 30 minutes before it), as an amount
per hour; `burnFrom` and `burnTo` bound them. It is null with fewer than
5 such minutes.

Amounts are JSON numbers in the currency: summed as integer micros and
divided once. A range whose series would hold more than 200,000 (bucket,
key) rows is refused with `400`: choose a larger step or a shorter range.

**`GET /api/cost/queues`** answers `{currency, queues}`, each queue
`{environment, queue, spent, machineSeconds, unpricedSeconds, atLeast,
endedRuns, meanPerRun, waiting, projected}`: `spent` over all the history
kept, with its machine-seconds and those without a price;
`endedRuns` the queue's runs that ended in the last 24 hours, and
`meanPerRun` their mean cost (null with fewer than 5); `waiting` the
waiting and retrying items of the Queue's status (null when the Queue is
gone); `projected` is `spent` plus `waiting` times `meanPerRun`, null
without either. The console shows it as "about".

**`GET /api/cost/machines`** answers `{currency, from, to, groups}`,
each group `{instanceType, spot, spotLabel, zone, machineGroup, machines,
machineSeconds, unpricedSeconds, amount}`, the most machine-seconds
first, at most 200; `machines` is how many distinct machines. The range
is the last day by default, at most 366 days. With `project` (and
`environment`), filters as in `GET /api/cost`, only that project's points
count: the machines its pods ran on, with its share of their time and
amount. Without them it is the whole cluster's, as the Prices tab reads
it.

**`PUT /api/pricelist`** creates the list when there is none (`201`, no
`If-Match` needed). Once it exists, a write needs `If-Match` with the
revision it was read at (also sent as the `ETag`): without it `428`, with
a revision that is no longer the list's `412`, both answering the current
`revision`; `200` on success. A list the CRD refuses is `422` with the
API server's message. Every write goes to the console's audit log. The
console's ServiceAccount may create and update the PriceList, never
delete it: delete it with `kubectl`.

### MCP

The tool `cost` takes the API's parameters (`project`, `environment`,
`pipeline`, `queue`, `from`, `to`, `step`, `groupBy`; all optional) and
answers as `GET /api/cost`. With `project` and `groupBy: queue` it adds
the project's `queues`, as `GET /api/cost/queues`. When the series hold
more than 500 buckets in all, it leaves the buckets out and gives each
series' totals, saying so in `note`. `get_run` carries the run's cost,
and `query_history` describes the view `cost`. See [Coding
agents](agents.md).

### The command line

```sh
runnel cost                                  # the last day by line
runnel cost --project cinelabs --by pipeline --since 6h
runnel cost --by machine --since 168h -o json
```

`runnel cost` reaches the console with your kubeconfig, as `runnel
console` does (`--kubeconfig`, `--context`). `--project` and
`--environment` (`--env`) filter; `--by` is one of the groupings above
(default `line`), and `environment`, `pipeline` and `queue` need
`--project`. `--since` is a Go duration (`30m`, `6h`, `168h`; no `d`),
at most `8784h`; the step follows it: 5 minutes up to 6 hours, an hour
up to 7 days, a day beyond. It prints one row per key (`KEY`, `AMOUNT`,
`MACHINE-HOURS`, `UNPRICED-HOURS`), the total ("at least" when part was
unpriced) with the burn rate, and the minutes not recorded on a last
line. `-o json` prints the console's answer as it is.

## SQL

The view `cost` of the run history (see [Run history](history.md#the-views-and-sql))
holds every point, one row per `(ts, line, machine, run)`:

| Column | Type | What |
|---|---|---|
| `ts` | `TIMESTAMP_NS` | the start of the minute (UTC) |
| `line` | `VARCHAR` | `project`, `system`, `idle` or `tick` |
| `project`, `environment`, `pipeline`, `queue`, `run` | `VARCHAR` | for the line `project`; `run` is the Run's UID; null when empty |
| `machine`, `machineGroup` | `VARCHAR` | the Node's name; the PriceList entry's name, null when unpriced |
| `instanceType`, `zone` | `VARCHAR` | from the Node's labels `node.kubernetes.io/instance-type` and `topology.kubernetes.io/zone` |
| `spot`, `spotLabel` | `BOOLEAN`, `VARCHAR` | spot from GKE's `cloud.google.com/gke-spot=true`, EKS's `eks.amazonaws.com/capacityType=SPOT` or Karpenter's `karpenter.sh/capacity-type=spot`; `spotLabel` the one that said so |
| `machineSeconds` | `DOUBLE` | the line's share of the machine's minute, in seconds |
| `amountMicros` | `BIGINT` | the share's money in millionths of the currency; null when unpriced |
| `currency` | `VARCHAR` | the PriceList's, on priced points |

`sum(amountMicros)` is a `HUGEINT` in DuckDB, which the query route
answers as text: cast it to `BIGINT`, or divide it, as below.

```sql
-- Spent per project per day.
SELECT CAST(ts AS DATE) AS day, coalesce(project, 'overhead: ' || line) AS project,
       sum(amountMicros) / 1e6 AS spent, sum(machineSeconds) / 3600 AS machine_hours
FROM cost WHERE line <> 'tick' GROUP BY ALL ORDER BY day, spent DESC;

-- A run's cost, and how much of its time had no price.
SELECT sum(amountMicros) / 1e6 AS amount,
       sum(machineSeconds) FILTER (WHERE amountMicros IS NULL) AS unpriced_seconds
FROM cost WHERE run = '6f1c…';

-- Machine-hours by instance type over the last week, spot apart.
SELECT instanceType, spot, count(DISTINCT machine) AS machines,
       sum(machineSeconds) / 3600 AS machine_hours
FROM cost WHERE line <> 'tick' AND ts >= now() - INTERVAL 7 DAY
GROUP BY ALL ORDER BY machine_hours DESC;

-- Minutes not recorded since the meter first ran (each row a gap).
SELECT prev + INTERVAL 1 MINUTE AS gap_from, ts AS gap_to
FROM (SELECT ts, lag(ts) OVER (ORDER BY ts) AS prev
      FROM (SELECT DISTINCT ts FROM cost WHERE line = 'tick'))
WHERE ts > prev + INTERVAL 1 MINUTE ORDER BY ts;
```

## Limits

- **Once a minute.** The meter reads the cluster 5 seconds after each
  minute ends. A machine taken back within the minute (a spot machine
  preempted) or a pod deleted within it is gone by then and is not
  charged for that minute.
- **An estimate, not a bill.** The amounts are the typed prices times
  machine time. Spot prices move, discounts and taxes are not known, and
  storage, network and control-plane fees are left out.
- **Price changes are not applied to the past.** A point keeps the
  price it was written with; a corrected price counts from the next
  minute.
- **Nothing is back-filled.** Minutes before this version ran, and
  minutes the meter missed (gaps), stay unknown.
- **Two leaders at once.** For a moment during a leader change, two
  operators may both believe they lead; each would meter the same
  minute from its own snapshot. The view keeps one row per
  `(ts, line, machine, run)`, so a minute posted twice with the same
  points is counted once, but two snapshots that differ (a pod there in
  one and not the other) keep the lines of both, and that machine's
  minute can then add up to more than 60 seconds and its price.
- **Size.** About one point per minute per (Run, machine) pair with a
  pod, plus one per overhead line and machine: a job of 30 pods on 8
  machines makes some 45,000 points a day. The points are compacted
  hourly into Parquet with the other history, and the API bounds each
  answer (see above).
- **The appliers** are not charged (see [What is counted](#what-is-counted)).
- **Kept by project name.** Points name a project and an environment by
  name, as run records do: a project removed and created again under the
  same name shows the earlier one's cost as its own. A removed project's
  cost stays readable on the dashboard's cost card, with SQL and with the
  MCP tool `cost` (and `runnel cost`).

## The operator's access, the flag and the metric

The meter runs in the operator's leader. It needs, beyond what the
operator had (all in `deploy/base/operator-rbac.yaml`):

| Where | Rule | Why |
|---|---|---|
| `runnel-operator` ClusterRole | `get`, `list`, `watch` on `nodes` | the machines: labels, allocatable CPU and memory, names |
| `runnel-operator` ClusterRole | `get`, `list`, `watch` on `pricelists` | the prices |
| `runnel-operator` Role in `runnel-system` | `get`, `list`, `watch` on `pods` | the installation's own pods, on the line `system` |

The operator still reads no pod cluster-wide: the pods of environment
namespaces it reads through each environment's own RoleBinding, as
before. An operator without these rules runs everything else and does
not meter, saying why in its log once a minute; the meter starts by
itself once the rights are there (the operations guide, "The cost
meter").

| Flag | Of | Default | Meaning |
|---|---|---|---|
| `--cost-meter` | operator | `true` | meter the machines every minute; `false` meters nothing, and the operator then reads no Node, PriceList or pod of `runnel-system` |

The metric `runnel_operator_cost_minutes_total{outcome}` counts the
minutes the meter posted: `recorded` when a coordinator took them,
`dropped` when none did before the next minute's wake (it posts again
every 10 seconds until then). A dropped minute is logged as `cost:
minute <ts> not recorded: <err>` and is a gap. Alert on any increase of
`dropped`.

The points go from the operator to a coordinator (`POST
/v1/history/cost`, the operator's token only), which writes them into the
bucket beside the rest of the history (see [Run
history](history.md#layout-in-the-bucket)).
