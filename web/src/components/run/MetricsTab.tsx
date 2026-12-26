import { Activity } from 'lucide-react'
import { useMemo, type ReactNode } from 'react'
import { formatBytes, formatCores, formatDuration, formatPercent, formatTime } from '../../lib/format'
import { isLive, phaseLabel } from '../../lib/phase'
import { useSamples } from '../../lib/queries'
import { nodeStatus } from '../../lib/runGraph'
import { podLive, runNode } from '../../lib/runNode'
import type { RunDetail, Sample } from '../../lib/types'
import { EmptyState } from '../common/EmptyState'
import { ErrorState } from '../common/ErrorState'
import { Loading } from '../common/Loading'
import { NodeReadPickers, useNodeRead } from './LogsTab'

interface MetricsTabProps {
  project: string
  env: string
  record: RunDetail
  nodeId: string
}

// MetricsTab is what is measured of a node: its record's figures, its
// program's metrics, and its container's memory, CPU and GPUs over time
// from the resource samples (per attempt, and per slot for a parallel node).
export function MetricsTab({ project, env, record, nodeId }: MetricsTabProps) {
  const node = runNode(record, nodeId)
  const pick = useNodeRead(node)
  const metrics = Object.entries(node.record?.metrics ?? {}).sort(([a], [b]) => a.localeCompare(b))
  const samples = useSamples(project, env, record.uid, pick.read, { live: podLive(record, node) })

  return (
    <div className="h-full space-y-5 overflow-y-auto p-3 text-xs">
      <NodeFacts record={record} nodeId={nodeId} />

      <section aria-labelledby="metrics-program" className="space-y-2">
        <h3 id="metrics-program" className="font-medium">
          Program metrics
        </h3>
        {metrics.length === 0 ? (
          <p className="text-muted-foreground">No program metrics</p>
        ) : (
          <table aria-label="Program metrics" className="w-full font-mono">
            <tbody className="divide-y">
              {metrics.map(([name, v]) => (
                <tr key={name}>
                  <td className="break-all py-1 pr-3">{name}</td>
                  <td className="py-1 text-right tabular-nums">{formatMetric(v)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </section>

      <section aria-labelledby="metrics-resources" className="space-y-2">
        <div className="flex flex-wrap items-center gap-2">
          <h3 id="metrics-resources" className="mr-auto font-medium">
            Resources
          </h3>
          <NodeReadPickers pick={pick} />
        </div>
        {samples.isPending ? (
          <Loading label="Loading samples…" />
        ) : samples.isError ? (
          <ErrorState title="The samples cannot be read" error={samples.error} onRetry={() => void samples.refetch()} />
        ) : samples.data.length === 0 ? (
          <EmptyState icon={Activity} title="No resource samples recorded" className="py-6" />
        ) : (
          <ResourceCharts samples={samples.data} />
        )}
      </section>
    </div>
  )
}

// formatMetric is a metric's value: whole numbers grouped, others to four
// significant digits.
function formatMetric(v: number): string {
  return Number.isInteger(v) ? v.toLocaleString('en-US') : String(Number(v.toPrecision(4)))
}

// NodeFacts lists what the run record says of the node.
function NodeFacts({ record, nodeId }: { record: RunDetail; nodeId: string }) {
  const status = useMemo(() => nodeStatus(record), [record])[nodeId]
  const n = record.nodes?.find((x) => x.id === nodeId)
  const until = record.live && isLive(record.phase) ? undefined : (record.endedAt ?? record.recordedAt)
  const f = n?.lastFailure
  return (
    <section aria-label="Node status">
      <dl className="grid grid-cols-[6.5rem_1fr] gap-x-3 gap-y-1.5">
        <Fact label="Phase">{phaseLabel(status?.phase ?? n?.phase)}</Fact>
        <Fact label="Attempt">{n && n.attempt > 0 ? String(n.attempt) : '—'}</Fact>
        <Fact label="Restarts">{String(n?.restarts ?? 0)}</Fact>
        {status?.slots && <Fact label="Slots">{`${status.slots.ready} of ${status.slots.total}`}</Fact>}
        {n?.batches && <Fact label="Batches">{`${n.batches.committed} committed, ${n.batches.running} running`}</Fact>}
        {n?.startedAt && (
          <>
            <Fact label="Started">{formatTime(n.startedAt)}</Fact>
            <Fact label="Ended">{formatTime(n.endedAt)}</Fact>
            <Fact label="Duration">{formatDuration(n.startedAt, n.endedAt ?? until)}</Fact>
          </>
        )}
        {n?.inputBytes !== undefined && <Fact label="Input">{formatBytes(n.inputBytes)}</Fact>}
        {n?.lagBytes !== undefined && <Fact label="Lag">{formatBytes(n.lagBytes)}</Fact>}
        {n?.ports?.length ? (
          <Fact label="Outputs">
            <ul className="space-y-0.5">
              {n.ports.map((p) => (
                <li key={p.name}>{`${p.name}: ${formatBytes(p.bytes)}${p.sealed ? ' (sealed)' : ''}`}</li>
              ))}
            </ul>
          </Fact>
        ) : null}
        {status?.message && <Fact label="Message">{status.message}</Fact>}
        {f && (
          <Fact label="Last failure">
            {[`attempt ${f.attempt}`, f.reason, f.exitCode !== undefined ? `exit ${f.exitCode}` : '', formatTime(f.time)].filter(Boolean).join(' · ')}
          </Fact>
        )}
      </dl>
    </section>
  )
}

function Fact({ label, children }: { label: string; children: ReactNode }) {
  return (
    <>
      <dt className="text-muted-foreground">{label}</dt>
      <dd className="min-w-0 whitespace-pre-wrap break-words font-mono">{children}</dd>
    </>
  )
}

interface Point {
  // Milliseconds since the first sample.
  t: number
  v: number
}

// ResourceCharts draws memory in use and the CPU rate (cores: CPU seconds
// used per second between two samples) over the attempt and, when its
// samples have GPU readings, each GPU's use and memory.
function ResourceCharts({ samples }: { samples: Sample[] }) {
  const { memory, cpu, gpu, span, limit, ooms } = useMemo(() => {
    const t0 = Date.parse(samples[0].ts)
    const at = (s: Sample) => Date.parse(s.ts) - t0
    const memory = samples.map((s) => ({ t: at(s), v: s.memCurrent }))
    const cpu: Point[] = []
    for (let i = 1; i < samples.length; i++) {
      const dt = (Date.parse(samples[i].ts) - Date.parse(samples[i - 1].ts)) / 1000
      if (dt > 0) cpu.push({ t: at(samples[i]), v: Math.max(0, samples[i].cpuSeconds - samples[i - 1].cpuSeconds) / dt })
    }
    const last = samples[samples.length - 1]
    return {
      memory,
      cpu,
      gpu: gpuLines(samples, at),
      span: [samples[0].ts, last.ts] as const,
      limit: last.memLimit,
      ooms: samples.filter((s) => s.oom).length,
    }
  }, [samples])

  return (
    <div className="space-y-3">
      <LineChart
        title="Memory"
        lines={[{ name: 'Memory', points: memory }]}
        format={formatBytes}
        span={span}
        note={[limit > 0 ? `limit ${formatBytes(limit)}` : '', ooms > 0 ? `${ooms} out-of-memory ${ooms === 1 ? 'kill' : 'kills'}` : ''].filter(Boolean).join(' · ')}
      />
      <LineChart title="CPU" lines={[{ name: 'CPU', points: cpu }]} format={formatCores} span={span} empty="A CPU rate needs two samples." />
      {gpu.use.length > 0 && <LineChart title="GPU" lines={gpu.use} format={formatPercent} span={span} top={100} />}
      {gpu.memory.length > 0 && (
        <LineChart
          title="GPU memory"
          lines={gpu.memory}
          format={formatBytes}
          span={span}
          limits={gpu.totals}
          note={gpu.totals.length > 0 ? `limit ${gpu.totals.map(formatBytes).join(', ')}` : ''}
        />
      )}
    </div>
  )
}

// gpuLines is the use and the memory of each GPU the samples have, by
// index, and the distinct memory totals, smallest first. A sample without
// a reading (the last of an attempt, one that failed) has no point.
function gpuLines(samples: Sample[], at: (s: Sample) => number) {
  const use = new Map<number, Point[]>()
  const memory = new Map<number, Point[]>()
  const totals = new Map<number, number>()
  const add = (m: Map<number, Point[]>, index: number, t: number, v: number | undefined) => {
    if (v === undefined) return
    const points = m.get(index)
    if (points) points.push({ t, v })
    else m.set(index, [{ t, v }])
  }
  for (const s of samples) {
    for (const g of s.gpus ?? []) {
      add(use, g.index, at(s), g.utilPercent)
      add(memory, g.index, at(s), g.memUsed)
      if (g.memTotal) totals.set(g.index, g.memTotal)
    }
  }
  const lines = (m: Map<number, Point[]>): Line[] => [...m].sort(([a], [b]) => a - b).map(([index, points]) => ({ name: `GPU ${index}`, points }))
  return { use: lines(use), memory: lines(memory), totals: [...new Set(totals.values())].sort((a, b) => a - b) }
}

interface Line {
  // Told apart by it in the legend, when the chart has several lines.
  name: string
  points: Point[]
}

interface LineChartProps {
  title: string
  lines: Line[]
  // A y value in human units.
  format: (n: number) => string
  // The times of the first and last samples, for the x axis.
  span: readonly [string, string]
  note?: string
  // The top of the y axis; without it the largest value or limit.
  top?: number
  // Values drawn as dashed lines across the chart.
  limits?: number[]
  // Said in place of the chart when there are no points.
  empty?: string
}

const W = 300
const H = 80

// The colours of several lines (one line alone has the primary colour):
// the hues of the cost chart's keys. From the ninth line on they come
// again, dotted.
const colours = [
  'text-sky-500',
  'text-emerald-500',
  'text-amber-500',
  'text-violet-500',
  'text-pink-500',
  'text-teal-500',
  'text-orange-500',
  'text-indigo-500',
]

// LineChart is a small line chart in plain SVG: y from 0 to the largest
// value (or top), x the time since the first sample. Several lines have a
// legend with each one's last value.
function LineChart({ title, lines, format, span, note, top, limits = [], empty }: LineChartProps) {
  const drawn = lines.filter((l) => l.points.length > 0)
  const maxV = Math.max(0, ...drawn.flatMap((l) => l.points.map((p) => p.v)))
  const topV = top ?? Math.max(maxV, ...limits)
  const maxT = Date.parse(span[1]) - Date.parse(span[0])
  const x = (t: number) => (maxT > 0 ? (t / maxT) * W : W / 2)
  const y = (v: number) => (topV > 0 ? H - (v / topV) * H : H)
  const lastOf = (l: Line) => format(l.points[l.points.length - 1].v)
  const several = drawn.length > 1
  const last = several ? drawn.map((l) => `${l.name} ${lastOf(l)}`).join(', ') : drawn.length === 1 ? lastOf(drawn[0]) : ''
  const colour = (i: number) => (several ? colours[i % colours.length] : '')
  const dots = (i: number) => (i >= colours.length ? '2 2' : undefined)

  return (
    <figure className="space-y-1">
      <figcaption className="flex items-baseline gap-2">
        <span className="font-medium">{title}</span>
        {!several && last && <span className="font-mono text-muted-foreground">{last}</span>}
        {note && <span className="ml-auto truncate text-muted-foreground">{note}</span>}
      </figcaption>
      {several && (
        <ul aria-label="Legend" className="flex flex-wrap gap-x-3 gap-y-1 text-[10px] text-muted-foreground">
          {drawn.map((l, i) => (
            <li key={l.name} className="inline-flex items-center gap-1 font-mono">
              <svg aria-hidden width="10" height="4">
                <line x1="0" y1="2" x2="10" y2="2" strokeWidth="2" strokeDasharray={dots(i)} className={`stroke-current ${colour(i)}`} />
              </svg>
              {`${l.name} ${lastOf(l)}`}
            </li>
          ))}
        </ul>
      )}
      {drawn.length === 0 ? (
        <p className="rounded-md border border-dashed px-3 py-4 text-center text-muted-foreground">{empty ?? 'No data'}</p>
      ) : (
        <div className="grid grid-cols-[auto_1fr] gap-x-2">
          <div className="flex flex-col justify-between py-0.5 text-right font-mono text-[10px] text-muted-foreground">
            <span>{format(topV)}</span>
            <span>{format(0)}</span>
          </div>
          <svg
            role="img"
            aria-label={`${title}: ${last} at the last sample, ${format(maxV)} at most`}
            viewBox={`0 0 ${W} ${H}`}
            preserveAspectRatio="none"
            className="h-20 w-full overflow-visible rounded-sm border bg-muted/30 text-primary"
          >
            {limits.map((v) => (
              <line
                key={v}
                data-limit
                x1={0}
                x2={W}
                y1={y(v).toFixed(1)}
                y2={y(v).toFixed(1)}
                strokeWidth={1}
                strokeDasharray="4 3"
                vectorEffect="non-scaling-stroke"
                className="stroke-muted-foreground"
              />
            ))}
            {drawn.map((l, i) =>
              l.points.length === 1 ? (
                <circle key={l.name} cx={x(l.points[0].t)} cy={y(l.points[0].v)} r={3} strokeWidth={0} className={`fill-current ${colour(i)}`} />
              ) : (
                <polyline
                  key={l.name}
                  points={l.points.map((p) => `${x(p.t).toFixed(1)},${y(p.v).toFixed(1)}`).join(' ')}
                  fill="none"
                  strokeWidth={1.5}
                  strokeDasharray={dots(i)}
                  vectorEffect="non-scaling-stroke"
                  strokeLinejoin="round"
                  className={`stroke-current ${colour(i)}`}
                />
              ),
            )}
          </svg>
          <span />
          <div className="flex justify-between font-mono text-[10px] text-muted-foreground">
            <span title={formatTime(span[0])}>0s</span>
            <span title={formatTime(span[1])}>{`+${formatDuration(span[0], span[1])}`}</span>
          </div>
        </div>
      )}
    </figure>
  )
}
