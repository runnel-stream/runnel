import { format } from 'date-fns'
import { otherKey, stackBuckets, type CostStack } from '../../lib/cost'
import { formatMachineHours, formatMoney } from '../../lib/format'
import type { CostAnswer } from '../../lib/types'
import { cn } from '../ui/cn'

// The fills of ordinary keys: the run outcome palette's hues and more,
// each at its 500 shade, which reads on the light and the dark card alike.
// Red is left out: it means failed.
const palette = [
  'fill-sky-500',
  'fill-emerald-500',
  'fill-amber-500',
  'fill-violet-500',
  'fill-pink-500',
  'fill-teal-500',
  'fill-orange-500',
  'fill-indigo-500',
]

// The overhead lines in slate, and other in the grey of cancelled runs.
const special: Record<string, string> = {
  'overhead: system': 'fill-slate-500 dark:fill-slate-400',
  'overhead: idle': 'fill-slate-300 dark:fill-slate-600',
  [otherKey]: 'fill-muted-foreground/50',
}

// fillOf is the fill of key: a fixed grey for the overhead lines and
// other, else a palette colour chosen by a hash of the key alone, so that
// a key keeps its colour when its rank changes between reads (two keys
// may then share a colour; the legend and the titles tell them apart).
export function fillOf(key: string): string {
  if (special[key]) return special[key]
  let h = 0
  for (let i = 0; i < key.length; i++) h = (Math.imul(h, 31) + key.charCodeAt(i)) | 0
  return palette[(h >>> 0) % palette.length]
}

// maxGapItems is how many unrecorded periods the screen reader list names.
const maxGapItems = 20

// Each bucket is this wide in the drawing's units, its bar a little less.
const slot = 10
const bar = 8
const chartH = 100

// timeText is a bucket's start as the axis and the bar titles show it:
// at a step of a day the UTC day (days are UTC days), else the day and
// minute in local time.
function timeText(ms: number, stepMs: number): string {
  return stepMs >= 86_400_000 ? new Date(ms).toISOString().slice(0, 10) : format(new Date(ms), 'MM-dd HH:mm')
}

interface CostChartProps {
  answer: CostAnswer
  // What the chart shows ("Cost by pipeline"): the caption of its table.
  label: string
  className?: string
}

// CostChart draws the answer's amounts as stacked bars, one per step of
// the range, with a hatched band over the steps the meter did not record.
// The drawing is hidden from screen readers: a table of each key's total
// carries the numbers instead, and a list the unrecorded periods. The
// hatched band lets the pointer through, so a bar under it keeps its
// title, which says when its step was not recorded in part or whole.
export function CostChart({ answer, label, className }: CostChartProps) {
  const stack = stackBuckets(answer)
  const { buckets, keys, max, stepMs } = stack
  const n = buckets.length
  const money = (amount: number, atLeast = false) => formatMoney(amount, answer.currency, atLeast)
  const bands = gapBands(stack)
  const shownGaps = answer.gaps.slice(0, maxGapItems)
  const gapMore = answer.gaps.length > maxGapItems || !!answer.gapsTruncated

  return (
    <div className={cn('rounded-lg border bg-card px-4 py-3', className)}>
      <div className="mb-2 flex flex-wrap items-start justify-between gap-x-4 gap-y-1">
        <h2 className="text-xs font-medium">{label}</h2>
        <ul aria-label="Legend" className="flex flex-wrap gap-x-3 gap-y-1 text-[11px] text-muted-foreground">
          {keys.map((k) => (
            <li key={k} className="inline-flex items-center gap-1">
              <svg aria-hidden width="8" height="8">
                <rect width="8" height="8" rx="2" className={fillOf(k)} />
              </svg>
              <span className="font-mono">{k}</span>
            </li>
          ))}
        </ul>
      </div>
      <div className="relative h-40">
        <svg
          data-chart
          aria-hidden
          viewBox={`0 0 ${Math.max(1, n) * slot} ${chartH}`}
          preserveAspectRatio="none"
          className="h-full w-full"
        >
          {buckets.map((b, i) => {
            let y = chartH
            return (
              <g key={b.start} data-bucket>
                <title>
                  {[
                    `${timeText(b.start, stepMs)}: ${money(b.total)}`,
                    ...keys.filter((k) => b.amounts[k]).map((k) => `${k} ${money(b.amounts[k])}`),
                    ...(b.gap ? [b.gapWhole ? 'not recorded' : 'partly not recorded'] : []),
                  ].join('\n')}
                </title>
                {/* The whole slot, so that the title shows over an empty step too. */}
                <rect x={i * slot} y={0} width={slot} height={chartH} className="fill-transparent" />
                {max > 0 &&
                  keys.map((k) => {
                    const v = b.amounts[k]
                    if (!v) return null
                    const h = (v / max) * chartH
                    y -= h
                    return <rect key={k} data-key={k} x={i * slot + (slot - bar) / 2} y={y} width={bar} height={h} className={fillOf(k)} />
                  })}
              </g>
            )
          })}
        </svg>
        {bands.map(([start, len]) => (
          <div
            key={start}
            title="not recorded"
            className="pointer-events-none absolute inset-y-0 border-x border-dashed border-muted-foreground/40 text-muted-foreground/40"
            style={{
              left: `${(start / n) * 100}%`,
              width: `${(len / n) * 100}%`,
              backgroundImage: 'repeating-linear-gradient(135deg, currentColor 0, currentColor 1px, transparent 1px, transparent 6px)',
            }}
          />
        ))}
      </div>
      {n > 0 && (
        <div aria-hidden className="mt-1 flex justify-between gap-2 text-[10px] tabular-nums text-muted-foreground">
          <span>{timeText(buckets[0].start, stepMs)}</span>
          {max > 0 && <span>Highest step {money(max)}</span>}
          <span>{timeText(buckets[n - 1].start, stepMs)}</span>
        </div>
      )}
      {answer.gapsTruncated && <p className="mt-1 text-[11px] text-muted-foreground">Some unrecorded periods are not shown.</p>}
      <table className="sr-only">
        <caption>{label}</caption>
        <thead>
          <tr>
            <th scope="col">Key</th>
            <th scope="col">Amount</th>
            <th scope="col">Machine-hours</th>
          </tr>
        </thead>
        <tbody>
          {keys.map((k) => (
            <tr key={k}>
              <th scope="row">{k}</th>
              <td>{money(stack.totals[k], stack.unpriced[k] > 0)}</td>
              <td>{formatMachineHours(stack.seconds[k])}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {answer.gaps.length > 0 && (
        <ul aria-label="Not recorded" className="sr-only">
          {shownGaps.map((g) => (
            <li key={g.from}>
              Not recorded from {format(new Date(g.from), 'MM-dd HH:mm')} to {format(new Date(g.to), 'MM-dd HH:mm')}: its cost is unknown.
            </li>
          ))}
          {gapMore && <li>and more not listed</li>}
        </ul>
      )}
    </div>
  )
}

// gapBands are the runs of buckets marked gap, each as its first bucket's
// index and its length.
function gapBands(stack: CostStack): [number, number][] {
  const out: [number, number][] = []
  stack.buckets.forEach((b, i) => {
    if (!b.gap) return
    const last = out.at(-1)
    if (last && last[0] + last[1] === i) last[1]++
    else out.push([i, 1])
  })
  return out
}
