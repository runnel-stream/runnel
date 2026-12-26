import type { DayOutcomes, RunStats } from '../../lib/types'
import { cn } from '../ui/cn'

// Outcome colours, shared by the tiles and the bars.
const outcome = {
  succeeded: { text: 'text-emerald-600 dark:text-emerald-400', fill: 'fill-emerald-500' },
  failed: { text: 'text-red-600 dark:text-red-400', fill: 'fill-red-500' },
  cancelled: { text: 'text-muted-foreground', fill: 'fill-muted-foreground/50' },
} as const

interface Tile {
  label: string
  // undefined: not known (history unavailable).
  value: number | undefined
  tone?: string
}

// StatTiles shows run counts (live: running and pending; from the
// history: outcomes and the last day and week) and the outcomes per day.
// With stats.degraded the history's counts are not known and show "—".
export function StatTiles({ stats, className }: { stats: RunStats; className?: string }) {
  const known = !stats.degraded
  const hist = (n: number) => (known ? n : undefined)
  const tiles: Tile[] = [
    { label: 'Running', value: stats.running, tone: 'text-sky-600 dark:text-sky-400' },
    { label: 'Pending', value: stats.pending, tone: 'text-amber-600 dark:text-amber-400' },
    { label: 'Succeeded', value: hist(stats.succeeded), tone: outcome.succeeded.text },
    { label: 'Failed', value: hist(stats.failed), tone: outcome.failed.text },
    { label: 'Cancelled', value: hist(stats.cancelled) },
    { label: 'Last 24 h', value: hist(stats.last24h) },
    { label: 'Last 7 d', value: hist(stats.last7d) },
  ]

  return (
    <section aria-label="Run statistics" className={cn('space-y-3', className)}>
      <div className="grid grid-cols-7 divide-x rounded-lg border bg-card">
        {tiles.map((t) => (
          <div key={t.label} role="group" aria-label={t.label} className="px-4 py-3">
            <div aria-hidden className="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">{t.label}</div>
            <div className={cn('mt-1 text-2xl font-semibold tabular-nums', t.value ? t.tone : 'text-foreground/70')}>
              {t.value === undefined ? '—' : t.value.toLocaleString()}
            </div>
          </div>
        ))}
      </div>
      {known && <DayBars days={stats.perDay} />}
    </section>
  )
}

const barW = 14
const gap = 6
const chartH = 72
// The least height an outcome with any runs is drawn at, so that a few
// runs beside thousands (2 failed in 3,000) can still be seen.
const minSegH = 3

// barHeights are the heights of a day's outcomes in the chart, for the
// largest day's total max: in proportion, but no outcome with runs lower
// than minSegH. What that adds is taken off the day's tallest outcome, so
// a bar never leaves the chart.
export function barHeights(counts: number[], max: number): number[] {
  const hs = counts.map((n) => (n > 0 ? Math.max(minSegH, (n / max) * chartH) : 0))
  const over = hs.reduce((a, b) => a + b, 0) - chartH
  if (over > 0) {
    const tallest = hs.indexOf(Math.max(...hs))
    hs[tallest] = Math.max(minSegH, hs[tallest] - over)
  }
  return hs
}

// DayBars draws a stacked bar per day: succeeded at the bottom, then
// failed, then cancelled. Each bar's title tells its counts.
function DayBars({ days }: { days: DayOutcomes[] }) {
  const totals = days.map((d) => d.succeeded + d.failed + d.cancelled)
  const max = Math.max(0, ...totals)
  return (
    <div className="rounded-lg border bg-card px-4 py-3">
      <div className="mb-2 flex items-center justify-between">
        <h2 className="text-xs font-medium">Finished runs per day</h2>
        <div className="flex gap-3 text-[11px] text-muted-foreground">
          {(['succeeded', 'failed', 'cancelled'] as const).map((k) => (
            <span key={k} className="inline-flex items-center gap-1">
              <svg aria-hidden width="8" height="8">
                <rect width="8" height="8" rx="2" className={outcome[k].fill} />
              </svg>
              {k[0].toUpperCase() + k.slice(1)}
            </span>
          ))}
        </div>
      </div>
      {max === 0 ? (
        <p className="py-6 text-center text-xs text-muted-foreground">No finished runs in this period.</p>
      ) : (
        <svg
          role="img"
          aria-label="Finished runs per day"
          viewBox={`0 0 ${days.length * (barW + gap)} ${chartH}`}
          preserveAspectRatio="none"
          className="h-20 w-full"
        >
          {days.map((d, i) => {
            const x = i * (barW + gap) + gap / 2
            const [s, f, c] = barHeights([d.succeeded, d.failed, d.cancelled], max)
            return (
              <g key={d.day}>
                <title>{`${d.day}: ${d.succeeded} succeeded, ${d.failed} failed, ${d.cancelled} cancelled`}</title>
                <rect x={x} y={0} width={barW} height={chartH} className="fill-muted/40" />
                <rect x={x} y={chartH - s} width={barW} height={s} className={outcome.succeeded.fill} />
                <rect x={x} y={chartH - s - f} width={barW} height={f} className={outcome.failed.fill} />
                <rect x={x} y={chartH - s - f - c} width={barW} height={c} className={outcome.cancelled.fill} />
              </g>
            )
          })}
        </svg>
      )}
      {days.length > 0 && (
        <div className="mt-1 flex justify-between text-[10px] tabular-nums text-muted-foreground">
          <span>{days[0].day}</span>
          <span>{days[days.length - 1].day}</span>
        </div>
      )}
    </div>
  )
}
