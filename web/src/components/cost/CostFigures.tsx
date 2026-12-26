import type { ReactNode } from 'react'
import type { CostSummary } from '../../lib/types'
import { cn } from '../ui/cn'
import { Tooltip } from '../ui/tooltip'
import { Dash, Money } from './Money'

// Why a burn rate may be unknown: the API needs 5 recorded minutes of the
// last 30.
export const noBurnTip = 'Not enough recent minutes recorded'

// The tooltip of the Today label: the day is the UTC day.
export const todayTip = 'Since 00:00 UTC'

// Figure is one labelled number, as the run stat tiles draw them; tip,
// when given, explains the label; valueClassName sizes the number (2xl
// by default).
export function Figure({
  label,
  tip,
  children,
  className,
  valueClassName = 'text-2xl',
}: {
  label: string
  tip?: string
  children: ReactNode
  className?: string
  valueClassName?: string
}) {
  const text = <div className="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">{label}</div>
  return (
    <div role="group" aria-label={label} className={cn('px-4 py-3', className)}>
      {tip ? (
        <Tooltip label={tip}>
          <div tabIndex={0} className="w-fit">
            {text}
          </div>
        </Tooltip>
      ) : (
        text
      )}
      <div className={cn('mt-1 font-semibold', valueClassName)}>{children}</div>
    </div>
  )
}

// BurnRate is the amount per hour of the last recorded minutes, or a dash
// when too few were recorded. The unit stays on the figure's line.
export function BurnRate({ summary, currency }: { summary: CostSummary; currency: string }) {
  if (summary.burnPerHour === null) return <Dash tip={noBurnTip} />
  return (
    <span className="whitespace-nowrap">
      <Money amount={summary.burnPerHour} currency={currency} atLeast={summary.atLeast} />{' '}
      <span className="text-sm font-normal text-muted-foreground">per hour</span>
    </span>
  )
}

// CostFigures shows a range's three figures: spent in it, the burn rate
// now, and today's amount (UTC), marked "at least" from today's own
// unpriced time.
export function CostFigures({ summary, currency }: { summary: CostSummary; currency: string }) {
  return (
    <section aria-label="Cost figures" className="grid grid-cols-3 divide-x rounded-lg border bg-card">
      <Figure label="Spent">
        <Money amount={summary.amount} currency={currency} atLeast={summary.atLeast} />
      </Figure>
      <Figure label="Burn rate">
        <BurnRate summary={summary} currency={currency} />
      </Figure>
      <Figure label="Today" tip={todayTip}>
        <Money amount={summary.today} currency={currency} atLeast={summary.todayAtLeast} />
      </Figure>
    </section>
  )
}
