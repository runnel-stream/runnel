import { formatMoney } from '../../lib/format'
import { cn } from '../ui/cn'
import { Tooltip } from '../ui/tooltip'

// What every money figure's tooltip says: it is the price list's estimate,
// not a bill.
export const estimateTip = 'Estimate from the prices in Cluster settings'

// What a figure whose time had no price at all says instead.
export const noPriceTip = 'These machines have no price in Cluster settings'

interface MoneyProps {
  amount: number
  currency: string
  atLeast?: boolean
  // noPrice: none of the figure's time had a price (whollyUnpriced).
  noPrice?: boolean
  className?: string
}

// Money is an amount of currency with the estimate tooltip; atLeast marks
// one that leaves out unpriced time. A figure with no price at all reads
// "no price", muted, as "≥ 0.00" would say nothing.
export function Money({ amount, currency, atLeast, noPrice, className }: MoneyProps) {
  if (noPrice) {
    return (
      <Tooltip label={noPriceTip}>
        <span tabIndex={0} className={cn('text-muted-foreground', className)}>
          no price
        </span>
      </Tooltip>
    )
  }
  return (
    <Tooltip label={estimateTip}>
      <span tabIndex={0} className={cn('tabular-nums', className)}>
        {formatMoney(amount, currency, atLeast)}
      </span>
    </Tooltip>
  )
}

// Dash stands for a figure that is not known; tip says why, when given.
export function Dash({ tip }: { tip?: string }) {
  if (!tip) return <span className="text-muted-foreground">—</span>
  return (
    <Tooltip label={tip}>
      <span tabIndex={0} className="text-muted-foreground">
        —
      </span>
    </Tooltip>
  )
}
