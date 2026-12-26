import { TriangleAlert } from 'lucide-react'
import { cn } from '../ui/cn'

// DegradedBanner says that run history cannot be read and what the
// screen shows instead: what = "showing live runs only".
export function DegradedBanner({ what, className }: { what: string; className?: string }) {
  return (
    <div
      role="status"
      className={cn(
        'flex items-center gap-2 rounded-md border border-amber-500/30 bg-amber-500/10 px-3 py-2 text-xs text-amber-800 dark:text-amber-200',
        className,
      )}
    >
      <TriangleAlert aria-hidden className="h-3.5 w-3.5 shrink-0" />
      <span>Run history is unavailable; {what}</span>
    </div>
  )
}
