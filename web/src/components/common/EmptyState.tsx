import type { LucideIcon } from 'lucide-react'
import type { ReactNode } from 'react'
import { cn } from '../ui/cn'

interface EmptyStateProps {
  icon?: LucideIcon
  title: string
  body?: ReactNode
  // A button or link offered as the way out (create the first one).
  action?: ReactNode
  className?: string
}

// EmptyState says that there is nothing to show yet, and what to do.
export function EmptyState({ icon: Icon, title, body, action, className }: EmptyStateProps) {
  return (
    <div className={cn('flex flex-col items-center justify-center gap-2 rounded-lg border border-dashed px-6 py-12 text-center', className)}>
      {Icon && <Icon aria-hidden className="mb-1 h-8 w-8 text-muted-foreground/70" strokeWidth={1.5} />}
      <p className="text-sm font-medium">{title}</p>
      {body && <div className="max-w-md text-sm text-muted-foreground">{body}</div>}
      {action && <div className="mt-2">{action}</div>}
    </div>
  )
}
