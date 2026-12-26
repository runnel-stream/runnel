import { Loader2 } from 'lucide-react'
import { cn } from '../ui/cn'

// Loading is a quiet spinner with a label, centred in its space.
export function Loading({ label = 'Loading…', className }: { label?: string; className?: string }) {
  return (
    <div role="status" className={cn('flex items-center justify-center gap-2 py-12 text-sm text-muted-foreground', className)}>
      <Loader2 aria-hidden className="h-4 w-4 animate-spin" />
      {label}
    </div>
  )
}
