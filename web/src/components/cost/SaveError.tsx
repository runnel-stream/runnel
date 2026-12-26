import { RotateCw } from 'lucide-react'
import { ApiError } from '../../lib/api'
import { Button } from '../ui/button'
import { cn } from '../ui/cn'

// What a write over someone else's change says.
export const conflictText = 'The price list changed since you opened it. Reload and try again.'

// isConflict reports whether a price list write was refused because the
// list changed since it was read: 412, or 428 when it was made meanwhile.
export function isConflict(e: unknown): boolean {
  return e instanceof ApiError && (e.status === 412 || e.status === 428)
}

// SaveError says why a price list write failed: on a conflict, that the
// list changed, with a Reload button; otherwise the server's message as it
// is (a 422 carries the API server's).
export function SaveError({ error, onReload, className }: { error: unknown; onReload: () => void; className?: string }) {
  const conflict = isConflict(error)
  return (
    <div role="alert" className={cn('flex items-start gap-3 text-xs text-destructive', className)}>
      <p className="min-w-0 flex-1 whitespace-pre-wrap break-words">{conflict ? conflictText : error instanceof Error ? error.message : String(error)}</p>
      {conflict && (
        <Button type="button" variant="outline" size="sm" className="h-7 shrink-0" onClick={onReload}>
          <RotateCw />
          Reload
        </Button>
      )}
    </div>
  )
}
