import { AlertCircle, RotateCw } from 'lucide-react'
import { Button } from '../ui/button'
import { cn } from '../ui/cn'

interface ErrorStateProps {
  title?: string
  error: unknown
  // When given, a Retry button calls it (a query's refetch).
  onRetry?: () => void
  // The label of that button.
  retryLabel?: string
  className?: string
}

// ErrorState says that a read failed, with the server's message as text.
export function ErrorState({ title = 'Something went wrong', error, onRetry, retryLabel = 'Retry', className }: ErrorStateProps) {
  const message = error instanceof Error ? error.message : String(error ?? '')
  return (
    <div role="alert" className={cn('flex flex-col items-center gap-2 rounded-lg border border-destructive/30 bg-destructive/5 px-6 py-10 text-center', className)}>
      <AlertCircle aria-hidden className="h-6 w-6 text-destructive" />
      <p className="text-sm font-medium">{title}</p>
      {message && <p className="max-w-lg whitespace-pre-wrap break-words text-xs text-muted-foreground">{message}</p>}
      {onRetry && (
        <Button variant="outline" size="sm" className="mt-2" onClick={onRetry}>
          <RotateCw />
          {retryLabel}
        </Button>
      )}
    </div>
  )
}
