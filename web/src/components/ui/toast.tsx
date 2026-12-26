import { X } from 'lucide-react'
import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import { cn } from './cn'

export interface ToastInput {
  title: string
  description?: string
  variant?: 'default' | 'destructive'
  // How long the toast stays, in ms; error toasts stay longer by default.
  duration?: number
}

interface ToastItem extends ToastInput {
  id: number
}

interface ToastApi {
  toast: (t: ToastInput) => number
  dismiss: (id: number) => void
}

const ToastContext = createContext<ToastApi | null>(null)

// useToast shows short notices in the corner of the page. It needs a
// ToastProvider above it.
export function useToast(): ToastApi {
  const api = useContext(ToastContext)
  if (!api) throw new Error('useToast outside ToastProvider')
  return api
}

// At most this many toasts are shown; older ones make way.
const maxToasts = 4

export function ToastProvider({ children }: { children: ReactNode }) {
  const [items, setItems] = useState<ToastItem[]>([])
  const nextId = useRef(1)

  const dismiss = useCallback((id: number) => setItems((xs) => xs.filter((x) => x.id !== id)), [])
  const toast = useCallback((t: ToastInput) => {
    const id = nextId.current++
    setItems((xs) => [...xs, { ...t, id }].slice(-maxToasts))
    return id
  }, [])
  const api = useMemo(() => ({ toast, dismiss }), [toast, dismiss])

  return (
    <ToastContext.Provider value={api}>
      {children}
      <ol aria-label="Notifications" className="pointer-events-none fixed bottom-4 right-4 z-[60] flex w-80 flex-col gap-2">
        {items.map((t) => (
          <ToastView key={t.id} item={t} dismiss={dismiss} />
        ))}
      </ol>
    </ToastContext.Provider>
  )
}

function ToastView({ item, dismiss }: { item: ToastItem; dismiss: (id: number) => void }) {
  const destructive = item.variant === 'destructive'
  const duration = item.duration ?? (destructive ? 8000 : 4000)
  useEffect(() => {
    const t = setTimeout(() => dismiss(item.id), duration)
    return () => clearTimeout(t)
  }, [duration, dismiss, item.id])
  return (
    <li
      role={destructive ? 'alert' : 'status'}
      className={cn(
        'pointer-events-auto relative rounded-lg border bg-popover p-3 pr-8 text-sm text-popover-foreground shadow-lg animate-in fade-in-0 slide-in-from-bottom-2',
        destructive && 'border-destructive/40',
      )}
    >
      <p className={cn('font-medium', destructive && 'text-destructive')}>{item.title}</p>
      {item.description && <p className="mt-0.5 break-words text-xs text-muted-foreground">{item.description}</p>}
      <button
        type="button"
        onClick={() => dismiss(item.id)}
        className="absolute right-2 top-2 rounded-sm p-0.5 text-muted-foreground hover:text-foreground"
        aria-label="Dismiss"
      >
        <X className="h-3.5 w-3.5" />
      </button>
    </li>
  )
}
