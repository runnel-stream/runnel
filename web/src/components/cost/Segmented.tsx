import { cn } from '../ui/cn'

interface SegmentedProps<T extends string> {
  // The group's name, read by screen readers.
  label: string
  value: T
  options: readonly { value: T; label: string }[]
  onChange: (v: T) => void
}

// Segmented is a row of buttons of which one is on, as the Rills tab's
// category filter draws it.
export function Segmented<T extends string>({ label, value, options, onChange }: SegmentedProps<T>) {
  return (
    <div className="flex items-center gap-0.5 rounded-md border p-0.5" role="group" aria-label={label}>
      {options.map((o) => {
        const on = o.value === value
        return (
          <button
            key={o.value}
            type="button"
            aria-pressed={on}
            onClick={() => onChange(o.value)}
            className={cn(
              'h-7 rounded px-2 text-xs transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
              on ? 'bg-primary text-primary-foreground' : 'text-muted-foreground hover:bg-accent hover:text-accent-foreground',
            )}
          >
            {o.label}
          </button>
        )
      })}
    </div>
  )
}
