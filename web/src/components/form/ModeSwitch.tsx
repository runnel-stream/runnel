import { Button } from '../ui/button'
import { cn } from '../ui/cn'

interface ModeSwitchProps<T extends string> {
  // Each mode with the words of its button, in the order drawn.
  modes: readonly (readonly [T, string])[]
  value: T
  onChange: (mode: T) => void
}

// ModeSwitch picks one of a few ways to show the same thing (a config as
// a form or as JSON): a button per way, the one picked pressed.
export function ModeSwitch<T extends string>({ modes, value, onChange }: ModeSwitchProps<T>) {
  return (
    <div className="inline-flex rounded-md border p-0.5">
      {modes.map(([m, text]) => (
        <Button
          key={m}
          variant="ghost"
          size="sm"
          aria-pressed={value === m}
          className={cn('h-6 px-2 text-[11px]', value === m && 'bg-accent text-accent-foreground')}
          onClick={() => onChange(m)}
        >
          {text}
        </Button>
      ))}
    </div>
  )
}
