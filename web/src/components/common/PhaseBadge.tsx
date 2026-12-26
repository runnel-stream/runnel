import { phaseLabel, phaseOf, type Phase } from '../../lib/phase'
import { cn } from '../ui/cn'

type Tone = 'live' | 'waiting' | 'good' | 'bad' | 'quiet'

// Environment phases, as the API writes them. Anything else is a run or
// node phase, read through phaseOf (any case). One palette for both: in
// progress blue, waiting amber, done green, failed red.
const envTones = new Map<string, Tone>([
  ['Creating', 'live'],
  ['Removing', 'live'],
  ['Ready', 'good'],
  ['Failed', 'bad'],
])

const runTones: Record<Phase, Tone> = {
  running: 'live',
  backoff: 'live',
  pending: 'waiting',
  succeeded: 'good',
  failed: 'bad',
  cancelled: 'quiet',
  cascaded: 'quiet',
  unknown: 'quiet',
}

const toneClass: Record<Tone, string> = {
  live: 'bg-sky-500/10 text-sky-700 dark:text-sky-300',
  waiting: 'bg-amber-500/10 text-amber-700 dark:text-amber-300',
  good: 'bg-emerald-500/10 text-emerald-700 dark:text-emerald-300',
  bad: 'bg-red-500/10 text-red-700 dark:text-red-300',
  quiet: 'bg-muted text-muted-foreground',
}

const dotClass: Record<Tone, string> = {
  live: 'bg-sky-500 animate-pulse',
  waiting: 'bg-amber-500',
  good: 'bg-emerald-500',
  bad: 'bg-red-500',
  quiet: 'bg-muted-foreground/60',
}

// PhaseBadge shows a phase as a coloured pill: "Running", "Ready".
export function PhaseBadge({ phase, className }: { phase: string | null | undefined; className?: string }) {
  const env = envTones.get(phase ?? '')
  const p = phaseOf(phase)
  const tone = env ?? runTones[p]
  const label = env ? phase! : phaseLabel(p)
  return (
    <span
      className={cn(
        'inline-flex items-center gap-1.5 whitespace-nowrap rounded-full px-2 py-0.5 text-[11px] font-medium leading-4',
        toneClass[tone],
        className,
      )}
    >
      <span aria-hidden className={cn('h-1.5 w-1.5 rounded-full', dotClass[tone])} />
      {label}
    </span>
  )
}
