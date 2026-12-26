import { useQuery } from '@tanstack/react-query'
import { ChevronsLeft, ChevronsRight, FolderOpen, LayoutDashboard, Server, Waves, type LucideIcon } from 'lucide-react'
import { forwardRef, useState, type ComponentPropsWithoutRef } from 'react'
import { NavLink, useMatch } from 'react-router-dom'
import { request } from '../../lib/api'
import type { StreamState } from '../../lib/events'
import { isFramed } from '../../lib/frameRoute'
import { Button } from '../ui/button'
import { cn } from '../ui/cn'
import { Tooltip } from '../ui/tooltip'
import { ThemeSwitch } from './ThemeSwitch'

interface Item {
  to: string
  label: string
  icon: LucideIcon
  end?: boolean
}

const items: Item[] = [
  { to: '/', label: 'Dashboard', icon: LayoutDashboard, end: true },
  { to: '/projects', label: 'Projects', icon: FolderOpen },
  { to: '/cluster', label: 'Cluster', icon: Server },
]

// The console's version, as GET api/ping reports it.
function useConsoleVersion(): string {
  const { data } = useQuery({
    queryKey: ['ping'],
    queryFn: ({ signal }) => request<{ version: string }>('GET', 'api/ping', undefined, { signal }),
    staleTime: Infinity,
  })
  return data?.version ?? ''
}

// useFolded says whether the sidebar is a narrow rail. Inside a project
// it is, by default, to give the hub room; elsewhere it is wide. A click
// on the toggle overrides the default for as long as the user stays on
// the same side of that line (inside a project or not).
function useFolded(): [boolean, () => void] {
  const inProject = useMatch('/projects/:project/*') !== null
  const [choice, setChoice] = useState<{ inProject: boolean; folded: boolean } | null>(null)
  const folded = choice !== null && choice.inProject === inProject ? choice.folded : inProject
  return [folded, () => setChoice({ inProject, folded: !folded })]
}

// Sidebar is the main navigation: the wordmark (unless the console is
// framed), the three sections, and
// at the foot the theme, the live stream's state, the console version and
// the fold toggle.
export function Sidebar({ streamState }: { streamState: StreamState }) {
  const [folded, toggle] = useFolded()
  const version = useConsoleVersion()
  const reconnecting = streamState === 'reconnecting'
  const status = reconnecting ? 'Reconnecting' : 'Live'

  return (
    <aside
      data-folded={folded}
      className={cn('flex shrink-0 flex-col border-r bg-card transition-[width] duration-150 ease-out', folded ? 'w-[60px]' : 'w-60')}
    >
      {/* Framed by the platform, its bar already carries the mark. */}
      {!isFramed() && (
        <NavLink to="/" aria-label="Runnel" className={cn('flex h-14 items-center gap-2.5', folded ? 'justify-center' : 'px-4')}>
          <span className="grid size-8 place-items-center rounded-md bg-foreground text-background">
            <Waves aria-hidden className="size-[18px]" />
          </span>
          {!folded && <span className="text-[15px] font-semibold tracking-tight">Runnel</span>}
        </NavLink>
      )}

      <nav aria-label="Main" className="flex-1 px-2 pt-2">
        <ul className="flex flex-col gap-0.5">
          {items.map((item) => (
            <li key={item.to}>
              <SideLink item={item} folded={folded} />
            </li>
          ))}
        </ul>
      </nav>

      <div className={cn('flex flex-col gap-1 border-t p-2', folded && 'items-center')}>
        <ThemeSwitch compact={folded} className={cn(!folded && 'w-full')} />
        <Tooltip label={reconnecting ? 'Live updates lost; reconnecting' : 'Live updates on'} side="right">
          <div role="status" className={cn('flex h-8 items-center gap-2 text-xs text-muted-foreground', folded ? 'justify-center' : 'px-2')}>
            <span aria-hidden className={cn('size-2 rounded-full', reconnecting ? 'animate-pulse bg-amber-500' : 'bg-emerald-500')} />
            <span className={cn(folded && 'sr-only')}>{status}</span>
            {version && <span className={cn('ml-auto truncate font-mono text-[10px]', folded && 'sr-only')}>{version}</span>}
          </div>
        </Tooltip>
        <Button
          variant="ghost"
          size={folded ? 'icon' : 'sm'}
          onClick={toggle}
          aria-label={folded ? 'Unfold sidebar' : 'Fold sidebar'}
          className={cn('text-muted-foreground hover:text-foreground', !folded && 'w-full justify-start gap-2 px-2')}
        >
          {folded ? <ChevronsRight aria-hidden /> : <ChevronsLeft aria-hidden />}
          {!folded && <span className="text-xs">Fold</span>}
        </Button>
      </div>
    </aside>
  )
}

// SideLink is one section link. Folded, it is an icon with its name as a
// tooltip. The active one is marked by a bar at its left edge.
function SideLink({ item, folded }: { item: Item; folded: boolean }) {
  return folded ? (
    <Tooltip label={item.label} side="right">
      <SideAnchor item={item} folded />
    </Tooltip>
  ) : (
    <SideAnchor item={item} folded={false} />
  )
}

type SideAnchorProps = { item: Item; folded: boolean } & Omit<ComponentPropsWithoutRef<'a'>, 'className' | 'children' | 'href'>

// SideAnchor is the link itself. Its class depends on whether it is the
// active one, so it is set here, not on the element a Tooltip wraps: the
// tooltip's trigger joins class names as text, which a function is not.
const SideAnchor = forwardRef<HTMLAnchorElement, SideAnchorProps>(function SideAnchor({ item, folded, ...rest }, ref) {
  const { to, label, icon: Icon, end } = item
  return (
    <NavLink
      {...rest}
      ref={ref}
      to={to}
      end={end}
      aria-label={folded ? label : undefined}
      className={({ isActive }) =>
        cn(
          'relative flex h-9 items-center gap-2.5 rounded-md text-[13px] transition-colors',
          folded ? 'justify-center' : 'px-3',
          isActive
            ? 'bg-secondary font-medium text-foreground before:absolute before:inset-y-2 before:left-0 before:w-[3px] before:rounded-full before:bg-foreground'
            : 'text-muted-foreground hover:bg-secondary/60 hover:text-foreground',
        )
      }
    >
      <Icon aria-hidden className="size-4 shrink-0" />
      {!folded && label}
    </NavLink>
  )
})
