import { ChevronDown, Layers } from 'lucide-react'
import { useNavigate, useSearchParams } from 'react-router-dom'
import type { EnvSummary } from '../../lib/types'
import { PhaseBadge } from '../common/PhaseBadge'
import { Button } from '../ui/button'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuLabel,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '../ui/dropdown-menu'

interface EnvSwitcherProps {
  project: string
  env: string
  environments: EnvSummary[]
}

// EnvSwitcher is the environment dropdown of the project header. Picking
// one opens the same hub tab in that environment.
export function EnvSwitcher({ project, env, environments }: EnvSwitcherProps) {
  const navigate = useNavigate()
  const [search] = useSearchParams()
  const tab = search.get('tab')

  const go = (next: string) => {
    if (next === env) return
    const q = tab ? `?tab=${encodeURIComponent(tab)}` : ''
    navigate(`/projects/${encodeURIComponent(project)}/${encodeURIComponent(next)}${q}`)
  }

  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button variant="outline" size="sm" aria-label={`Environment: ${env}`} className="gap-1.5 font-medium">
          <Layers aria-hidden className="text-muted-foreground" />
          {env}
          <ChevronDown aria-hidden className="text-muted-foreground" />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent className="min-w-56">
        <DropdownMenuLabel>Environments</DropdownMenuLabel>
        <DropdownMenuSeparator />
        <DropdownMenuRadioGroup value={env} onValueChange={go}>
          {environments.map((e) => (
            <DropdownMenuRadioItem key={e.name} value={e.name} className="justify-between gap-4">
              <span className="truncate">{e.name}</span>
              <PhaseBadge phase={e.phase} />
            </DropdownMenuRadioItem>
          ))}
        </DropdownMenuRadioGroup>
      </DropdownMenuContent>
    </DropdownMenu>
  )
}
