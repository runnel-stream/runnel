import { LayoutGrid, Plus, Search } from 'lucide-react'
import { useState } from 'react'
import { NavLink } from 'react-router-dom'
import { useProjects } from '../../lib/queries'
import type { ProjectSummary } from '../../lib/types'
import { Button } from '../ui/button'
import { cn } from '../ui/cn'
import { Input } from '../ui/input'
import { Resizable } from '../ui/resizable'
import { NewProjectDialog } from './NewProjectDialog'

const rowClass = (active: boolean) =>
  cn(
    'flex h-8 items-center gap-2 rounded-md px-2 text-[13px] transition-colors',
    active ? 'bg-secondary font-medium text-foreground' : 'text-muted-foreground hover:bg-secondary/60 hover:text-foreground',
  )

// ProjectsSidebar is the column beside the main sidebar on project routes:
// a filter and New project on top, a link to the projects page, then
// every project. The user can drag its width.
export function ProjectsSidebar() {
  const projects = useProjects()
  const [filter, setFilter] = useState('')
  const needle = filter.trim().toLowerCase()
  const all = projects.data ?? []
  const shown = needle ? all.filter((p) => p.name.toLowerCase().includes(needle)) : all

  return (
    <Resizable side="left" defaultSize={240} minSize={180} maxSize={380} storageKey="runnel.projectsSidebar.width" className="border-r bg-background">
      <div className="flex h-full flex-col">
        <div className="flex items-center gap-1.5 border-b p-2.5">
          <div className="relative flex-1">
            <Search aria-hidden className="pointer-events-none absolute left-2.5 top-1/2 size-3.5 -translate-y-1/2 text-muted-foreground" />
            <Input value={filter} onChange={(e) => setFilter(e.target.value)} placeholder="Filter" aria-label="Filter projects" className="h-8 pl-8 text-[13px]" />
          </div>
          <NewProjectDialog
            trigger={
              <Button variant="outline" size="icon" aria-label="New project" title="New project">
                <Plus />
              </Button>
            }
          />
        </div>

        <div className="px-2 pt-2">
          <NavLink to="/projects" end className={({ isActive }) => rowClass(isActive)}>
            <LayoutGrid aria-hidden className="size-4" />
            <span className="flex-1">All projects</span>
            {projects.isSuccess && <span className="text-[11px] tabular-nums text-muted-foreground">{all.length}</span>}
          </NavLink>
        </div>

        <nav aria-label="Projects" className="flex-1 overflow-y-auto px-2 pb-3 pt-1">
          <ListState projects={projects} empty={shown.length === 0} filtered={needle !== ''} />
          <ul className="flex flex-col gap-0.5">
            {shown.map((p) => (
              <li key={p.name}>
                <ProjectLink project={p} />
              </li>
            ))}
          </ul>
        </nav>
      </div>
    </Resizable>
  )
}

function ProjectLink({ project }: { project: ProjectSummary }) {
  const n = project.environments.length
  return (
    <NavLink to={`/projects/${encodeURIComponent(project.name)}`} className={({ isActive }) => rowClass(isActive)}>
      <span aria-hidden className="grid size-5 shrink-0 place-items-center rounded bg-secondary text-[10px] font-semibold uppercase text-secondary-foreground">
        {project.name.slice(0, 1)}
      </span>
      <span className="flex-1 truncate">{project.name}</span>
      <span className="text-[11px] tabular-nums text-muted-foreground" title={`${n} environment${n === 1 ? '' : 's'}`}>
        {n}
      </span>
    </NavLink>
  )
}

// ListState is the line shown in place of the list while it loads, when
// it fails, or when nothing is in it.
function ListState({ projects, empty, filtered }: { projects: ReturnType<typeof useProjects>; empty: boolean; filtered: boolean }) {
  let text = ''
  if (projects.isPending) text = 'Loading projects…'
  else if (projects.isError) text = projects.error.message
  else if (empty) text = filtered ? 'Nothing matches the filter.' : 'There are no projects yet.'
  if (!text) return null
  return (
    <p role={projects.isError ? 'alert' : undefined} className={cn('break-words px-2 py-3 text-xs', projects.isError ? 'text-destructive' : 'text-muted-foreground')}>
      {text}
    </p>
  )
}
