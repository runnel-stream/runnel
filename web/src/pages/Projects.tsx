import { FolderOpen, FolderPlus, Plus } from 'lucide-react'
import { Link } from 'react-router-dom'
import { EmptyState } from '../components/common/EmptyState'
import { ErrorState } from '../components/common/ErrorState'
import { Loading } from '../components/common/Loading'
import { PhaseBadge } from '../components/common/PhaseBadge'
import { NewProjectDialog } from '../components/shell/NewProjectDialog'
import { Button } from '../components/ui/button'
import { useProjects } from '../lib/queries'
import type { ProjectSummary } from '../lib/types'

// Projects: every project of the install as a card, and New project.
export function Projects() {
  const projects = useProjects()
  const newButton = (
    <Button size="sm">
      <Plus />
      New project
    </Button>
  )

  return (
    <div className="space-y-6">
      <div className="flex items-start justify-between gap-4">
        <div className="space-y-1">
          <h1 className="text-2xl font-semibold tracking-tight">Projects</h1>
          <p className="text-sm text-muted-foreground">Every project of this install, with its environments.</p>
        </div>
        <NewProjectDialog trigger={newButton} />
      </div>

      {projects.isPending ? (
        <Loading label="Loading projects…" />
      ) : projects.isError ? (
        <ErrorState title="Projects cannot be read" error={projects.error} onRetry={() => void projects.refetch()} />
      ) : projects.data.length === 0 ? (
        <EmptyState
          icon={FolderPlus}
          title="No projects yet"
          body="A project groups environments, one namespace each, where pipelines run."
          action={<NewProjectDialog trigger={newButton} />}
        />
      ) : (
        <ul className="grid grid-cols-3 gap-4 2xl:grid-cols-4">
          {projects.data.map((p) => (
            <li key={p.name}>
              <ProjectCard project={p} />
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}

function ProjectCard({ project: p }: { project: ProjectSummary }) {
  const live = p.environments.reduce((n, e) => n + (e.liveRuns?.length ?? 0), 0)
  return (
    <Link
      to={`/projects/${encodeURIComponent(p.name)}`}
      className="flex h-full flex-col gap-3 rounded-lg border bg-card p-4 shadow-sm transition hover:border-foreground/20 hover:shadow-md focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
    >
      <div className="flex items-center gap-2">
        <FolderOpen aria-hidden className="h-4 w-4 shrink-0 text-sky-500" />
        <span className="flex-1 truncate text-sm font-semibold">{p.name}</span>
        {live > 0 && (
          <span className="inline-flex items-center gap-1 text-[11px] text-sky-700 dark:text-sky-300">
            <span aria-hidden className="h-1.5 w-1.5 animate-pulse rounded-full bg-sky-500" />
            {`${live} live run${live === 1 ? '' : 's'}`}
          </span>
        )}
      </div>
      {p.environments.length === 0 ? (
        <p className="text-xs text-muted-foreground">No environments</p>
      ) : (
        <ul className="divide-y rounded-md border bg-muted/20 text-xs">
          {p.environments.map((e) => (
            <li key={e.name} className="flex items-center justify-between gap-2 px-2.5 py-1.5">
              <span className="truncate font-mono">{e.name}</span>
              <PhaseBadge phase={e.phase} />
            </li>
          ))}
        </ul>
      )}
    </Link>
  )
}
