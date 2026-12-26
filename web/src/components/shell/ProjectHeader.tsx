import { Link } from 'react-router-dom'
import type { ProjectSummary } from '../../lib/types'
import { TabsList, TabsTrigger } from '../ui/tabs'
import { EnvSwitcher } from './EnvSwitcher'

// The hub's tabs, in the order of the strip; the first is the default.
export const hubTabs = [
  { value: 'home', label: 'Home' },
  { value: 'pipelines', label: 'Pipelines' },
  { value: 'runs', label: 'Runs' },
  { value: 'queues', label: 'Queues' },
  { value: 'cost', label: 'Cost' },
  { value: 'schedules', label: 'Schedules' },
  { value: 'alerts', label: 'Alerts' },
  { value: 'secrets', label: 'Secrets' },
  { value: 'settings', label: 'Settings' },
] as const

export type HubTab = (typeof hubTabs)[number]['value']

export function hubTabOf(s: string | null): HubTab {
  return hubTabs.find((t) => t.value === s)?.value ?? 'home'
}

// ProjectHeader is the top of the project hub: the project's name, the
// environment dropdown and the tab strip. It sits inside the hub's Tabs.
export function ProjectHeader({ project, env }: { project: ProjectSummary; env: string }) {
  return (
    <header className="space-y-4">
      <div className="flex items-center gap-3">
        <h1 className="truncate text-2xl font-semibold tracking-tight">
          <Link to={`/projects/${encodeURIComponent(project.name)}/${encodeURIComponent(env)}`} className="transition-colors hover:text-muted-foreground">
            {project.name}
          </Link>
        </h1>
        <EnvSwitcher project={project.name} env={env} environments={project.environments} />
      </div>
      <TabsList aria-label="Project sections">
        {hubTabs.map((t) => (
          <TabsTrigger key={t.value} value={t.value}>
            {t.label}
          </TabsTrigger>
        ))}
      </TabsList>
    </header>
  )
}
