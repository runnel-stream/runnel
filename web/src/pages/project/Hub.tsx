import { Layers } from 'lucide-react'
import { useEffect, type ComponentType, type ReactElement } from 'react'
import { Navigate, useParams, useSearchParams } from 'react-router-dom'
import { EmptyState } from '../../components/common/EmptyState'
import { ErrorState } from '../../components/common/ErrorState'
import { Loading } from '../../components/common/Loading'
import { hubTabOf, hubTabs, ProjectHeader, type HubTab } from '../../components/shell/ProjectHeader'
import { Tabs, TabsContent } from '../../components/ui/tabs'
import { useProjects } from '../../lib/queries'
import type { ProjectSummary } from '../../lib/types'
import { NotFound } from '../NotFound'
import { Alerts } from './Alerts'
import { Cost } from './Cost'
import type { TabProps } from './envState'
import { Home } from './Home'
import { Pipelines } from './Pipelines'
import { Queues } from './Queues'
import { Runs } from './Runs'
import { Schedules } from './Schedules'
import { Secrets } from './Secrets'
import { Settings } from './Settings'

// The environment last shown of each project is kept under this key.
const lastEnvKey = (project: string) => `runnel.env.${project}`

// useProject reads the project list and finds name in it; the element is
// the page to show instead while it loads, fails or is not found.
function useProject(name: string): { project?: ProjectSummary; fallback?: ReactElement } {
  const q = useProjects()
  if (q.isPending) return { fallback: <Loading /> }
  if (q.isError) return { fallback: <ErrorState title="Projects cannot be read" error={q.error} onRetry={() => void q.refetch()} /> }
  const project = q.data.find((p) => p.name === name)
  if (!project) {
    return {
      fallback: <NotFound title="Project not found" body={`There is no project named ${name}.`} to="/projects" toLabel="All projects" />,
    }
  }
  return { project }
}

// ProjectIndex sends /projects/:project to the environment last shown,
// or else the first.
export function ProjectIndex() {
  const name = useParams().project ?? ''
  const { project, fallback } = useProject(name)
  if (!project) return fallback
  const envs = project.environments
  if (envs.length === 0) {
    return <EmptyState icon={Layers} title="No environments" body={`Project ${name} has no environments yet.`} className="mt-8" />
  }
  const last = localStorage.getItem(lastEnvKey(name))
  const env = envs.find((e) => e.name === last) ?? envs[0]
  return <Navigate to={`/projects/${encodeURIComponent(name)}/${encodeURIComponent(env.name)}`} replace />
}

// Hub is the project hub of one environment; ?tab= picks the tab.
export function Hub() {
  const params = useParams()
  const name = params.project ?? ''
  const envName = params.env ?? ''
  const [search, setSearch] = useSearchParams()
  const tab = hubTabOf(search.get('tab'))
  const { project, fallback } = useProject(name)
  const env = project?.environments.find((e) => e.name === envName)

  useEffect(() => {
    if (env) localStorage.setItem(lastEnvKey(name), env.name)
  }, [name, env])

  if (!project) return fallback
  if (!env) {
    return (
      <NotFound
        title="Environment not found"
        body={`Project ${name} has no environment named ${envName}.`}
        to={`/projects/${encodeURIComponent(name)}`}
        toLabel={`Open ${name}`}
      />
    )
  }

  // A tab change starts from a clean query: other tabs' filters go.
  return (
    <Tabs value={tab} onValueChange={(v) => setSearch({ tab: v })}>
      <ProjectHeader project={project} env={env.name} />
      {hubTabs.map((t) => {
        const Screen = tabScreens[t.value]
        return (
          <TabsContent key={t.value} value={t.value}>
            {/* Keyed by project and environment: a change of either drops
                every tab's own state, its open dialogs with it, so that
                none writes to the environment it was not opened for. */}
            {Screen ? <Screen key={`${project.name}/${env.name}`} project={project} env={env} /> : <TabPlaceholder label={t.label} env={env.name} />}
          </TabsContent>
        )
      })}
    </Tabs>
  )
}

// The screen of each tab; a tab without one shows a placeholder until
// it is written.
const tabScreens: Partial<Record<HubTab, ComponentType<TabProps>>> = {
  home: Home,
  pipelines: Pipelines,
  runs: Runs,
  queues: Queues,
  cost: Cost,
  schedules: Schedules,
  alerts: Alerts,
  secrets: Secrets,
  settings: Settings,
}

// TabPlaceholder stands for a tab until its screen is written.
function TabPlaceholder({ label, env }: { label: string; env: string }) {
  return <EmptyState title={label} body={`The ${label.toLowerCase()} of ${env} appear here.`} />
}
