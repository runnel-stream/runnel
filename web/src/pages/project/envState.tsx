import { CircleAlert, Hourglass } from 'lucide-react'
import { EmptyState } from '../../components/common/EmptyState'
import { useEnv } from '../../lib/queries'
import type { EnvSummary, ProjectSummary } from '../../lib/types'

// What every hub tab is given: the project and the environment shown.
export interface TabProps {
  project: ProjectSummary
  env: EnvSummary
}

export const isReady = (env: EnvSummary) => env.phase === 'Ready'

// useReadyEnv reads the environment's view, only while it is Ready (the
// API answers 404 for one that is not).
export function useReadyEnv(project: string, env: EnvSummary) {
  return useEnv(project, isReady(env) ? env.name : undefined)
}

// EnvNotReady says why a tab has nothing to show: the environment's phase
// and the controller's message.
export function EnvNotReady({ env, className }: { env: EnvSummary; className?: string }) {
  const phase = env.phase || 'Creating'
  const failed = phase === 'Failed'
  return (
    <EmptyState
      icon={failed ? CircleAlert : Hourglass}
      title={`Environment ${env.name} is not ready`}
      body={env.message ? `${phase}: ${env.message}` : `${phase}.`}
      className={className}
    />
  )
}
