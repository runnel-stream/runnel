import type { ComponentType } from 'react'
import { Navigate, useNavigate, useParams } from 'react-router-dom'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../components/ui/tabs'
import { Credentials } from './cluster/Credentials'
import { History } from './cluster/History'
import { NodeClasses } from './cluster/NodeClasses'
import { Prices } from './cluster/Prices'
import { Registries } from './cluster/Registries'
import { Rills } from './cluster/Rills'

export const clusterTabs = [
  { value: 'credentials', label: 'Credentials' },
  { value: 'node-classes', label: 'Node classes' },
  { value: 'prices', label: 'Prices' },
  { value: 'rills', label: 'Rills' },
  { value: 'registries', label: 'Registries' },
  { value: 'history', label: 'History' },
] as const

type ClusterTab = (typeof clusterTabs)[number]['value']

// The page of each tab.
const tabPages: Record<ClusterTab, ComponentType> = {
  credentials: Credentials,
  'node-classes': NodeClasses,
  prices: Prices,
  rills: Rills,
  registries: Registries,
  history: History,
}

// Cluster: the install's settings, one tab each.
export function Cluster() {
  const { tab } = useParams()
  const navigate = useNavigate()
  if (!clusterTabs.some((t) => t.value === tab)) return <Navigate to={`/cluster/${clusterTabs[0].value}`} replace />

  return (
    <div className="space-y-5">
      <div className="space-y-1">
        <h1 className="text-2xl font-semibold tracking-tight">Cluster</h1>
        <p className="text-sm text-muted-foreground">Settings shared by every project of this install.</p>
      </div>
      <Tabs value={tab} onValueChange={(v) => navigate(`/cluster/${v}`)}>
        <TabsList aria-label="Cluster sections">
          {clusterTabs.map((t) => (
            <TabsTrigger key={t.value} value={t.value}>
              {t.label}
            </TabsTrigger>
          ))}
        </TabsList>
        {clusterTabs.map((t) => {
          const Page = tabPages[t.value]
          return (
            <TabsContent key={t.value} value={t.value}>
              <Page />
            </TabsContent>
          )
        })}
      </Tabs>
    </div>
  )
}
