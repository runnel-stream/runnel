import { Navigate, Route, Routes, useLocation } from 'react-router-dom'
import { PageErrorBoundary } from './components/common/PageErrorBoundary'
import { EventsRoot, Shell } from './components/shell/Shell'
import { ToastProvider } from './components/ui/toast'
import { TooltipProvider } from './components/ui/tooltip'
import { Cluster } from './pages/Cluster'
import { Dashboard } from './pages/Dashboard'
import { NotFound } from './pages/NotFound'
import { PipelineCanvas, RunRedirect } from './pages/PipelineCanvas'
import { Projects } from './pages/Projects'
import { Hub, ProjectIndex } from './pages/project/Hub'

// The console's routes (the part after #). The canvas routes draw full
// screen, without the shell. A page that throws while drawing is replaced
// by what went wrong until the route changes.
export function App() {
  const { pathname, search } = useLocation()
  return (
    <TooltipProvider>
      <ToastProvider>
        <PageErrorBoundary resetKey={pathname + search}>
          <Routes>
            <Route element={<EventsRoot />}>
              <Route element={<Shell />}>
                <Route index element={<Dashboard />} />
                <Route path="projects" element={<Projects />} />
                <Route path="projects/:project" element={<ProjectIndex />} />
                <Route path="projects/:project/:env" element={<Hub />} />
                <Route path="cluster" element={<Navigate to="/cluster/credentials" replace />} />
                <Route path="cluster/:tab" element={<Cluster />} />
                <Route path="*" element={<NotFound />} />
              </Route>
              <Route path="projects/:project/:env/pipelines/:pipeline" element={<PipelineCanvas />} />
              <Route path="projects/:project/:env/pipelines/:pipeline/runs/:run" element={<PipelineCanvas />} />
              <Route path="projects/:project/:env/runs/:run" element={<RunRedirect />} />
            </Route>
          </Routes>
        </PageErrorBoundary>
      </ToastProvider>
    </TooltipProvider>
  )
}
