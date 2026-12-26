import { Outlet, useMatch, useOutletContext } from 'react-router-dom'
import { useProjectEvents, type StreamState } from '../../lib/events'
import { ProjectsSidebar } from './ProjectsSidebar'
import { Sidebar } from './Sidebar'

// EventsRoot sits above every route, the shell's and the canvas's, and
// keeps the one event stream open: the current project's, or the
// project list's when no project is shown.
export function EventsRoot() {
  const project = useMatch('/projects/:project/*')?.params.project
  const { state } = useProjectEvents(project)
  return <Outlet context={state} />
}

// Shell is the frame of every page but the canvas: the main sidebar, the
// projects sidebar on project routes, and the page.
export function Shell() {
  const streamState = useOutletContext<StreamState>()
  const onProjects = !!useMatch('/projects/*')
  return (
    <div className="flex h-screen overflow-hidden">
      <Sidebar streamState={streamState} />
      {onProjects && <ProjectsSidebar />}
      <main className="min-w-0 flex-1 overflow-y-auto">
        <div className="mx-auto max-w-[1600px] px-8 py-6">
          <Outlet />
        </div>
      </main>
    </div>
  )
}
