import { ArrowLeft } from 'lucide-react'
import type { ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { Button } from '../ui/button'
import { Resizable } from '../ui/resizable'

const seg = encodeURIComponent

// hubPath is the environment hub on one of its tabs.
export function hubPath(project: string, env: string, tab: string) {
  return `/projects/${seg(project)}/${seg(env)}?tab=${tab}`
}

interface CanvasFrameProps {
  header: ReactNode
  // The canvas area.
  children: ReactNode
  // The right panel (node details); none when nothing is selected.
  right?: ReactNode
  // The bottom panel.
  bottom?: ReactNode
}

// CanvasFrame lays out a canvas screen: the top bar; the canvas, with the
// bottom panel under it; the right panel beside both. The panels are
// resizable and keep their size.
export function CanvasFrame({ header, children, right, bottom }: CanvasFrameProps) {
  return (
    <div className="flex h-screen flex-col bg-background">
      {header}
      <div className="flex min-h-0 flex-1">
        <div className="flex min-w-0 flex-1 flex-col">
          <div className="relative min-h-0 flex-1">{children}</div>
          {bottom && (
            <Resizable side="bottom" defaultSize={200} minSize={96} maxSize={520} storageKey="runnel.canvas.bottom" className="border-t bg-card">
              {bottom}
            </Resizable>
          )}
        </div>
        {right && (
          <Resizable side="right" defaultSize={380} minSize={300} maxSize={720} storageKey="runnel.canvas.right" className="border-l bg-card">
            {right}
          </Resizable>
        )}
      </div>
    </div>
  )
}

interface CanvasTopBarProps {
  project: string
  env: string
  pipeline: string
  // The hub tab the back button returns to.
  back: 'pipelines' | 'runs'
  // Shown after the pipeline's name (a run's id).
  detail?: string
  // Called instead of following the back link (to save first); it
  // navigates itself.
  onBack?: () => void
  // The bar's right side: state and actions.
  children?: ReactNode
}

// CanvasTopBar is a canvas screen's top bar: back to the hub, where this
// is, and the screen's own state and actions on the right.
export function CanvasTopBar({ project, env, pipeline, back, detail, onBack, children }: CanvasTopBarProps) {
  const label = back === 'runs' ? 'Back to runs' : 'Back to pipelines'
  return (
    <header className="flex h-12 shrink-0 items-center gap-3 border-b bg-card px-3">
      {onBack ? (
        <Button variant="ghost" size="icon" aria-label={label} onClick={onBack}>
          <ArrowLeft />
        </Button>
      ) : (
        <Button asChild variant="ghost" size="icon" aria-label={label}>
          <Link to={hubPath(project, env, back)}>
            <ArrowLeft />
          </Link>
        </Button>
      )}
      <nav aria-label="Breadcrumb" className="flex min-w-0 items-center gap-1.5 text-sm">
        <span className="text-muted-foreground">{project}</span>
        <span className="text-muted-foreground/60">/</span>
        <span className="text-muted-foreground">{env}</span>
        <span className="text-muted-foreground/60">/</span>
        <h1 className="truncate font-semibold">{pipeline}</h1>
        {detail && <span className="ml-2 truncate rounded-md bg-muted px-1.5 py-0.5 font-mono text-xs text-muted-foreground">{detail}</span>}
      </nav>
      <div className="ml-auto flex min-w-0 items-center gap-3">{children}</div>
    </header>
  )
}
