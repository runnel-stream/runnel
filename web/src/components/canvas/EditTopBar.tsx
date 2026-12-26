import { CircleCheck, Copy, Download, Ellipsis, LayoutGrid, Loader2, Play, Plus, Redo2, RotateCw, Settings2, Trash2, TriangleAlert, Undo2 } from 'lucide-react'
import { useId, type ReactNode } from 'react'
import type { SaveState } from '../../lib/editor'
import { Button } from '../ui/button'
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuSeparator, DropdownMenuTrigger } from '../ui/dropdown-menu'
import { CanvasTopBar } from './CanvasFrame'

interface EditTopBarProps {
  project: string
  env: string
  pipeline: string
  // Back to the hub; the page saves first.
  onBack: () => void
  save: SaveState
  // The pipeline is stored and the document differs from it: an empty
  // document then leaves the stored nodes as they are.
  exists?: boolean
  onRetry: () => void
  onAdd: () => void
  onAutoLayout: () => void
  canUndo: boolean
  canRedo: boolean
  onUndo: () => void
  onRedo: () => void
  // Why Run cannot start now; undefined when it can.
  runBlocked?: string
  onRun: () => void
  // The menu of the other actions.
  more?: ReactNode
}

// EditTopBar is the top bar of the canvas in edit mode: back, where this
// is, the editing tools, how the last change was saved, and Run.
export function EditTopBar(p: EditTopBarProps) {
  const runWhy = useId()
  return (
    <CanvasTopBar project={p.project} env={p.env} pipeline={p.pipeline} back="pipelines" onBack={p.onBack}>
      <div className="flex items-center gap-1">
        <Button variant="outline" size="sm" onClick={p.onAdd}>
          <Plus />
          Add node
        </Button>
        <Button variant="ghost" size="sm" onClick={p.onAutoLayout}>
          <LayoutGrid />
          Auto layout
        </Button>
        <span aria-hidden className="mx-1 h-5 w-px bg-border" />
        <Button variant="ghost" size="icon" aria-label="Undo" title="Undo (Cmd/Ctrl+Z)" disabled={!p.canUndo} onClick={p.onUndo}>
          <Undo2 />
        </Button>
        <Button variant="ghost" size="icon" aria-label="Redo" title="Redo (Cmd/Ctrl+Shift+Z)" disabled={!p.canRedo} onClick={p.onRedo}>
          <Redo2 />
        </Button>
      </div>
      <SaveStatus save={p.save} exists={!!p.exists} onRetry={p.onRetry} />
      {p.more}
      <span title={p.runBlocked} className="inline-flex">
        <Button size="sm" onClick={p.onRun} disabled={p.runBlocked !== undefined} aria-describedby={p.runBlocked !== undefined ? runWhy : undefined}>
          <Play />
          Run
        </Button>
        {p.runBlocked !== undefined && (
          <span id={runWhy} className="sr-only">
            {p.runBlocked}
          </span>
        )}
      </span>
    </CanvasTopBar>
  )
}

// SaveStatus says where the newest change is: being saved, applied, judged
// invalid by the operator, failed with the server's message, or stopped
// because the pipeline keeps changing elsewhere.
function SaveStatus({ save, exists, onRetry }: { save: SaveState; exists: boolean; onRetry: () => void }) {
  let body: ReactNode = null
  switch (save.kind) {
    case 'pending':
    case 'saving':
      body = (
        <>
          <Loader2 aria-hidden className="h-3.5 w-3.5 animate-spin" />
          <span>Saving…</span>
        </>
      )
      break
    case 'applied':
      body = (
        <span className="inline-flex items-center gap-1.5 text-emerald-700 dark:text-emerald-400">
          <CircleCheck aria-hidden className="h-3.5 w-3.5" />
          Applied
        </span>
      )
      break
    case 'empty':
      body = <span>{exists ? 'Not saved: a pipeline needs at least one node. The stored pipeline keeps its nodes.' : 'Add a node to save.'}</span>
      break
    case 'invalid':
      body = (
        <span title={save.message} className="inline-flex min-w-0 items-center gap-1.5 text-destructive">
          <TriangleAlert aria-hidden className="h-3.5 w-3.5 shrink-0" />
          <span className="truncate">{save.message}</span>
        </span>
      )
      break
    case 'error':
    case 'conflict':
      body = (
        <>
          <span title={save.message} className="inline-flex min-w-0 items-center gap-1.5 text-destructive">
            <TriangleAlert aria-hidden className="h-3.5 w-3.5 shrink-0" />
            <span className="truncate">{save.message}</span>
          </span>
          <Button variant="outline" size="sm" className="h-7 shrink-0" onClick={onRetry}>
            <RotateCw />
            Retry
          </Button>
        </>
      )
      break
  }
  return (
    <div role="status" aria-label="Save status" className="flex min-w-0 max-w-[36rem] items-center gap-1.5 text-xs text-muted-foreground">
      {body}
    </div>
  )
}

interface PipelineMoreMenuProps {
  onSettings: () => void
  onCopy: () => void
  // Why the pipeline cannot be copied now; undefined when it can.
  copyBlocked?: string
  onDownload: () => void
  // Why the pipeline cannot be downloaded now; undefined when it can.
  downloadBlocked?: string
  onDelete: () => void
  // Why the pipeline cannot be deleted now; undefined when it can.
  deleteBlocked?: string
}

// PipelineMoreMenu is the top bar's menu of what concerns the whole
// pipeline: its settings, a copy in another environment, its YAML, and
// deleting it.
export function PipelineMoreMenu({ onSettings, onCopy, copyBlocked, onDownload, downloadBlocked, onDelete, deleteBlocked }: PipelineMoreMenuProps) {
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button variant="ghost" size="icon" aria-label="More actions" title="More actions">
          <Ellipsis />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="w-64">
        <DropdownMenuItem onSelect={onSettings}>
          <Settings2 />
          Pipeline settings
        </DropdownMenuItem>
        <DropdownMenuItem onSelect={onCopy} disabled={copyBlocked !== undefined} className="items-start">
          <Copy className="mt-0.5" />
          <span className="grid gap-0.5">
            <span>Copy to environment…</span>
            {copyBlocked && <span className="text-[11px] leading-snug text-muted-foreground">{copyBlocked}</span>}
          </span>
        </DropdownMenuItem>
        <DropdownMenuItem onSelect={onDownload} disabled={downloadBlocked !== undefined} className="items-start">
          <Download className="mt-0.5" />
          <span className="grid gap-0.5">
            <span>Download as YAML</span>
            {downloadBlocked && <span className="text-[11px] leading-snug text-muted-foreground">{downloadBlocked}</span>}
          </span>
        </DropdownMenuItem>
        <DropdownMenuSeparator />
        <DropdownMenuItem onSelect={onDelete} disabled={deleteBlocked !== undefined} className="items-start text-destructive focus:text-destructive">
          <Trash2 className="mt-0.5" />
          <span className="grid gap-0.5">
            <span>Delete pipeline</span>
            {deleteBlocked && <span className="text-[11px] leading-snug text-muted-foreground">{deleteBlocked}</span>}
          </span>
        </DropdownMenuItem>
      </DropdownMenuContent>
    </DropdownMenu>
  )
}
