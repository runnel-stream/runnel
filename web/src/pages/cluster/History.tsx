import { ChevronRight, DatabaseZap, Loader2, Play, RotateCw, Square } from 'lucide-react'
import { useEffect, useRef, useState } from 'react'
import { ResultTable } from '../../components/cluster/ResultTable'
import { SqlEditor, type SqlEditorHandle } from '../../components/cluster/SqlEditor'
import { EmptyState } from '../../components/common/EmptyState'
import { Button } from '../../components/ui/button'
import { cn } from '../../components/ui/cn'
import { ApiError } from '../../lib/api'
import { useHistoryQuery } from '../../lib/queries'
import { groupSchema, schemaSQL, type SchemaView } from '../../lib/sqlResult'

const notConfigured = 'this console has no run history configured'

function isNotConfigured(e: unknown): boolean {
  return e instanceof ApiError && e.status === 503 && e.message === notConfigured
}

function message(e: unknown): string {
  return e instanceof Error ? e.message : String(e)
}

// History runs read-only SQL over the run history, with the views and
// their columns beside the editor. The views are learnt from the query
// route itself. Every cell and error is shown as text.
export function History() {
  const schema = useHistoryQuery()
  const run = useHistoryQuery()
  const [sql, setSql] = useState('')
  // A number per run, so that a new result opens on its first page.
  const [runId, setRunId] = useState(0)
  const editor = useRef<SqlEditorHandle>(null)
  const abort = useRef<AbortController | null>(null)
  const lastSql = useRef('')

  const loadSchema = schema.mutate
  useEffect(() => {
    loadSchema({ sql: schemaSQL })
  }, [loadSchema])
  // A query left running when the tab goes is stopped.
  useEffect(() => () => abort.current?.abort(), [])

  const start = (text: string) => {
    if (!text.trim()) return
    abort.current?.abort()
    const c = new AbortController()
    abort.current = c
    lastSql.current = text
    setRunId((n) => n + 1)
    run.mutate({ sql: text, signal: c.signal })
  }
  const cancel = () => {
    abort.current?.abort()
    abort.current = null
    run.reset()
  }
  const pickView = (view: string) => {
    if (!sql.trim()) setSql(`SELECT * FROM ${view} LIMIT 100`)
    else editor.current?.insert(view)
  }

  if (isNotConfigured(schema.error) || isNotConfigured(run.error)) {
    return <EmptyState icon={DatabaseZap} title="Run history is not configured for this install." />
  }

  return (
    <div className="flex gap-4">
      <section aria-labelledby="history-views" className="w-64 shrink-0 space-y-2">
        <h2 id="history-views" className="text-sm font-medium">
          Views
        </h2>
        <ViewList
          views={schema.data && groupSchema(schema.data)}
          error={schema.error}
          onRetry={() => loadSchema({ sql: schemaSQL })}
          onPick={pickView}
        />
      </section>
      <div className="min-w-0 flex-1 space-y-3">
        <SqlEditor ref={editor} label="SQL" value={sql} onChange={setSql} onRun={() => start(sql)} />
        <div className="flex items-center gap-3">
          <Button size="sm" aria-busy={run.isPending || undefined} disabled={run.isPending || !sql.trim()} onClick={() => start(sql)}>
            {run.isPending ? <Loader2 aria-hidden className="animate-spin" /> : <Play />}
            Run
          </Button>
          {run.isPending && (
            <Button size="sm" variant="outline" onClick={cancel}>
              <Square />
              Cancel
            </Button>
          )}
          <span className="text-xs text-muted-foreground">Read-only: one SELECT per query, 10 s, 10,000 rows.</span>
        </div>
        {run.isError && <RunError error={run.error} onRunAgain={() => start(lastSql.current)} />}
        {run.isSuccess && <ResultTable key={runId} result={run.data} />}
      </div>
    </div>
  )
}

// RunError shows why a query failed: the server's text as it is. A
// refusal (400) is the query's fault; anything else may pass on a second
// try.
function RunError({ error, onRunAgain }: { error: unknown; onRunAgain(): void }) {
  const refused = error instanceof ApiError && error.status === 400
  return (
    <div role="alert" className="space-y-2 rounded-md border border-destructive/40 bg-destructive/5 px-3 py-2">
      <p className="whitespace-pre-wrap break-words font-mono text-xs text-destructive">{message(error)}</p>
      {!refused && (
        <Button size="sm" variant="outline" onClick={onRunAgain}>
          <RotateCw />
          Run again
        </Button>
      )}
    </div>
  )
}

function ViewList({ views, error, onRetry, onPick }: { views?: SchemaView[]; error: unknown; onRetry(): void; onPick(view: string): void }) {
  const [open, setOpen] = useState<Record<string, boolean>>({})
  if (error) {
    return (
      <div role="alert" className="space-y-2 rounded-md border border-destructive/30 bg-destructive/5 p-2">
        <p className="whitespace-pre-wrap break-words text-xs text-muted-foreground">{message(error)}</p>
        <Button size="sm" variant="outline" onClick={onRetry}>
          <RotateCw />
          Retry
        </Button>
      </div>
    )
  }
  if (!views) {
    return (
      <p role="status" className="flex items-center gap-2 text-xs text-muted-foreground">
        <Loader2 aria-hidden className="h-3.5 w-3.5 animate-spin" />
        Loading views…
      </p>
    )
  }
  return (
    <ul className="max-h-[32rem] space-y-1 overflow-auto rounded-lg border bg-card p-2">
      {views.map((v) => {
        const shown = !!open[v.view]
        return (
          <li key={v.view}>
            <div className="flex items-center gap-1">
              <button
                type="button"
                aria-label={`Columns of ${v.view}`}
                aria-expanded={shown}
                onClick={() => setOpen({ ...open, [v.view]: !shown })}
                className="rounded p-0.5 text-muted-foreground hover:bg-accent"
              >
                <ChevronRight aria-hidden className={cn('h-3.5 w-3.5 transition-transform', shown && 'rotate-90')} />
              </button>
              <button type="button" onClick={() => onPick(v.view)} className="rounded px-1 font-mono text-xs font-medium hover:bg-accent">
                {v.view}
              </button>
            </div>
            {shown && (
              <ul className="ml-6 space-y-0.5 py-1">
                {v.columns.map((c) => (
                  <li key={c.name} className="font-mono text-[11px] text-muted-foreground">
                    {`${c.name} ${c.type}`}
                  </li>
                ))}
              </ul>
            )}
          </li>
        )
      })}
    </ul>
  )
}
