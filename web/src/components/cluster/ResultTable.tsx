import { ChevronLeft, ChevronRight, TriangleAlert } from 'lucide-react'
import { useState } from 'react'
import { cellText, pageSize } from '../../lib/sqlResult'
import type { QueryResult } from '../../lib/types'
import { JsonView } from '../common/JsonView'
import { Button } from '../ui/button'
import { cn } from '../ui/cn'
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from '../ui/dialog'

// A text longer than this, or on more than one line, is cut in its cell
// and opens whole in a dialog.
const cellMax = 80

// cut is the start of a long text, enough to fill a cell's line: the rest
// is not put in the page, however long the value.
const cut = (s: string) => (s.length > 200 ? s.slice(0, 200) : s)

// jsonText says whether a text is a JSON object or list (the history's
// JSON columns come as text), to show it pretty-printed.
function jsonText(s: string): boolean {
  const t = s.trimStart()
  if (!t.startsWith('{') && !t.startsWith('[')) return false
  try {
    JSON.parse(s)
    return true
  } catch {
    return false
  }
}

interface Opened {
  column: string
  value: unknown
}

// ResultTable shows a query's result pageSize rows at a time, every value
// as text: null apart from an empty string, numbers to the right, long
// values cut to one line and opened whole on a click.
export function ResultTable({ result }: { result: QueryResult }) {
  const [page, setPage] = useState(0)
  const [opened, setOpened] = useState<Opened | null>(null)
  const n = result.rows.length
  const pages = Math.max(1, Math.ceil(n / pageSize))
  const first = page * pageSize
  const shown = result.rows.slice(first, first + pageSize)

  return (
    <div className="space-y-2">
      {result.truncated && (
        <div role="status" className="flex items-center gap-2 rounded-md border border-amber-500/40 bg-amber-500/10 px-3 py-2 text-xs">
          <TriangleAlert aria-hidden className="h-4 w-4 shrink-0 text-amber-600" />
          The result was cut: more rows matched than can be shown. Narrow the query.
        </div>
      )}
      <div className="flex items-center justify-between gap-3 text-xs text-muted-foreground">
        <span>{n === 1 ? '1 row' : `${n} rows`}</span>
        {n > 0 && (
          <div className="flex items-center gap-2">
            <span>
              rows {first + 1}–{first + shown.length} of {n}
            </span>
            <Button variant="outline" size="sm" disabled={page === 0} onClick={() => setPage(page - 1)}>
              <ChevronLeft />
              Previous
            </Button>
            <Button variant="outline" size="sm" disabled={page >= pages - 1} onClick={() => setPage(page + 1)}>
              Next
              <ChevronRight />
            </Button>
          </div>
        )}
      </div>
      {n === 0 && result.columns.length === 0 ? null : (
        <div className="max-h-[32rem] overflow-auto rounded-lg border bg-card">
          <table className="w-full text-xs">
            <thead className="sticky top-0 z-10 bg-muted">
              <tr className="border-b">
                {result.columns.map((c, i) => (
                  <th key={i} scope="col" className="whitespace-nowrap px-3 py-2 text-left align-bottom font-medium">
                    <span className="font-mono">{c.name}</span> <span className="font-mono text-[10px] font-normal text-muted-foreground">{c.type}</span>
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {shown.map((row, r) => (
                <tr key={first + r} className="border-b last:border-0 hover:bg-muted/40">
                  {result.columns.map((c, i) => (
                    <Cell key={i} column={c.name} value={row[i]} onOpen={setOpened} />
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {n === 0 && <p className="py-6 text-center text-sm text-muted-foreground">No rows.</p>}
      <Dialog open={opened !== null} onOpenChange={(o) => !o && setOpened(null)}>
        <DialogContent className="max-w-3xl">
          {opened && (
            <>
              <DialogHeader>
                <DialogTitle className="font-mono">{opened.column}</DialogTitle>
                <DialogDescription className="sr-only">The full value of a cell.</DialogDescription>
              </DialogHeader>
              <FullValue value={opened.value} column={opened.column} />
            </>
          )}
        </DialogContent>
      </Dialog>
    </div>
  )
}

function Cell({ column, value, onOpen }: { column: string; value: unknown; onOpen(o: Opened): void }) {
  const { text, kind } = cellText(value)
  const base = 'px-3 py-1.5 align-top'
  if (kind === 'null') {
    return (
      <td className={base}>
        <span className="italic text-muted-foreground">null</span>
      </td>
    )
  }
  if (kind === 'number') return <td className={cn(base, 'text-right font-mono tabular-nums')}>{text}</td>
  if (kind === 'json' || text.length > cellMax || text.includes('\n')) {
    return (
      <td className={base}>
        <button
          type="button"
          aria-label={`Show the full value of ${column}`}
          title="Click to open"
          onClick={() => onOpen({ column, value })}
          className="block max-w-[28rem] truncate text-left font-mono hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        >
          {cut(text)}
        </button>
      </td>
    )
  }
  return <td className={cn(base, 'whitespace-nowrap font-mono')}>{text}</td>
}

// FullValue shows a cell's whole value: JSON pretty-printed, any other
// text as it is, wrapped.
function FullValue({ value, column }: { value: unknown; column: string }) {
  const { text, kind } = cellText(value)
  if (kind === 'json' || jsonText(text)) return <JsonView value={value} label={`Value of ${column}`} />
  return <pre className="max-h-[60vh] overflow-auto whitespace-pre-wrap break-words rounded-md border bg-muted/30 p-3 font-mono text-xs">{text}</pre>
}
