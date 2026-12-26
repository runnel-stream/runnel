import { useVirtualizer, type Virtualizer } from '@tanstack/react-virtual'
import { ArrowDown, Download, Inbox, PackageX, X } from 'lucide-react'
import { useEffect, useLayoutEffect, useMemo, useRef, useState, useSyncExternalStore, type KeyboardEvent, type TouchEvent } from 'react'
import { apiUrl } from '../../lib/api'
import { formatBytes } from '../../lib/format'
import { isLive } from '../../lib/phase'
import { runPath, seg } from '../../lib/queries'
import { nodePorts, runNode } from '../../lib/runNode'
import { pageBytes, type StreamLine } from '../../lib/streamLines'
import { useStreamWindow, type StreamWindow } from '../../lib/streamWindow'
import type { RunDetail } from '../../lib/types'
import { EmptyState } from '../common/EmptyState'
import { ErrorState } from '../common/ErrorState'
import { JsonView } from '../common/JsonView'
import { Loading } from '../common/Loading'
import { Button } from '../ui/button'
import { cn } from '../ui/cn'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select'
import { CutText } from './LogsTab'

// How many of the first lines decide between a table and text; the most
// columns a table shows; the longest cell text, and the start of a cut
// line shown, before it is cut.
export const layoutLines = 100
export const maxColumns = 30
export const maxCellChars = 200

// How near an edge of the rows (in pixels) a scroll reads the next page;
// how near the bottom counts as at the bottom.
const edgePx = 200
const bottomPx = 24

interface OutputTabProps {
  project: string
  env: string
  record: RunDetail
  nodeId: string
}

// OutputTab shows one of the node's output streams whole: a window of its
// lines, read a page at a time as it is scrolled, followed while the run
// may write. Lines that are all JSON objects make a table, anything else
// text lines.
export function OutputTab({ project, env, record, nodeId }: OutputTabProps) {
  const ports = nodePorts(runNode(record, nodeId))
  const [picked, setPicked] = useState<string | undefined>(undefined)
  const port = picked !== undefined && ports.includes(picked) ? picked : ports[0]

  if (port === undefined) {
    return <EmptyState icon={Inbox} title="This node has no output ports" body="It writes no stream to sample." className="m-3" />
  }
  // Another port starts over: its window, its table or text, its record.
  return <PortStream key={port} project={project} env={env} record={record} nodeId={nodeId} port={port} ports={ports} onPort={setPicked} />
}

type Row = Record<string, unknown>

type Layout = { kind: 'text' } | { kind: 'table'; columns: string[]; more: number }

// Where the rows open after a jump: at the top, or at the bottom (the end).
type Land = 'top' | 'bottom'

// A jump asked of the window: to its first offset, its end, or an offset.
type Jump = 'start' | 'end' | number

interface PortStreamProps extends OutputTabProps {
  port: string
  ports: string[]
  onPort: (p: string) => void
}

function PortStream({ project, env, record, nodeId, port, ports, onPort }: PortStreamProps) {
  const live = isLive(record.phase)
  const visible = useDocumentVisible()
  const w = useStreamWindow({ project, env, run: record.uid, node: nodeId, port }, { live, visible })
  const atomic = runNode(record, nodeId).resolved?.mode === 'atomic'
  const canFollow = live && !w.sealed
  const [land, setLand] = useState<Land>('top')
  const [open, setOpen] = useState<{ offset: number; row: Row } | null>(null)

  // The table or text is decided once, from the first lines shown.
  const [layout, setLayout] = useState<Layout | null>(null)
  let decided = layout
  if (decided === null && w.lines.length > 0) {
    decided = layoutOf(w.lines)
    setLayout(decided)
  }

  const jump = (to: Jump) => {
    if (to === 'end' || (typeof to === 'number' && to >= w.released)) {
      setLand('bottom')
      w.jumpToEnd()
      return
    }
    w.setFollowing(false)
    setLand('top')
    w.jumpTo(to === 'start' ? w.first : to)
  }

  // A retry reads the window again where it was: at the top, unless
  // following.
  const retry = () => {
    if (!w.following) setLand('top')
    w.retry()
  }

  const download = apiUrl(`${runPath(project, env, record.uid)}/streams/${seg(nodeId)}/${seg(port)}/download`)
  const empty = w.lines.length === 0
  // Nothing readable: no bytes past the first, or none but an unfinished
  // line in a window that is at both ends.
  const nothing = empty && w.status === 'ready' && (w.released === w.first || (w.atStart && w.atEnd))

  return (
    <div className="flex h-full min-h-0 flex-col">
      <div className="flex shrink-0 items-center gap-2 border-b px-3 py-1.5">
        <Select value={port} onValueChange={onPort}>
          <SelectTrigger aria-label="Port" className="h-7 w-auto min-w-[7rem] font-mono text-xs">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {ports.map((p) => (
              <SelectItem key={p} value={p} className="font-mono text-xs">
                {p}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        {canFollow && (
          <button
            type="button"
            aria-pressed={w.following}
            onClick={() => w.setFollowing(!w.following)}
            className={cn(
              'rounded-md border px-2 py-0.5 text-xs',
              w.following ? 'bg-secondary font-medium text-foreground' : 'text-muted-foreground hover:text-foreground',
            )}
          >
            Follow
          </button>
        )}
        <Button asChild variant="ghost" size="icon" className="ml-auto h-7 w-7">
          <a href={download} download aria-label="Download">
            <Download />
          </a>
        </Button>
      </div>
      <div className="min-h-0 flex-1">
        {w.status === 'gone' ? (
          <EmptyState
            icon={PackageX}
            title="This stream is gone"
            body="A run’s streams are kept for a while after it ends; this one has been removed, or was never written."
            className="m-3"
          />
        ) : w.status === 'error' ? (
          <ErrorState title="The stream cannot be read" error={w.error} onRetry={retry} className="m-3" />
        ) : empty && w.status === 'loading' ? (
          <Loading label="Reading the stream…" className="h-full" />
        ) : nothing && atomic && live && w.released === w.first ? (
          <EmptyState icon={Inbox} title="No records yet" body="This port releases its data when the node finishes." className="m-3" />
        ) : nothing ? (
          <EmptyState icon={Inbox} title="No records" body={w.gap ? undefined : 'Nothing has been written to this port.'} className="m-3" />
        ) : (
          <Rows
            w={w}
            layout={decided ?? { kind: 'text' }}
            land={land}
            canFollow={canFollow}
            open={open?.offset ?? null}
            onOpen={setOpen}
            onJump={jump}
          />
        )}
      </div>
      {decided?.kind === 'table' && decided.more > 0 && (
        <p className="shrink-0 border-t px-3 py-1 text-xs text-muted-foreground">{`${decided.more} more ${decided.more === 1 ? 'column is' : 'columns are'} not shown; open a record to see it whole.`}</p>
      )}
      {open && (
        <div className="flex max-h-[50%] min-h-[8rem] shrink-0 flex-col border-t">
          <div className="flex shrink-0 items-center px-3 py-1 text-xs font-medium">
            {`Record at byte ${open.offset}`}
            <Button variant="ghost" size="icon" className="ml-auto h-6 w-6" aria-label="Close record" onClick={() => setOpen(null)}>
              <X />
            </Button>
          </div>
          <div className="min-h-0 flex-1 overflow-auto px-3 pb-2">
            <JsonView value={open.row} label={`Record at byte ${open.offset}`} minHeight="6rem" />
          </div>
        </div>
      )}
      <PositionBar w={w} onJump={jump} />
    </div>
  )
}

// useDocumentVisible says whether the page is on screen.
function useDocumentVisible(): boolean {
  return useSyncExternalStore(subscribeVisibility, () => document.visibilityState !== 'hidden')
}

function subscribeVisibility(fn: () => void) {
  document.addEventListener('visibilitychange', fn)
  return () => document.removeEventListener('visibilitychange', fn)
}

// asRow is a line parsed as a JSON object; null when it is not one.
function asRow(text: string): Row | null {
  let v: unknown
  try {
    v = JSON.parse(text)
  } catch {
    return null
  }
  if (v === null || typeof v !== 'object' || Array.isArray(v)) return null
  return v as Row
}

// rows caches each line's parse: a line keeps its object as the window
// moves, so it is parsed once.
const rows = new WeakMap<StreamLine, Row | null>()

function rowOf(l: StreamLine): Row | null {
  if (l.cut) return null
  let r = rows.get(l)
  if (r === undefined) {
    r = asRow(l.text)
    rows.set(l, r)
  }
  return r
}

// layoutOf is a table when each of the first layoutLines lines is a JSON
// object (its columns the union of their keys, at most maxColumns), else
// text.
function layoutOf(lines: StreamLine[]): Layout {
  const all: string[] = []
  const seen = new Set<string>()
  for (const l of lines.slice(0, layoutLines)) {
    const r = rowOf(l)
    if (!r) return { kind: 'text' }
    for (const k of Object.keys(r)) {
      if (!seen.has(k)) {
        seen.add(k)
        all.push(k)
      }
    }
  }
  return { kind: 'table', columns: all.slice(0, maxColumns), more: Math.max(0, all.length - maxColumns) }
}

// cellText is a value as a cell shows it: a string as it is, anything
// else as JSON; cut at maxCellChars.
function cellText(v: unknown): string {
  if (v === undefined) return ''
  const s = typeof v === 'string' ? v : JSON.stringify(v)
  return s.length > maxCellChars ? `${s.slice(0, maxCellChars)}…` : s
}

// An item of the rows: a line, a note above the first line, the divider
// where bytes after a kept head were trimmed, or the end of the stream.
type Item =
  | { kind: 'line'; key: string; line: StreamLine }
  | { kind: 'trimmed'; key: string }
  | { kind: 'head'; key: string }
  | { kind: 'divider'; key: string; bytes: number }
  | { kind: 'end'; key: string }

function itemsOf(w: Pick<StreamWindow, 'lines' | 'gap' | 'gapIndex' | 'atStart' | 'atEnd' | 'sealed'>): Item[] {
  const out: Item[] = []
  const g = w.gap
  if (g?.kind === 'trimmed-start' && w.atStart) out.push({ kind: 'trimmed', key: 'trimmed' })
  if (g?.kind === 'trimmed-middle' && g.from === undefined && w.gapIndex === 0) out.push({ kind: 'head', key: 'head' })
  const cut = g?.kind === 'trimmed-middle' && g.from !== undefined && w.gapIndex !== undefined ? { at: w.gapIndex, bytes: g.to - g.from } : undefined
  w.lines.forEach((l, i) => {
    if (i === cut?.at) out.push({ kind: 'divider', key: 'gap', bytes: cut.bytes })
    out.push({ kind: 'line', key: String(l.offset), line: l })
  })
  if (cut && cut.at >= w.lines.length) out.push({ kind: 'divider', key: 'gap', bytes: cut.bytes })
  if (w.sealed && w.atEnd) out.push({ kind: 'end', key: 'end' })
  return out
}

interface RowsProps {
  w: StreamWindow
  layout: Layout
  land: Land
  canFollow: boolean
  open: number | null
  onOpen: (o: { offset: number; row: Row } | null) => void
  onJump: (to: Jump) => void
}

// Rows are the window's lines, virtualised. A user's move toward an edge
// reads the next page there; while following they keep to the bottom, and
// a move up stops following. Otherwise the row at the top of the view
// stays where it is as lines come or go above it.
function Rows({ w, layout, land, canFollow, open, onOpen, onJump }: RowsProps) {
  const box = useRef<HTMLDivElement>(null)
  const { lines, gap, gapIndex, atStart, atEnd, sealed } = w
  const items = useMemo(() => itemsOf({ lines, gap, gapIndex, atStart, atEnd, sealed }), [lines, gap, gapIndex, atStart, atEnd, sealed])
  const index = useMemo(() => new Map(items.map((it, i) => [it.key, i])), [items])
  const table = layout.kind === 'table'
  const virtualizer = useVirtualizer({
    count: items.length,
    getScrollElement: () => box.current,
    estimateSize: () => (table ? 25 : 18),
    getItemKey: (i) => items[i].key,
    overscan: 20,
  })
  // The scroll position last seen; one this code wrote, whose scroll event
  // is not the user's; where the last pin to the bottom left it; the item
  // at the top of the view and how far above the view's top it begins.
  const lastTop = useRef(0)
  const ours = useRef<number | null>(null)
  const pinned = useRef<number | null>(null)
  const anchor = useRef<{ key: string; at: number } | null>(null)
  const landed = useRef(false)
  const [atBottom, setAtBottom] = useState(true)
  // want is the edge the user last moved toward, until the window has
  // grown there (or is at that end); mark is the window when it was asked.
  // Only that edge is read, so a window that fits in the view comes to
  // rest: a view opened at the start reads on one page after, one landed
  // at the end one page before, a followed one neither.
  const want = useRef<'before' | 'after' | null>(w.following ? null : land === 'bottom' ? 'before' : 'after')
  const mark = useRef({ start: w.start, end: w.end })
  // reached says the view came near the wanted edge (or Home or End went
  // there) since it was wanted: the page there is read even when the rows,
  // measured again, have moved the view away from the edge since.
  const reached = useRef(false)
  // input says a user's wheel, key, touch or pointer came since the last
  // scroll event: a scroll moved since then is the user's to keep. Without
  // one, a move is the virtualizer's correction, a clamp or the browser's
  // scroll anchoring, already counted in the rows' positions.
  const input = useRef(false)

  // tryAsk reads a page at the edge wanted once the view has reached it.
  // The window ignores a read asked while another is in flight, so this is
  // asked again on each change of the window; it asks nothing unless the
  // window is ready, nor before the start while following.
  const tryAsk = () => {
    const el = box.current
    const d = want.current
    if (!el || d === null || w.status !== 'ready') return
    if (d === 'before') {
      if (w.atStart || w.start < mark.current.start) {
        want.current = null
        reached.current = false
        return
      }
      if (el.scrollTop < edgePx) reached.current = true
      if (!w.following && reached.current) w.loadBefore()
    } else {
      if (w.atEnd || w.end > mark.current.end) {
        want.current = null
        reached.current = false
        return
      }
      if (el.scrollHeight - el.scrollTop - el.clientHeight < edgePx) reached.current = true
      if (reached.current) w.loadAfter()
    }
  }

  // ask wants the edge d; edge says the move goes all the way there.
  const ask = (d: 'before' | 'after', edge = false) => {
    input.current = true
    if (want.current !== d) reached.current = false
    want.current = d
    mark.current = { start: w.start, end: w.end }
    if (edge) reached.current = true
    tryAsk()
  }

  // A user's move up stops following at once.
  const up = (edge = false) => {
    if (w.following) w.setFollowing(false)
    ask('before', edge)
  }

  // write scrolls the box to top, only when it is not there already: a
  // write cuts short a scroll the browser is making.
  const write = (el: HTMLElement, top: number) => {
    const was = el.scrollTop
    if (Math.abs(top - was) < 1) return
    el.scrollTop = top
    if (Math.abs(el.scrollTop - was) >= 1) ours.current = el.scrollTop
  }

  const onScroll = () => {
    const el = box.current
    if (!el) return
    const top = el.scrollTop
    const mine = ours.current !== null && Math.abs(top - ours.current) < 1
    ours.current = null
    const bottom = el.scrollHeight - top - el.clientHeight < bottomPx
    // A move up that leaves the view at the bottom is the browser's: the
    // box grew taller and its scroll was clamped. Keys, pointers, the wheel
    // and touch catch a user's small moves at once.
    if (!mine && !bottom) {
      // Up from where the last pin left it: the user's, so stop following.
      if (w.following && pinned.current !== null && top < pinned.current - 1) w.setFollowing(false)
      if (top < lastTop.current - 1) ask('before')
      else if (top > lastTop.current + 1) ask('after')
    } else if (!mine && top > lastTop.current + 1) ask('after')
    lastTop.current = top
    anchor.current = anchorOf(virtualizer, top)
    input.current = false
    setAtBottom(bottom)
  }

  // A touch drag at an edge scrolls nothing and fires no scroll event: a
  // finger moving down at the top is a move toward the start, one moving
  // up at the bottom a move toward the end.
  const touchY = useRef<number | null>(null)
  const onTouchMove = (e: TouchEvent<HTMLDivElement>) => {
    input.current = true
    const el = box.current
    const y = e.touches[0]?.clientY
    if (!el || y === undefined) return
    const was = touchY.current
    touchY.current = y
    if (was === null) return
    if (y > was && el.scrollTop <= 0) up(true)
    else if (y < was && el.scrollHeight - el.scrollTop - el.clientHeight < bottomPx) ask('after', true)
  }

  const onKeyDown = (e: KeyboardEvent<HTMLDivElement>) => {
    if (e.key === 'ArrowUp' || e.key === 'PageUp') up()
    else if (e.key === 'Home') up(true)
    else if (e.key === 'ArrowDown' || e.key === 'PageDown') ask('after')
    else if (e.key === 'End') ask('after', true)
  }

  // Pinned to the bottom while following, only when the rows change or
  // following turns on; otherwise, when the rows change, the row at the
  // top of the view is kept in place. Following turned off moves nothing:
  // a user's move up turns it off before the browser scrolls, and the
  // view ends where the browser puts it. A move made since the last scroll
  // event (its event still to come) is kept too, when a user's input came
  // since: otherwise the anchor is put back as it was. Whether the
  // view is at the bottom is learnt again: rows coming below move no
  // scroll and fire no scroll event.
  const total = virtualizer.getTotalSize()
  const laid = useRef({ items, total })
  useLayoutEffect(() => {
    const el = box.current
    if (!el) return
    const changed = laid.current.items !== items || laid.current.total !== total
    laid.current = { items, total }
    if (w.following || (!landed.current && land === 'bottom')) {
      write(el, el.scrollHeight)
      pinned.current = el.scrollTop
    } else {
      pinned.current = null
      const i = changed && anchor.current ? index.get(anchor.current.key) : undefined
      const start = i === undefined ? undefined : virtualizer.measurementsCache[i]?.start
      const moved = input.current ? el.scrollTop - lastTop.current : 0
      if (start !== undefined) write(el, start - anchor.current!.at + moved)
    }
    landed.current = true
    lastTop.current = el.scrollTop
    anchor.current = anchorOf(virtualizer, el.scrollTop)
    setAtBottom(el.scrollHeight - el.scrollTop - el.clientHeight < bottomPx)
  }, [items, w.following, total])

  // On each change of the window: a read it dropped is asked again.
  useEffect(tryAsk, [w])

  // The box itself changing size (the record pane closed, the page made
  // taller, a zoom) pins it to the bottom again while following.
  const following = useRef(w.following)
  useLayoutEffect(() => {
    following.current = w.following
  })
  useEffect(() => {
    const el = box.current
    if (!el || typeof ResizeObserver === 'undefined') return
    const ro = new ResizeObserver(() => {
      if (following.current) {
        write(el, el.scrollHeight)
        pinned.current = lastTop.current = el.scrollTop
      }
      setAtBottom(el.scrollHeight - el.scrollTop - el.clientHeight < bottomPx)
    })
    ro.observe(el)
    return () => ro.disconnect()
  }, [])

  const virtual = virtualizer.getVirtualItems()
  const before = virtual[0]?.start ?? 0
  const after = virtual.length > 0 ? virtualizer.getTotalSize() - virtual[virtual.length - 1].end : 0

  const note = (it: Item) => {
    if (it.kind === 'trimmed') return <span className="italic text-muted-foreground">Earlier data was trimmed</span>
    if (it.kind === 'head') {
      return (
        <span className="italic text-muted-foreground">
          Earlier data was trimmed. The start of the stream is kept.
          <button type="button" onClick={() => onJump('start')} className="ml-2 font-sans not-italic text-primary underline-offset-2 hover:underline">
            Go to start
          </button>
        </span>
      )
    }
    if (it.kind === 'divider') {
      return (
        <span role="separator" className="flex items-center gap-2 text-muted-foreground">
          <span aria-hidden className="h-px flex-1 bg-border" />
          {`${formatBytes(it.bytes)} trimmed`}
          <span aria-hidden className="h-px flex-1 bg-border" />
        </span>
      )
    }
    return <span className="text-muted-foreground">End of stream</span>
  }

  let body
  if (layout.kind === 'table') {
    const span = layout.columns.length
    body = (
      <table className="w-max min-w-full border-collapse font-mono text-xs">
        <thead className="sticky top-0 z-10 bg-muted">
          <tr>
            {layout.columns.map((c) => (
              <th key={c} className="whitespace-nowrap border-b px-2 py-1 text-left font-medium text-muted-foreground">
                {c}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {before > 0 && (
            <tr aria-hidden>
              <td colSpan={span} style={{ height: before, padding: 0 }} />
            </tr>
          )}
          {virtual.map((v) => {
            const it = items[v.index]
            const row = it.kind === 'line' ? rowOf(it.line) : null
            if (it.kind === 'line' && row) {
              const l = it.line
              return (
                <tr
                  key={v.key}
                  ref={virtualizer.measureElement}
                  data-index={v.index}
                  onClick={() => onOpen(open === l.offset ? null : { offset: l.offset, row })}
                  aria-selected={open === l.offset}
                  className={cn('cursor-pointer border-b hover:bg-muted/50', open === l.offset && 'bg-accent/60')}
                >
                  {layout.columns.map((c) => (
                    <td key={c} className="max-w-[24rem] truncate px-2 py-1 align-top">
                      {cellText(row[c])}
                    </td>
                  ))}
                </tr>
              )
            }
            return (
              <tr key={v.key} ref={virtualizer.measureElement} data-index={v.index} className="border-b">
                <td colSpan={span} className="px-2 py-1 align-top">
                  {it.kind === 'line' ? <LineText line={it.line} /> : note(it)}
                </td>
              </tr>
            )
          })}
          {after > 0 && (
            <tr aria-hidden>
              <td colSpan={span} style={{ height: after, padding: 0 }} />
            </tr>
          )}
        </tbody>
      </table>
    )
  } else {
    body = (
      <div className="font-mono text-xs leading-[18px]">
        {before > 0 && <div aria-hidden style={{ height: before }} />}
        {virtual.map((v) => {
          const it = items[v.index]
          return (
            <div key={v.key} ref={virtualizer.measureElement} data-index={v.index} className="px-3 py-px hover:bg-muted/50">
              {it.kind === 'line' ? <LineText line={it.line} /> : note(it)}
            </div>
          )
        })}
        {after > 0 && <div aria-hidden style={{ height: after }} />}
      </div>
    )
  }

  return (
    <div className="relative h-full min-h-0">
      <div
        ref={box}
        role="log"
        aria-label="Records"
        tabIndex={0}
        onScroll={onScroll}
        onKeyDown={onKeyDown}
        onPointerDown={() => {
          input.current = true
          if (w.following) w.setFollowing(false)
        }}
        onTouchStart={(e) => {
          touchY.current = e.touches[0]?.clientY ?? null
        }}
        onTouchMove={onTouchMove}
        onWheel={(e) => {
          if (e.deltaY < 0) up()
          else if (e.deltaY > 0) ask('after')
        }}
        className="h-full overflow-auto"
      >
        {body}
      </div>
      {canFollow && !w.following && !(w.atEnd && atBottom) && (
        <Button size="sm" variant="secondary" className="absolute bottom-2 right-4 h-7 text-xs shadow" onClick={() => w.setFollowing(true)}>
          <ArrowDown />
          Jump to latest
        </Button>
      )}
    </div>
  )
}

// anchorOf is the first item whose end is below top, and how far above
// top it begins.
function anchorOf(v: Virtualizer<HTMLDivElement, Element>, top: number): { key: string; at: number } | null {
  const m = v.measurementsCache
  let lo = 0
  let hi = m.length
  while (lo < hi) {
    const mid = (lo + hi) >> 1
    if (m[mid].end <= top) lo = mid + 1
    else hi = mid
  }
  const it = m[lo]
  return it ? { key: String(it.key), at: it.start - top } : null
}

// LineText is a line as text; a cut one its first maxCellChars characters,
// how much of the line was read (its whole size is not known) and a word
// on where to see it whole.
function LineText({ line }: { line: StreamLine }) {
  if (!line.cut) return <CutText text={line.text} />
  return (
    <span className="whitespace-pre-wrap break-all">
      <span>{line.text.slice(0, maxCellChars)}</span>
      <span className="font-sans text-muted-foreground">{`… ${formatBytes(line.size)} of a longer line; download the stream to see it whole`}</span>
    </span>
  )
}

// PositionBar places the window in the stream and moves it: the slider
// jumps where it is released (an arrow key moves it a page, PageUp and
// PageDown a tenth of the stream), Start and End to either end. Hidden
// when the stream fits in one page.
function PositionBar({ w, onJump }: { w: StreamWindow; onJump: (to: Jump) => void }) {
  const [drag, setDrag] = useState<number | null>(null)
  const span = w.released - w.first
  if (span <= pageBytes) return null
  const text = `${formatBytes(w.start - w.first)} of ${formatBytes(span)}`
  const release = () => {
    if (drag === null) return
    setDrag(null)
    onJump(drag)
  }
  const onKeyDown = (e: KeyboardEvent<HTMLInputElement>) => {
    if (e.key !== 'PageUp' && e.key !== 'PageDown') return
    e.preventDefault()
    const by = Math.round(span / 10) * (e.key === 'PageUp' ? -1 : 1)
    setDrag((d) => Math.min(w.released, Math.max(w.first, (d ?? w.start) + by)))
  }
  return (
    <div className="flex shrink-0 items-center gap-2 border-t px-3 py-1 text-xs">
      <Button variant="ghost" size="sm" className="h-6 px-2 text-xs" onClick={() => onJump('start')}>
        Start
      </Button>
      <input
        type="range"
        min={w.first}
        max={w.released}
        step={pageBytes}
        value={drag ?? w.start}
        aria-label="Position in stream"
        aria-valuetext={text}
        onChange={(e) => setDrag(Number(e.target.value))}
        onPointerUp={release}
        onKeyDown={onKeyDown}
        onKeyUp={release}
        className="min-w-0 flex-1 accent-primary"
      />
      <Button variant="ghost" size="sm" className="h-6 px-2 text-xs" onClick={() => onJump('end')}>
        End
      </Button>
      <span className="shrink-0 tabular-nums text-muted-foreground">{text}</span>
    </div>
  )
}
