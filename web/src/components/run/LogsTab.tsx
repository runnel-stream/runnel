import { useVirtualizer } from '@tanstack/react-virtual'
import { ArrowDown, RotateCw, ScrollText } from 'lucide-react'
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { apiUrl } from '../../lib/api'
import { formatBytes, formatTime } from '../../lib/format'
import { followLogs } from '../../lib/logstream'
import { isFinal } from '../../lib/phase'
import { useHistoryLogs, useLogTail, type NodeRead } from '../../lib/queries'
import { newestAttempt, nodeSlots, podLive, runNode, type RunNode } from '../../lib/runNode'
import type { RunDetail } from '../../lib/types'
import { EmptyState } from '../common/EmptyState'
import { ErrorState } from '../common/ErrorState'
import { Loading } from '../common/Loading'
import { Button } from '../ui/button'
import { cn } from '../ui/cn'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select'

// The longest line shown whole before "show more"; the most lines a log
// view keeps (the newest).
export const maxLineChars = 64 * 1024
export const maxBufferLines = 20_000
// Up to this many lines are rendered in full; past it only those in view.
export const virtualLineThreshold = 200

// A line as shown: its key, its text, and from the history its time and
// level.
interface Line {
  key: number
  text: string
  ts?: string
  level?: string
}

interface LogsTabProps {
  project: string
  env: string
  record: RunDetail
  nodeId: string
  // In the bottom panel: each line's time is shown.
  wide?: boolean
}

// LogsTab is a node's log. While its pod runs it is followed as it is
// written; otherwise (and for a parallel node, whose slots' pods the
// follow cannot pick) it is read from the run history a page at a time.
export function LogsTab({ project, env, record, nodeId, wide = false }: LogsTabProps) {
  const node = runNode(record, nodeId)
  const pick = useNodeRead(node)
  const live = podLive(record, node) && pick.slots === 0 && pick.isNewest
  const read = pick.read
  const viewKey = `${nodeId}/${read.attempt ?? ''}/${read.slot ?? ''}/${live ? 'pod' : 'history'}`

  return (
    <div className="flex h-full min-h-0 flex-col">
      <div className="flex shrink-0 items-center gap-2 border-b px-3 py-1.5">
        <NodeReadPickers pick={pick} />
        {live && <span className="text-xs text-muted-foreground">Following the pod’s log</span>}
      </div>
      {live ? (
        <FollowedLog key={viewKey} project={project} env={env} run={record.uid} read={read} wide={wide} />
      ) : (
        <HistoryLog key={viewKey} project={project} env={env} run={record.uid} read={read} wide={wide} open={!isFinal(node.record?.phase ?? 'pending') && record.live} />
      )}
    </div>
  )
}

// NodeReadPick is the attempt and slot a node's log or samples are read
// for, and how to change them.
export interface NodeReadPick {
  read: NodeRead
  // The newest attempt; 0 when the record does not tell.
  newest: number
  // Slots of a parallel node; 0 for another node.
  slots: number
  // Whether the attempt read is the newest (none picked).
  isNewest: boolean
  setAttempt(n: number): void
  setSlot(s: string): void
}

// useNodeRead keeps the attempt and slot picked for a node. The attempt
// starts as the newest and follows it as the record moves on until one is
// picked; a node whose record gives no attempt (a parallel one) leaves it
// to the server, which never gets attempt 0. A parallel node starts on
// slot 0.
export function useNodeRead(node: RunNode): NodeReadPick {
  const newest = newestAttempt(node)
  const slots = nodeSlots(node)
  const [picked, setPicked] = useState<number | undefined>(undefined)
  const [slot, setSlot] = useState('0')
  const attempt = picked !== undefined && picked >= 1 && picked <= newest ? picked : newest >= 1 ? newest : undefined
  return {
    read: { node: node.id, attempt, slot: slots > 0 ? slot : undefined },
    newest,
    slots,
    isNewest: attempt === undefined || attempt === newest,
    setAttempt: (n) => setPicked(n === newest ? undefined : n),
    setSlot,
  }
}

// NodeReadPickers are the attempt picker (when the node has had more than
// none) and, for a parallel node, the slot picker.
export function NodeReadPickers({ pick }: { pick: NodeReadPick }) {
  const attempts = Array.from({ length: pick.newest }, (_, i) => pick.newest - i)
  return (
    <>
      {attempts.length > 0 && (
        <Select value={String(pick.read.attempt ?? pick.newest)} onValueChange={(v) => pick.setAttempt(Number(v))}>
          <SelectTrigger aria-label="Attempt" className="h-7 w-auto min-w-[7.5rem] text-xs">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {attempts.map((n) => (
              <SelectItem key={n} value={String(n)} className="text-xs">
                {`Attempt ${n}`}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      )}
      {pick.slots > 0 && (
        <Select value={pick.read.slot ?? '0'} onValueChange={pick.setSlot}>
          <SelectTrigger aria-label="Slot" className="h-7 w-auto min-w-[6rem] text-xs">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {Array.from({ length: pick.slots }, (_, i) => (
              <SelectItem key={i} value={String(i)} className="text-xs">
                {`Slot ${i}`}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      )}
    </>
  )
}

interface ReadProps {
  project: string
  env: string
  run: string
  read: NodeRead
  wide: boolean
}

type FollowState = { kind: 'following' } | { kind: 'ended' } | { kind: 'broken'; error: unknown }

// FollowedLog follows the pod's log. When the stream breaks it shows the
// log's last lines instead (one read, from the pod or the history) and
// offers to follow again; it does not reconnect on its own.
function FollowedLog({ project, env, run, read, wide }: ReadProps) {
  const buffer = useLineBuffer()
  const [state, setState] = useState<FollowState>({ kind: 'following' })
  const [tries, setTries] = useState(0)
  const { push, clear } = buffer

  useEffect(() => {
    const q = new URLSearchParams({ node: read.node, follow: '1' })
    if (read.attempt !== undefined && read.attempt >= 1) q.set('attempt', String(read.attempt))
    if (read.slot !== undefined) q.set('slot', read.slot)
    const url = apiUrl(`api/envs/${encodeURIComponent(project)}/${encodeURIComponent(env)}/runs/${encodeURIComponent(run)}/logs?${q}`)
    return followLogs(url, {
      line: (s) => push({ text: s }),
      end: () => setState({ kind: 'ended' }),
      error: (e) => setState({ kind: 'broken', error: e }),
    })
  }, [project, env, run, read.node, read.attempt, read.slot, tries, push])

  const broken = state.kind === 'broken'
  const tail = useLogTail(project, env, run, read, { enabled: broken })
  const tailLines = useMemo(() => (tail.data === undefined ? [] : textLines(tail.data)), [tail.data])

  const again = () => {
    clear()
    setState({ kind: 'following' })
    setTries((n) => n + 1)
  }

  if (broken) {
    return (
      <div className="flex min-h-0 flex-1 flex-col">
        <div role="status" className="flex shrink-0 items-center gap-2 border-b bg-amber-500/10 px-3 py-1.5 text-xs text-amber-800 dark:text-amber-200">
          <span className="min-w-0 flex-1 truncate">{`The live log stopped: ${messageOf(state.error)}. Showing its last lines.`}</span>
          <Button variant="outline" size="sm" className="h-6 px-2 text-xs" onClick={again}>
            <RotateCw />
            Follow again
          </Button>
        </div>
        {tail.isPending ? (
          <Loading label="Loading the log…" className="flex-1" />
        ) : tail.isError ? (
          <ErrorState title="The log cannot be read" error={tail.error} onRetry={() => void tail.refetch()} className="m-3" />
        ) : tailLines.length === 0 ? (
          <EmptyState icon={ScrollText} title="The log is empty" className="flex-1 rounded-none border-none" />
        ) : (
          <LogLines lines={tailLines} wide={wide} />
        )}
      </div>
    )
  }
  return (
    <div className="flex min-h-0 flex-1 flex-col">
      {buffer.lines.length === 0 && state.kind === 'following' ? (
        <Loading label="Waiting for the log…" className="flex-1" />
      ) : (
        <LogLines lines={buffer.lines} wide={wide} follow={state.kind === 'following'} />
      )}
      {state.kind === 'ended' && <p className="shrink-0 border-t px-3 py-1 text-xs text-muted-foreground">The log ended.</p>}
    </div>
  )
}

// HistoryLog reads the log from the run history, oldest first: "Load
// newer" reads the page after the last line held; once the oldest pages
// were dropped for the line limit, "Load older" reads back.
function HistoryLog({ project, env, run, read, wide, open }: ReadProps & { open: boolean }) {
  const q = useHistoryLogs(project, env, run, read, { open })
  const lines = useMemo(() => {
    const seen = new Set<number>()
    const out: Line[] = []
    for (const p of q.data?.pages ?? []) {
      for (const l of p.lines) {
        if (seen.has(l.seq)) continue
        seen.add(l.seq)
        out.push({ key: l.seq, text: l.msg, ts: l.ts, level: l.level })
      }
    }
    out.sort((a, b) => a.key - b.key)
    return out.length > maxBufferLines ? out.slice(-maxBufferLines) : out
  }, [q.data])

  if (q.isPending) return <Loading label="Loading the log…" className="flex-1" />
  if (q.isError) return <ErrorState title="The log cannot be read" error={q.error} onRetry={() => void q.refetch()} className="m-3" />
  if (lines.length === 0) {
    return (
      <EmptyState
        icon={ScrollText}
        title={open ? 'No log lines yet' : 'No log lines recorded'}
        action={q.hasNextPage ? <PageButton label="Look again" busy={q.isFetchingNextPage} onClick={() => void q.fetchNextPage()} /> : undefined}
        className="flex-1 rounded-none border-none"
      />
    )
  }
  return (
    <div className="flex min-h-0 flex-1 flex-col">
      {q.hasPreviousPage && (
        <PageButton label="Load older" busy={q.isFetchingPreviousPage} onClick={() => void q.fetchPreviousPage()} className="border-b" />
      )}
      <LogLines lines={lines} wide={wide} />
      {q.hasNextPage && <PageButton label="Load newer" busy={q.isFetchingNextPage} onClick={() => void q.fetchNextPage()} className="border-t" />}
    </div>
  )
}

function PageButton({ label, busy, onClick, className }: { label: string; busy: boolean; onClick: () => void; className?: string }) {
  return (
    <div className={cn('flex shrink-0 justify-center py-1', className)}>
      <Button variant="ghost" size="sm" className="h-6 text-xs" disabled={busy} onClick={onClick}>
        {busy ? 'Loading…' : label}
      </Button>
    </div>
  )
}

// useLineBuffer holds followed lines, the newest maxBufferLines of them.
// Lines arriving together are added in one update, every 50 ms at most.
function useLineBuffer() {
  const [lines, setLines] = useState<Line[]>([])
  const pending = useRef<Line[]>([])
  const next = useRef(0)
  const timer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined)

  const flush = useCallback(() => {
    timer.current = undefined
    const add = pending.current
    pending.current = []
    if (add.length) setLines((old) => trimmed([...old, ...add]))
  }, [])
  const push = useCallback(
    (l: Omit<Line, 'key'>) => {
      pending.current.push({ ...l, key: next.current++ })
      if (timer.current === undefined) timer.current = setTimeout(flush, 50)
    },
    [flush],
  )
  const clear = useCallback(() => {
    clearTimeout(timer.current)
    timer.current = undefined
    pending.current = []
    setLines([])
  }, [])
  useEffect(() => () => clearTimeout(timer.current), [])
  return { lines, push, clear }
}

function trimmed(lines: Line[]): Line[] {
  return lines.length > maxBufferLines ? lines.slice(-maxBufferLines) : lines
}

// textLines are the lines of a text answer, the newest maxBufferLines.
function textLines(text: string): Line[] {
  const parts = text.split('\n')
  if (parts.at(-1) === '') parts.pop()
  return trimmed(parts.map((t, i) => ({ key: i, text: t.replace(/\r$/, '') })))
}

function messageOf(e: unknown): string {
  return e instanceof Error ? e.message : String(e)
}

interface LogLinesProps {
  lines: Line[]
  wide: boolean
  // While following, the view keeps to the newest line unless the user
  // scrolled up.
  follow?: boolean
}

// LogLines is the scrolling list of lines; a long list renders only the
// lines in view.
function LogLines({ lines, wide, follow = false }: LogLinesProps) {
  const box = useRef<HTMLDivElement>(null)
  const [atEnd, setAtEnd] = useState(true)
  const atEndRef = useRef(true)
  const virtual = lines.length > virtualLineThreshold

  const virtualizer = useVirtualizer({
    count: virtual ? lines.length : 0,
    getScrollElement: () => box.current,
    estimateSize: () => 18,
    getItemKey: (i) => lines[i].key,
    overscan: 20,
  })

  const onScroll = () => {
    const el = box.current
    if (!el) return
    const end = el.scrollTop + el.clientHeight >= el.scrollHeight - 24
    atEndRef.current = end
    setAtEnd(end)
  }

  const toEnd = useCallback(() => {
    const el = box.current
    if (!el) return
    if (virtual) virtualizer.scrollToIndex(lines.length - 1, { align: 'end' })
    else el.scrollTop = el.scrollHeight
  }, [virtual, virtualizer, lines.length])

  useLayoutEffect(() => {
    if (follow && atEndRef.current && lines.length > 0) toEnd()
  }, [follow, lines, toEnd])

  const row = (l: Line, extra?: { index: number; measure: (el: Element | null) => void }) => (
    <div key={l.key} ref={extra?.measure} data-index={extra?.index} className="flex gap-3 px-3 py-px hover:bg-muted/50">
      {wide && l.ts && <span className="shrink-0 select-none text-muted-foreground">{formatTime(l.ts)}</span>}
      {l.level && <span className={cn('shrink-0 select-none uppercase', levelTone(l.level))}>{l.level}</span>}
      <CutText text={l.text} className="min-w-0 flex-1" />
    </div>
  )

  const items = virtual ? virtualizer.getVirtualItems() : []
  return (
    <div className="relative min-h-0 flex-1">
      <div ref={box} role="log" aria-label="Log lines" onScroll={onScroll} className="h-full overflow-auto py-1 font-mono text-xs leading-[18px]">
        {virtual ? (
          <div style={{ height: virtualizer.getTotalSize(), position: 'relative' }}>
            <div style={{ position: 'absolute', top: 0, left: 0, right: 0, transform: `translateY(${items[0]?.start ?? 0}px)` }}>
              {items.map((it) => row(lines[it.index], { index: it.index, measure: virtualizer.measureElement }))}
            </div>
          </div>
        ) : (
          lines.map((l) => row(l))
        )}
      </div>
      {follow && !atEnd && (
        <Button
          size="sm"
          variant="secondary"
          className="absolute bottom-2 right-4 h-7 text-xs shadow"
          onClick={() => {
            atEndRef.current = true
            setAtEnd(true)
            toEnd()
          }}
        >
          <ArrowDown />
          Newest lines
        </Button>
      )}
    </div>
  )
}

function levelTone(level: string): string {
  const l = level.toLowerCase()
  if (l.startsWith('err') || l === 'fatal') return 'text-red-600 dark:text-red-400'
  if (l.startsWith('warn')) return 'text-amber-600 dark:text-amber-400'
  return 'text-muted-foreground'
}

// CutText shows text as text, its first maxLineChars only until "show
// more" is pressed.
export function CutText({ text, className }: { text: string; className?: string }) {
  const [whole, setWhole] = useState(false)
  const long = text.length > maxLineChars
  return (
    <span className={cn('whitespace-pre-wrap break-all', className)}>
      <span>{long && !whole ? text.slice(0, maxLineChars) : text}</span>
      {long && (
        <button type="button" onClick={() => setWhole((w) => !w)} className="ml-2 font-sans text-[11px] text-primary underline-offset-2 hover:underline">
          {whole ? 'Show less' : `Show more (${formatBytes(text.length - maxLineChars)} more)`}
        </button>
      )}
    </span>
  )
}
