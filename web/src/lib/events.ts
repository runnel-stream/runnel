// The console's live updates: one EventSource on api/events per project
// watched, shared by every component that asks, writing what it hears
// into the query cache.
import { useQueryClient, type Query, type QueryClient } from '@tanstack/react-query'
import { useEffect, useSyncExternalStore } from 'react'
import { apiUrl } from './api'
import { isLiveRunQuery, isRunQuery, keys, runsListOf, runStatsOf } from './queries'
import type { EnvEvent, ProjectSummary, Snapshot } from './types'

// open: the stream is connected or connecting for the first time;
// reconnecting: it failed and is made again after a delay.
export type StreamState = 'open' | 'reconnecting'

// The reconnect delay doubles from minDelay to maxDelay; a stream that
// opens starts over.
const minDelay = 1000
const maxDelay = 30_000
// A live run is read again at most this often on events.
const liveRunInterval = 1000

function parse<T>(e: Event): T | null {
  try {
    return JSON.parse((e as MessageEvent<string>).data) as T
  } catch {
    return null
  }
}

// Stream is the EventSource of one project ("" for the project list
// only) and its reconnects.
class Stream {
  refs = 0
  state: StreamState = 'open'
  private es: EventSource | null = null
  private delay = minDelay
  private retry: ReturnType<typeof setTimeout> | undefined
  // Per live run query (by hash): when it was last refetched, and the
  // refetch waiting for its turn.
  private throttles = new Map<string, { last: number; timer?: ReturnType<typeof setTimeout> }>()

  constructor(
    readonly project: string,
    private readonly client: QueryClient,
    private readonly changed: () => void,
  ) {}

  start() {
    const es = new EventSource(apiUrl('api/events' + (this.project ? `?project=${encodeURIComponent(this.project)}` : '')))
    this.es = es
    es.addEventListener('open', () => {
      this.delay = minDelay
      if (this.state === 'reconnecting') {
        // Whatever changed while the stream was down is read again.
        void this.client.invalidateQueries()
        this.setState('open')
      }
    })
    es.addEventListener('snapshot', (e) => {
      const d = parse<Snapshot>(e)
      if (!d) return
      if (Array.isArray(d.projects)) this.client.setQueryData(keys.projects(), d.projects)
      for (const ev of d.environments ?? []) if (this.ours(ev)) this.writeEnv(ev)
    })
    es.addEventListener('project', (e) => {
      const d = parse<ProjectSummary[]>(e)
      if (Array.isArray(d)) this.client.setQueryData(keys.projects(), d)
    })
    es.addEventListener('env', (e) => {
      const ev = parse<EnvEvent>(e)
      if (!this.ours(ev)) return
      this.writeEnv(ev)
      this.runsChanged(ev.project, ev.env)
    })
    // Any error, an HTTP one or a dropped stream, closes the source and
    // makes a new one after the delay.
    es.addEventListener('error', () => {
      if (this.es !== es) return
      es.close()
      this.es = null
      this.setState('reconnecting')
      this.retry = setTimeout(() => this.start(), this.delay)
      this.delay = Math.min(this.delay * 2, maxDelay)
    })
  }

  stop() {
    clearTimeout(this.retry)
    this.es?.close()
    this.es = null
    for (const t of this.throttles.values()) clearTimeout(t.timer)
    this.throttles.clear()
  }

  private setState(s: StreamState) {
    if (this.state === s) return
    this.state = s
    this.changed()
  }

  // ours reports whether ev is an environment event of this stream's
  // project.
  private ours(ev: EnvEvent | null): ev is EnvEvent {
    return !!ev && typeof ev.project === 'string' && typeof ev.env === 'string' && ev.project === this.project
  }

  // writeEnv puts an environment's view in the cache; a view that is null
  // (the environment not Ready, or gone) leaves the env query to be read
  // again, which tells why.
  private writeEnv(ev: EnvEvent) {
    if (ev.view) this.client.setQueryData(keys.env(ev.project, ev.env), ev.view)
    else void this.client.invalidateQueries({ queryKey: keys.env(ev.project, ev.env) })
    const rev = ev.view?.bundle?.revision
    if (typeof rev === 'number') for (const l of revisionListeners.get(envKey(ev.project, ev.env)) ?? []) l(rev)
  }

  // runsChanged marks stale the runs lists, stats and graph that may show
  // runs of the environment, and its runs (not their nodes' reads); live runs are refetched at most
  // once a second each.
  private runsChanged(project: string, env: string) {
    const c = this.client
    void c.invalidateQueries({ predicate: (q) => runsListOf(q, project, env) || runStatsOf(q, project) })
    void c.invalidateQueries({ queryKey: keys.graph(project) })
    // A run shown but not live (it has ended) is read again when next
    // mounted, not on every event of its environment. Its nodes' reads
    // (logs, streams, samples) are left alone (isRunQuery).
    void c.invalidateQueries({ queryKey: keys.runsOf(project, env), predicate: (q) => isRunQuery(q) && !isLiveRunQuery(q), refetchType: 'none' })
    for (const q of c.getQueryCache().findAll({ queryKey: keys.runsOf(project, env), predicate: isLiveRunQuery })) {
      this.throttle(q)
    }
  }

  // throttle refetches q now if it was not refetched in the last second,
  // else once when the second is up.
  private throttle(q: Query) {
    let t = this.throttles.get(q.queryHash)
    if (!t) this.throttles.set(q.queryHash, (t = { last: -Infinity }))
    if (t.timer !== undefined) return
    const refetch = () => {
      t.last = Date.now()
      if (isLiveRunQuery(q)) void this.client.refetchQueries({ queryKey: q.queryKey, exact: true, type: 'active' })
    }
    const wait = t.last + liveRunInterval - Date.now()
    if (wait <= 0) {
      refetch()
      return
    }
    t.timer = setTimeout(() => {
      t.timer = undefined
      refetch()
    }, wait)
  }
}

// Who listens to the bundle revisions of an environment (by envKey).
const revisionListeners = new Map<string, Set<(revision: number) => void>>()

function envKey(project: string, env: string): string {
  return JSON.stringify([project, env])
}

// onBundleRevision calls fn with the Bundle revision of each view of
// environment env of project that the project's stream hears (its env
// events and the environments of its snapshots), until the function
// returned is called. It opens no stream: useProjectEvents does.
export function onBundleRevision(project: string, env: string, fn: (revision: number) => void): () => void {
  const k = envKey(project, env)
  let set = revisionListeners.get(k)
  if (!set) revisionListeners.set(k, (set = new Set()))
  const s = set
  s.add(fn)
  return () => {
    s.delete(fn)
    if (s.size === 0 && revisionListeners.get(k) === s) revisionListeners.delete(k)
  }
}

// The open streams by project, and who listens to their state.
const streams = new Map<string, Stream>()
const listeners = new Set<() => void>()

function notify() {
  for (const l of listeners) l()
}

function subscribe(l: () => void) {
  listeners.add(l)
  return () => {
    listeners.delete(l)
  }
}

// acquire takes a reference to project's stream, opening it for the
// first; the function returned lets it go, closing it with the last.
function acquire(project: string, client: QueryClient): () => void {
  let s = streams.get(project)
  if (!s) {
    s = new Stream(project, client, notify)
    streams.set(project, s)
    s.start()
  }
  const stream = s
  stream.refs++
  return () => {
    stream.refs--
    if (stream.refs === 0) {
      stream.stop()
      streams.delete(project)
      notify()
    }
  }
}

// useProjectEvents keeps the event stream of project (none: the project
// list only) open while mounted: the snapshot and project events write the
// project list, env events the environment views, and an env event marks
// the environment's runs stale. Mounts of the same project share one
// EventSource.
export function useProjectEvents(project?: string): { state: StreamState } {
  const client = useQueryClient()
  const key = project ?? ''
  useEffect(() => acquire(key, client), [key, client])
  const state = useSyncExternalStore(subscribe, () => streams.get(key)?.state ?? 'open')
  return { state }
}
