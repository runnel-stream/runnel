// A run's live counters: one EventSource on the run's live stream while
// wanted. Without it (not yet open, reconnecting, given up, ended) the
// caller falls back to the run record it reads anyway.
import { useQueryClient } from '@tanstack/react-query'
import { useEffect, useState } from 'react'
import { apiUrl } from './api'
import { keys, seg } from './queries'
import type { LiveProgress } from './types'

export type LiveMode = 'live' | 'fallback'

interface State {
  // key names the run the state is of, so that another run starts clean.
  key: string
  mode: LiveMode
  progress: LiveProgress | null
  ended: boolean
}

function parse<T>(e: Event): T | null {
  try {
    return JSON.parse((e as MessageEvent<string>).data) as T
  } catch {
    return null
  }
}

function isProgress(p: LiveProgress | null): p is LiveProgress {
  return !!p && typeof p.at === 'number' && !!p.nodes && typeof p.nodes === 'object'
}

// One EventSource on .../runs/{run}/live while enabled. mode is 'live' from the stream's open until it closes or errs; progress is the newest event of the current connection (null in fallback).
export function useLiveRun(project: string, env: string, run: string, enabled: boolean): { mode: LiveMode; progress: LiveProgress | null; ended: boolean } {
  const client = useQueryClient()
  const key = JSON.stringify([project, env, run])
  const [state, setState] = useState<State>({ key, mode: 'fallback', progress: null, ended: false })

  useEffect(() => {
    if (!enabled) return
    // update changes the state of this run, starting from a clean one if
    // the state held is of another.
    const update = (change: Partial<State>) =>
      setState((s) => ({ ...(s.key === key ? s : { key, mode: 'fallback', progress: null, ended: false }), ...change }))
    const fallback = { mode: 'fallback' as const, progress: null }
    const es = new EventSource(apiUrl(`api/envs/${seg(project)}/${seg(env)}/runs/${seg(run)}/live`))
    es.addEventListener('open', () => update({ mode: 'live' }))
    es.addEventListener('progress', (ev) => {
      const d = parse<LiveProgress>(ev)
      if (isProgress(d)) update({ progress: d })
    })
    es.addEventListener('end', () => {
      es.close()
      update({ ...fallback, ended: true })
      void client.invalidateQueries({ queryKey: keys.run(project, env, run), exact: true })
    })
    es.addEventListener('error', (ev) => {
      // The server's own error event carries data: it gave up on the run.
      if (typeof (ev as MessageEvent).data === 'string') es.close()
      // Without data it is the connection's: CLOSED is an HTTP error (too
      // many runs watched, a console without the stream) and is not tried
      // again; otherwise the browser is reconnecting and the next open
      // makes it live again.
      update(fallback)
    })
    return () => {
      es.close()
      update(fallback)
    }
  }, [key, project, env, run, enabled, client])

  if (!enabled || state.key !== key) return { mode: 'fallback', progress: null, ended: state.key === key && state.ended }
  return { mode: state.mode, progress: state.mode === 'live' ? state.progress : null, ended: state.ended }
}
