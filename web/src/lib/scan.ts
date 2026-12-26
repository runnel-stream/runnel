// useScan runs a registry's scan: a POST answered with an event stream of
// progress, then one result or error.
import { useEffect, useState } from 'react'
import { postEventStream } from './sse'
import type { ScanCandidate, ScanProgress, ScanResult } from './types'

// A scan as far as it got. stopped: the stream ended with neither a
// result nor an error (a dropped connection or a proxy's cut).
export type ScanState = {
  status: 'scanning' | 'done' | 'failed' | 'stopped'
  progress: ScanProgress[]
  candidates: ScanCandidate[]
  error?: string
}

const started: ScanState = { status: 'scanning', progress: [], candidates: [] }

// useScan scans registry when mounted and again whenever allTags or run
// changes (a new run is "scan again"), aborting the scan before it; an
// unmount aborts it too, and the server cancels a scan whose client went.
// Nothing is kept across scans.
export function useScan(registry: string, allTags: boolean, run: number): ScanState {
  const scanKey = JSON.stringify([registry, allTags, run])
  // The state of the scan named by key; a state of another key is stale
  // and reads as a scan just started.
  const [state, setState] = useState<{ key: string; scan: ScanState }>({ key: scanKey, scan: started })

  useEffect(() => {
    const ac = new AbortController()
    let ended = false
    const update = (f: (s: ScanState) => ScanState) => setState((cur) => ({ key: scanKey, scan: f(cur.key === scanKey ? cur.scan : started) }))
    const path = `api/registries/${encodeURIComponent(registry)}/scan${allTags ? '?allTags=1' : ''}`
    postEventStream(
      path,
      {
        event(name, data) {
          if (ended) return
          if (name === 'progress') {
            update((s) => ({ ...s, progress: [...s.progress, data as ScanProgress] }))
          } else if (name === 'result') {
            ended = true
            update((s) => ({ ...s, status: 'done', candidates: (data as ScanResult).candidates ?? [] }))
          } else if (name === 'error') {
            ended = true
            update((s) => ({ ...s, status: 'failed', error: String((data as { error?: unknown }).error ?? 'the scan failed') }))
          }
        },
      },
      { signal: ac.signal },
    ).then(
      () => {
        if (!ended && !ac.signal.aborted) update((s) => ({ ...s, status: 'stopped' }))
      },
      (e: unknown) => {
        if (ended || ac.signal.aborted) return
        update((s) => ({ ...s, status: 'failed', error: e instanceof Error ? e.message : String(e) }))
      },
    )
    return () => ac.abort()
  }, [scanKey, registry, allTags])

  return state.key === scanKey ? state.scan : started
}
