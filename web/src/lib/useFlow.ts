// A run's flow as the run page draws it: the live counters when the run's
// live stream gives them, else the record read again, observed by one
// FlowTracker for the rate and movement of each port and node.
import { useEffect, useMemo, useRef, useState } from 'react'
import { FlowTracker, countersOfLive, countersOfRecord, fallbackWindowMs, liveWindowMs, withLive } from './flow'
import { useLiveRun, type LiveMode } from './liveRun'
import { isLive } from './phase'
import type { LiveProgress, RunDetail } from './types'

export interface Flow {
  mode: LiveMode
  // The record to draw: with the live counters over it in live mode.
  record: RunDetail
  // Per edge source `${node}/${port}`: the bytes to show (durable live, else the record's), its rate (live only) and whether it moved within the window.
  port(node: string, port: string): { bytes?: number; rate?: number; moving: boolean }
  nodeMoving(node: string): boolean
}

// useFlow follows a run that has not ended and whose Run exists: its live
// stream, else its record as read again. Movement is judged when port or
// nodeMoving is called, and a 1 s timer renders again while the run is
// followed, so that it lapses without an event. A run not followed moves
// nowhere and has no rate.
export function useFlow(project: string, env: string, record: RunDetail): Flow {
  const followed = record.live && isLive(record.phase)
  const { mode, progress } = useLiveRun(project, env, record.uid, followed)
  const tracker = useRef<FlowTracker | null>(null)
  tracker.current ??= new FlowTracker()
  // source names the counters observed: the clocks of live events and of
  // the record read again differ, so another source starts over.
  const source = useRef('')
  // observed is the last progress or record observed, so that an effect
  // run twice (strict mode) observes it once.
  const observed = useRef<LiveProgress | RunDetail | null>(null)
  // tick renders again: after an observation, and each second while followed.
  const [tick, setTick] = useState(0)

  useEffect(() => {
    if (!followed) return
    const key = `${record.uid}|${mode}`
    const t = tracker.current!
    if (source.current !== key) {
      t.reset()
      source.current = key
      observed.current = null
    }
    // Live but no event yet: the record is drawn, and not observed.
    const next = mode === 'live' ? progress : record
    if (!next || next === observed.current) return
    observed.current = next
    const seen = Date.now()
    if (mode === 'live' && progress) t.observe(countersOfLive(progress), progress.at, seen)
    else t.observe(countersOfRecord(record), seen, seen)
    setTick((n) => n + 1)
  }, [followed, mode, progress, record])

  useEffect(() => {
    if (!followed) return
    const id = setInterval(() => setTick((n) => n + 1), 1000)
    return () => clearInterval(id)
  }, [followed])

  const live = followed && mode === 'live' ? progress : null
  // Made again only for new counters, not on each tick.
  const shown = useMemo(() => withLive(record, live), [record, live])

  return useMemo<Flow>(() => {
    const windowMs = mode === 'live' ? liveWindowMs : fallbackWindowMs
    const t = tracker.current!
    // Until the effect has reset the tracker for another run or source, it
    // holds the old one's movement: nothing moves meanwhile.
    const key = `${record.uid}|${mode}`
    const current = () => followed && source.current === key
    return {
      mode,
      record: shown,
      port(node, port) {
        const bytes = live?.nodes[node]?.ports?.[port]?.durable ?? record.nodes?.find((n) => n.id === node)?.ports?.find((p) => p.name === port)?.bytes
        if (!current()) return { bytes, moving: false }
        const moving = t.portMoving(node, port, Date.now(), windowMs)
        // The tracker keeps its last rate when the counters stop: it is
        // shown only while the port moves.
        const rate = live && moving ? t.rate(node, port) : undefined
        return { bytes, rate, moving }
      },
      nodeMoving(node) {
        return current() && t.nodeMoving(node, Date.now(), windowMs)
      },
    }
    // tick makes a new flow, whose calls judge movement at their time.
  }, [followed, mode, live, record, shown, tick])
}
