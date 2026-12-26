import { describe, expect, it } from 'vitest'
import { isActive, isFinal, isLive, phaseLabel, phaseOf } from './phase'

describe('phaseOf', () => {
  it.each([
    ['Succeeded', 'succeeded'],
    ['succeeded', 'succeeded'],
    ['RUNNING', 'running'],
    ['Pending', 'pending'],
    ['Failed', 'failed'],
    ['Cancelled', 'cancelled'],
    ['cascaded', 'cascaded'],
    ['Backoff', 'backoff'],
    ['backoff', 'backoff'],
    ['', 'unknown'],
    ['Idle', 'unknown'],
  ])('%s → %s', (s, want) => {
    expect(phaseOf(s)).toBe(want)
  })

  it('tolerates a missing phase', () => {
    expect(phaseOf(undefined)).toBe('unknown')
  })
})

describe('isLive and isFinal', () => {
  it('a run is live until it ends', () => {
    expect(isLive('pending')).toBe(true)
    expect(isLive('Running')).toBe(true)
    expect(isLive('unknown')).toBe(true)
    for (const p of ['succeeded', 'Failed', 'cancelled', 'cascaded']) {
      expect(isLive(p)).toBe(false)
      expect(isFinal(p)).toBe(true)
    }
  })
})

describe('node phases', () => {
  it('covers every node phase the engine writes (history.nodePhase)', () => {
    for (const p of ['Pending', 'Running', 'Backoff', 'Succeeded', 'Failed']) expect(phaseOf(p.toLowerCase())).not.toBe('unknown')
  })

  it('treats backoff as live and active, labelled apart from running', () => {
    expect(isLive('backoff')).toBe(true)
    expect(isActive('backoff')).toBe(true)
    expect(isActive('Running')).toBe(true)
    expect(isActive('pending')).toBe(false)
    expect(phaseLabel('backoff')).toBe('Backing off')
    expect(phaseLabel('RUNNING')).toBe('Running')
  })
})
