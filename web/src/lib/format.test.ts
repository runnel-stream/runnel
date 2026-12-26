import { describe, expect, it } from 'vitest'
import { formatAgo, formatBytes, formatDuration, formatPercent, formatTime, formatCores, formatRate } from './format'

describe('formatBytes', () => {
  it.each([
    [0, '0 B'],
    [512, '512 B'],
    [1024, '1.0 KB'],
    [1536, '1.5 KB'],
    [10 * 1024 * 1024, '10 MB'],
    [5.25 * 1024 ** 3, '5.3 GB'],
    [2 * 1024 ** 4, '2.0 TB'],
  ])('%d → %s', (n, want) => {
    expect(formatBytes(n)).toBe(want)
  })
})

describe('formatPercent', () => {
  it.each([
    [0, '0 %'],
    [86.6, '87 %'],
    [100, '100 %'],
    [NaN, '0 %'],
  ])('%d → %s', (n, want) => {
    expect(formatPercent(n)).toBe(want)
  })
})

describe('formatRate', () => {
  it('is the bytes of a second', () => {
    expect(formatRate(340000)).toBe(formatBytes(340000) + '/s')
  })
})

describe('formatDuration', () => {
  const t0 = '2026-12-14T10:00:00Z'
  it.each([
    ['2026-12-14T10:00:00.400Z', '0s'],
    ['2026-12-14T10:00:45Z', '45s'],
    ['2026-12-14T10:03:12Z', '3m 12s'],
    ['2026-12-14T12:05:30Z', '2h 5m'],
    ['2026-12-17T14:00:00Z', '3d 4h'],
  ])('to %s → %s', (end, want) => {
    expect(formatDuration(t0, end)).toBe(want)
  })

  it('runs to now without an end', () => {
    const start = new Date(Date.now() - 90_000).toISOString()
    expect(formatDuration(start)).toBe('1m 30s')
  })

  it('is a dash without a start', () => {
    expect(formatDuration(null)).toBe('—')
    expect(formatDuration('not a time')).toBe('—')
  })
})

describe('formatTime', () => {
  it('is local date and time to the second', () => {
    expect(formatTime(new Date(2026, 0, 2, 3, 4, 5))).toBe('2026-01-02 03:04:05')
  })
  it('is a dash for nothing', () => {
    expect(formatTime(null)).toBe('—')
  })
})

describe('formatAgo', () => {
  const now = new Date('2026-12-14T10:00:00Z')
  it.each([
    ['2026-12-14T09:59:58Z', 'just now'],
    ['2026-12-14T09:59:30Z', '30s ago'],
    ['2026-12-14T09:55:00Z', '5m ago'],
    ['2026-12-14T07:00:00Z', '3h ago'],
    ['2026-12-12T10:00:00Z', '2d ago'],
  ])('%s → %s', (t, want) => {
    expect(formatAgo(t, now)).toBe(want)
  })
  it('is a dash for nothing', () => {
    expect(formatAgo(undefined, now)).toBe('—')
  })
})

describe('formatCores', () => {
  it.each([
    [0, '0 cores'],
    [0.254, '0.25 cores'],
    [0.0042, '0.0042 cores'],
    [0.000123456, '0.00012 cores'],
    [1e-7, '0.0000001 cores'],
    [1, '1 core'],
    [2.5, '2.5 cores'],
    [12.4, '12 cores'],
    [-1, '0 cores'],
    [NaN, '0 cores'],
  ])('%s is %s', (n, want) => expect(formatCores(n)).toBe(want))
})
