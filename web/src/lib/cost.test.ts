import { describe, expect, it } from 'vitest'
import { costRangeOf, entryNameOf, perHourProblem, priceDraftFor, pricedByList, stackBuckets, whollyUnpriced } from './cost'
import { formatMachineHours, formatMoney, formatUnpricedTime } from './format'
import type { CostAnswer, MachineGroupCost } from './types'

const summary = { amount: 0, machineSeconds: 0, unpricedSeconds: 0, atLeast: false, today: 0, todayAtLeast: false, burnPerHour: null, burnFrom: null, burnTo: null }

const answer = (over: Partial<CostAnswer>): CostAnswer => ({
  currency: 'USD',
  from: '2026-12-20T12:00:00Z',
  to: '2026-12-20T12:20:00Z',
  step: '5m',
  groupBy: 'pipeline',
  series: [],
  gaps: [],
  summary,
  ...over,
})

const b = (ts: string, amount: number) => ({ ts, amount, machineSeconds: 60, unpricedSeconds: 0 })

describe('stackBuckets', () => {
  it('aligns every series on one axis from from to to by step, zero where a series has no bucket', () => {
    const s = stackBuckets(
      answer({
        series: [
          { key: 'etl', buckets: [b('2026-12-20T12:00:00Z', 1), b('2026-12-20T12:10:00Z', 2)] },
          { key: 'ml', buckets: [b('2026-12-20T12:05:00Z', 0.5)] },
        ],
      }),
    )
    expect(s.buckets.map((x) => new Date(x.start).toISOString())).toEqual([
      '2026-12-20T12:00:00.000Z',
      '2026-12-20T12:05:00.000Z',
      '2026-12-20T12:10:00.000Z',
      '2026-12-20T12:15:00.000Z',
    ])
    expect(s.buckets.map((x) => x.amounts)).toEqual([{ etl: 1 }, { ml: 0.5 }, { etl: 2 }, {}])
    expect(s.buckets.map((x) => x.total)).toEqual([1, 0.5, 2, 0])
    expect(s.max).toBe(2)
    expect(s.totals).toEqual({ etl: 3, ml: 0.5 })
  })

  it('starts the axis at the bucket that holds from', () => {
    const s = stackBuckets(answer({ from: '2026-12-20T12:03:00Z', to: '2026-12-20T12:11:00Z' }))
    expect(s.buckets.map((x) => new Date(x.start).toISOString())).toEqual([
      '2026-12-20T12:00:00.000Z',
      '2026-12-20T12:05:00.000Z',
      '2026-12-20T12:10:00.000Z',
    ])
  })

  it('marks the buckets a gap overlaps', () => {
    const s = stackBuckets(answer({ gaps: [{ from: '2026-12-20T12:06:00Z', to: '2026-12-20T12:11:00Z' }] }))
    expect(s.buckets.map((x) => x.gap)).toEqual([false, true, true, false])
  })

  it('tells a bucket a gap covers whole from one it covers in part', () => {
    const s = stackBuckets(answer({ gaps: [{ from: '2026-12-20T12:05:00Z', to: '2026-12-20T12:12:00Z' }] }))
    expect(s.buckets.map((x) => x.gapWhole)).toEqual([false, true, false, false])
    expect(s.buckets.map((x) => x.gap)).toEqual([false, true, true, false])
  })

  it('orders keys largest first, overhead lines then other last', () => {
    const s = stackBuckets(
      answer({
        series: [
          { key: 'other', buckets: [b('2026-12-20T12:00:00Z', 9)] },
          { key: 'overhead: idle', buckets: [b('2026-12-20T12:00:00Z', 8)] },
          { key: 'small', buckets: [b('2026-12-20T12:00:00Z', 1)] },
          { key: 'overhead: system', buckets: [b('2026-12-20T12:00:00Z', 7)] },
          { key: 'big', buckets: [b('2026-12-20T12:00:00Z', 5)] },
        ],
      }),
    )
    expect(s.keys).toEqual(['big', 'small', 'overhead: system', 'overhead: idle', 'other'])
  })

  it('folds keys past the colours into other', () => {
    const series = Array.from({ length: 10 }, (_, i) => ({ key: `k${i}`, buckets: [b('2026-12-20T12:00:00Z', 10 - i)] }))
    const s = stackBuckets(answer({ series: [...series, { key: 'other', buckets: [b('2026-12-20T12:05:00Z', 4)] }] }), 8)
    expect(s.keys).toEqual(['k0', 'k1', 'k2', 'k3', 'k4', 'k5', 'k6', 'k7', 'other'])
    expect(s.buckets[0].amounts.other).toBe(2 + 1)
    expect(s.buckets[1].amounts.other).toBe(4)
    expect(s.totals.other).toBe(7)
  })
})

describe('formatMoney', () => {
  it('shows four decimals below one unit and two from one up', () => {
    expect(formatMoney(0.0042, 'USD')).toBe('0.0042 USD')
    expect(formatMoney(2.31, 'USD')).toBe('2.31 USD')
    expect(formatMoney(1234.5, 'EUR')).toBe('1,234.50 EUR')
    expect(formatMoney(0, 'USD')).toBe('0.00 USD')
  })

  it('marks an amount that is at least, and leaves out an empty currency', () => {
    expect(formatMoney(2.31, 'USD', true)).toBe('≥ 2.31 USD')
    expect(formatMoney(0.5, '')).toBe('0.5000')
  })
})

describe('formatMachineHours', () => {
  it('rounds hours to what is worth reading', () => {
    expect(formatMachineHours(14 * 3600)).toBe('14')
    expect(formatMachineHours(5400)).toBe('1.5')
    expect(formatMachineHours(3600)).toBe('1')
    expect(formatMachineHours(60)).toBe('0.02')
    expect(formatMachineHours(0)).toBe('0')
  })
})

describe('formatUnpricedTime', () => {
  it('says hours from a hundredth of an hour, else minutes, never 0', () => {
    expect(formatUnpricedTime(14 * 3600)).toBe('14 machine-hours')
    expect(formatUnpricedTime(3600)).toBe('1 machine-hour')
    expect(formatUnpricedTime(72)).toBe('0.02 machine-hours')
    expect(formatUnpricedTime(36)).toBe('0.01 machine-hours')
    expect(formatUnpricedTime(30)).toBe('0.5 machine-minutes')
    expect(formatUnpricedTime(20)).toBe('0.33 machine-minutes')
    expect(formatUnpricedTime(0.1)).toBe('under 0.01 machine-minutes')
  })
})

describe('whollyUnpriced', () => {
  it('is a figure of no money whose time all had no price', () => {
    expect(whollyUnpriced(0, 1800, 1800)).toBe(true)
    expect(whollyUnpriced(0, 1800, 900)).toBe(false) // a price of 0 for the rest
    expect(whollyUnpriced(0.5, 1800, 1800)).toBe(false)
    expect(whollyUnpriced(0, 0, 0)).toBe(false)
  })
})

describe('pricedByList', () => {
  const g: MachineGroupCost = {
    instanceType: 'n2-standard-8',
    spot: true,
    spotLabel: 'cloud.google.com/gke-spot=true',
    zone: 'z',
    machineGroup: '',
    machines: 1,
    machineSeconds: 60,
    unpricedSeconds: 60,
    amount: 0,
  }
  const it8 = { 'node.kubernetes.io/instance-type': 'n2-standard-8' }
  it("finds an entry whose selector the group's labels satisfy", () => {
    expect(pricedByList([{ name: 'a', nodeSelector: it8, perHour: '1' }], g)).toBe(true)
    expect(pricedByList([{ name: 'a', nodeSelector: { ...it8, 'cloud.google.com/gke-spot': 'true' }, perHour: '1' }], g)).toBe(true)
  })
  it('does not count an entry of another type, spot label or an unknown label', () => {
    expect(pricedByList([{ name: 'a', nodeSelector: { 'node.kubernetes.io/instance-type': 'e2-small' }, perHour: '1' }], g)).toBe(false)
    expect(pricedByList([{ name: 'a', nodeSelector: { ...it8, 'cloud.google.com/gke-spot': 'false' }, perHour: '1' }], g)).toBe(false)
    expect(pricedByList([{ name: 'a', nodeSelector: { ...it8, pool: 'x' }, perHour: '1' }], g)).toBe(false)
    expect(pricedByList([{ name: 'a', nodeSelector: { ...it8, 'cloud.google.com/gke-spot': 'true' }, perHour: '1' }], { ...g, spot: false, spotLabel: '' })).toBe(false)
  })
})

describe('costRangeOf', () => {
  it('pairs each range with its step', () => {
    expect(['1h', '24h', '7d', '30d'].map((r) => costRangeOf(r).step)).toEqual(['1m', '5m', '1h', '1d'])
    expect(costRangeOf('nonsense').value).toBe('24h')
  })
})

describe('price entries', () => {
  const group = (over: Partial<MachineGroupCost>): MachineGroupCost => ({
    instanceType: 'e2-standard-4',
    spot: false,
    spotLabel: '',
    zone: 'europe-west1-b',
    machineGroup: '',
    machines: 1,
    machineSeconds: 3600,
    unpricedSeconds: 3600,
    amount: 0,
    ...over,
  })

  it('makes an entry for an instance type', () => {
    expect(priceDraftFor(group({}), [])).toEqual({
      name: 'e2-standard-4',
      nodeSelector: { 'node.kubernetes.io/instance-type': 'e2-standard-4' },
      perHour: '',
    })
  })

  it('adds the spot label, split at its first =', () => {
    const d = priceDraftFor(group({ spot: true, spotLabel: 'cloud.google.com/gke-spot=true' }), [])
    expect(d.name).toBe('e2-standard-4-spot')
    expect(d.nodeSelector).toEqual({ 'node.kubernetes.io/instance-type': 'e2-standard-4', 'cloud.google.com/gke-spot': 'true' })
    expect(priceDraftFor(group({ spot: true, spotLabel: 'a=b=c' }), []).nodeSelector['a']).toBe('b=c')
  })

  it('names the entry a DNS label not taken yet', () => {
    expect(entryNameOf('Standard_D4s_v3', [])).toBe('standard-d4s-v3')
    expect(entryNameOf('m5.large', ['m5-large'])).toBe('m5-large-2')
    expect(entryNameOf('', [])).toBe('machines')
    expect(entryNameOf('x'.repeat(80), []).length).toBeLessThanOrEqual(63)
  })

  it('checks a price per hour as the CRD does', () => {
    expect(perHourProblem('0.031')).toBe('')
    expect(perHourProblem('12')).toBe('')
    expect(perHourProblem('')).not.toBe('')
    expect(perHourProblem('1.1234567')).not.toBe('')
    expect(perHourProblem('-1')).not.toBe('')
    expect(perHourProblem('1e3')).not.toBe('')
  })
})
