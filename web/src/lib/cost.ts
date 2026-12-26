// Helpers of the cost screens: the ranges the Cost tab offers, the
// stacking of GET /api/cost's series on one time axis, and the making and
// checking of price list entries.
import { dnsLabelProblem } from './names'
import type { CostAnswer, MachineGroupCost, MachinePrice } from './types'

// The ranges the Cost tab offers, each with the step its chart reads at
// (GET /api/cost's step); 24h is the default.
export const costRanges = [
  { value: '1h', label: '1h', ms: 3_600_000, step: '1m' },
  { value: '24h', label: '24h', ms: 86_400_000, step: '5m' },
  { value: '7d', label: '7d', ms: 7 * 86_400_000, step: '1h' },
  { value: '30d', label: '30d', ms: 30 * 86_400_000, step: '1d' },
] as const

export type CostRange = (typeof costRanges)[number]
export type CostRangeValue = CostRange['value']

// costRangeOf is the range named value, or the default.
export function costRangeOf(value: string): CostRange {
  return costRanges.find((r) => r.value === value) ?? costRanges[1]
}

// The length of each step the API knows, in milliseconds.
const stepMs: Record<string, number> = { '1m': 60_000, '5m': 300_000, '1h': 3_600_000, '1d': 86_400_000 }

// The keys the API gives the overhead lines when it groups by project,
// environment, pipeline or queue, and the roll-up of the rest.
export const overheadKeys = ['overhead: system', 'overhead: idle'] as const
export const otherKey = 'other'

// isOverhead reports whether key is an overhead line.
export function isOverhead(key: string): boolean {
  return (overheadKeys as readonly string[]).includes(key)
}

// StackedBucket is one step of the axis: its start (ms since the epoch),
// each key's amount in it (keys without one left out), their total,
// whether the meter missed some of its minutes, and whether it missed all
// of them (up to the end of the range).
export interface StackedBucket {
  start: number
  amounts: Record<string, number>
  seconds: Record<string, number>
  total: number
  gap: boolean
  gapWhole: boolean
}

// CostStack is an answer's series on one axis: the keys in the order they
// are stacked and listed, the buckets, each key's total amount,
// machine-seconds and unpriced machine-seconds over the range, and the
// largest bucket total.
export interface CostStack {
  keys: string[]
  buckets: StackedBucket[]
  totals: Record<string, number>
  seconds: Record<string, number>
  unpriced: Record<string, number>
  max: number
  stepMs: number
}

// stackBuckets lays the answer's series on one axis, from the step that
// holds from up to to, one bucket a step (the API sends buckets only for
// steps with rows). Keys are ordered largest total first, the overhead
// lines and other last; past maxKeys ordinary keys, the smallest are
// added into other, so that each key keeps a colour of its own. A bucket
// is marked gap when any unrecorded period overlaps it.
export function stackBuckets(answer: CostAnswer, maxKeys = 8): CostStack {
  const step = stepMs[answer.step] ?? stepMs['5m']
  const from = Date.parse(answer.from)
  const to = Date.parse(answer.to)
  const first = Math.floor(from / step) * step
  const buckets: StackedBucket[] = []
  const at = new Map<number, StackedBucket>()
  for (let t = first; t < to; t += step) {
    const b: StackedBucket = { start: t, amounts: {}, seconds: {}, total: 0, gap: false, gapWhole: false }
    buckets.push(b)
    at.set(t, b)
  }

  // Totals first, to order and fold the keys.
  const totals: Record<string, number> = {}
  const seconds: Record<string, number> = {}
  for (const s of answer.series) {
    for (const x of s.buckets) {
      totals[s.key] = addMoney(totals[s.key] ?? 0, x.amount)
      seconds[s.key] = (seconds[s.key] ?? 0) + x.machineSeconds
    }
    totals[s.key] ??= 0
    seconds[s.key] ??= 0
  }
  const plain = Object.keys(totals)
    .filter((k) => !isOverhead(k) && k !== otherKey)
    .sort((a, b) => totals[b] - totals[a] || seconds[b] - seconds[a] || a.localeCompare(b))
  const kept = plain.slice(0, maxKeys)
  const folded = new Set(plain.slice(maxKeys))
  const keyOf = (k: string) => (folded.has(k) ? otherKey : k)
  const keys = [...kept, ...overheadKeys.filter((k) => k in totals)]
  if (otherKey in totals || folded.size > 0) keys.push(otherKey)

  const outTotals: Record<string, number> = {}
  const outSeconds: Record<string, number> = {}
  const unpriced: Record<string, number> = {}
  for (const k of keys) {
    outTotals[k] = 0
    outSeconds[k] = 0
    unpriced[k] = 0
  }
  for (const s of answer.series) {
    const k = keyOf(s.key)
    for (const x of s.buckets) {
      outTotals[k] = addMoney(outTotals[k], x.amount)
      outSeconds[k] += x.machineSeconds
      unpriced[k] += x.unpricedSeconds
      const b = at.get(Math.floor(Date.parse(x.ts) / step) * step)
      if (!b) continue
      b.amounts[k] = addMoney(b.amounts[k] ?? 0, x.amount)
      b.seconds[k] = (b.seconds[k] ?? 0) + x.machineSeconds
      b.total = addMoney(b.total, x.amount)
    }
  }

  const gaps = answer.gaps.map((g) => [Date.parse(g.from), Date.parse(g.to)] as const)
  for (const b of buckets) {
    const end = Math.min(b.start + step, to)
    b.gap = gaps.some(([gf, gt]) => gf < b.start + step && gt > b.start)
    b.gapWhole = gaps.some(([gf, gt]) => gf <= b.start && gt >= end)
  }

  return { keys, buckets, totals: outTotals, seconds: outSeconds, unpriced, max: Math.max(0, ...buckets.map((b) => b.total)), stepMs: step }
}

// addMoney is a + b summed in micros, as the server sums money, so that
// no float drift shows in the figures.
export function addMoney(a: number, b: number): number {
  return (Math.round(a * 1e6) + Math.round(b * 1e6)) / 1e6
}

// whollyUnpriced reports whether a figure of amount over machineSeconds
// had no price for any of its time: it then reads "no price", not "≥
// 0.00". A figure with a price of 0 for part of its time is not. The two
// times are float sums of the same points, so they are compared within a
// billionth.
export function whollyUnpriced(amount: number, machineSeconds: number, unpricedSeconds: number): boolean {
  return amount === 0 && unpricedSeconds > 0 && machineSeconds - unpricedSeconds <= 1e-9 * machineSeconds
}

// isEmptyCost reports whether an answer holds nothing at all: no series,
// no unrecorded period and a zero summary (the meter never ran).
export function isEmptyCost(a: CostAnswer): boolean {
  return a.series.length === 0 && a.gaps.length === 0 && a.summary.amount === 0 && a.summary.machineSeconds === 0
}

// The label of the instance type every node carries; a price entry made
// from a machine group selects by it.
export const instanceTypeLabel = 'node.kubernetes.io/instance-type'

const maxLabel = 63

// entryNameOf is a price list entry name made from base (an instance
// type): a DNS label, not one of taken (a number is added when it is).
export function entryNameOf(base: string, taken: string[]): string {
  let name = base
    .toLowerCase()
    .replace(/[^a-z0-9-]+/g, '-')
    .replace(/-+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, maxLabel)
    .replace(/-+$/, '')
  if (!name) name = 'machines'
  if (!taken.includes(name)) return name
  for (let i = 2; ; i++) {
    const suffix = `-${i}`
    const candidate = name.slice(0, maxLabel - suffix.length).replace(/-+$/, '') + suffix
    if (!taken.includes(candidate)) return candidate
  }
}

// priceDraftFor is a new price list entry for a machine group no entry
// prices: it selects the group's instance type, and its spot label (split
// at the first "=") when it is spot. The price is left to the admin.
export function priceDraftFor(g: MachineGroupCost, taken: string[]): MachinePrice {
  const nodeSelector: Record<string, string> = { [instanceTypeLabel]: g.instanceType }
  if (g.spotLabel) {
    const i = g.spotLabel.indexOf('=')
    if (i < 0) nodeSelector[g.spotLabel] = ''
    else nodeSelector[g.spotLabel.slice(0, i)] = g.spotLabel.slice(i + 1)
  }
  const base = g.spot ? `${g.instanceType}-spot` : g.instanceType
  return { name: entryNameOf(base, taken), nodeSelector, perHour: '' }
}

// pricedByList reports whether an entry of machines would price group g
// from the next minute: one whose selector the labels known of g satisfy
// (its instance type, and its spot label when it has one). An entry that
// names any other label is not counted, since g's other labels are not
// known.
export function pricedByList(machines: MachinePrice[], g: MachineGroupCost): boolean {
  const labels: Record<string, string> = { [instanceTypeLabel]: g.instanceType }
  if (g.spotLabel) {
    const i = g.spotLabel.indexOf('=')
    if (i < 0) labels[g.spotLabel] = ''
    else labels[g.spotLabel.slice(0, i)] = g.spotLabel.slice(i + 1)
  }
  return machines.some((m) => {
    const sel = Object.entries(m.nodeSelector)
    return sel.length > 0 && m.nodeSelector[instanceTypeLabel] === g.instanceType && sel.every(([k, v]) => k in labels && labels[k] === v)
  })
}

// The CRD's pattern of perHour (api/v1alpha1/pricelist_types.go).
const perHourPattern = /^[0-9]{1,6}(\.[0-9]{1,6})?$/

// perHourProblem is why s cannot be a price per hour, "" when it can.
export function perHourProblem(s: string): string {
  if (s === '') return 'A price is required.'
  if (!perHourPattern.test(s)) return 'A decimal number such as 0.031: up to 6 digits, then at most 6 decimals.'
  return ''
}

// entryNameProblem is why name cannot name an entry, "" when it can.
export function entryNameProblem(name: string, others: string[]): string {
  if (name === '') return 'A name is required.'
  const p = dnsLabelProblem(name)
  if (p) return p
  if (others.includes(name)) return `Another entry is named ${name}.`
  return ''
}
