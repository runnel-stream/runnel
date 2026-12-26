// Display formats for sizes, durations and times.
import { format } from 'date-fns'

const dash = '—'

type TimeLike = string | number | Date | null | undefined

// toDate is t as a Date; null for nothing or a time that does not parse.
function toDate(t: TimeLike): Date | null {
  if (t === null || t === undefined || t === '') return null
  const d = t instanceof Date ? t : new Date(t)
  return Number.isNaN(d.getTime()) ? null : d
}

// 1024-based, as the run summary writes them (formatBytes in
// internal/history/build.go).
const units = ['B', 'KB', 'MB', 'GB', 'TB', 'PB']

// formatBytes is n bytes in 1024-based units: "512 B", "1.5 KB", "10 MB"
// (one decimal below 10 of a unit).
export function formatBytes(n: number): string {
  if (!Number.isFinite(n) || n < 1024) return `${Number.isFinite(n) ? Math.max(0, Math.round(n)) : 0} B`
  let i = 0
  let v = n
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024
    i++
  }
  return `${v < 10 ? v.toFixed(1) : Math.round(v)} ${units[i]}`
}

// formatRate is a rate in bytes per second: "340 KB/s".
export function formatRate(bytesPerSecond: number): string {
  return formatBytes(bytesPerSecond) + '/s'
}

// formatDuration is the time from start to end (now when end is empty),
// in its two largest units: "45s", "3m 12s", "2h 5m", "3d 4h".
export function formatDuration(start: TimeLike, end?: TimeLike): string {
  const s = toDate(start)
  if (!s) return dash
  const e = toDate(end) ?? new Date()
  let secs = Math.max(0, Math.floor((e.getTime() - s.getTime()) / 1000))
  const d = Math.floor(secs / 86400)
  secs -= d * 86400
  const h = Math.floor(secs / 3600)
  secs -= h * 3600
  const m = Math.floor(secs / 60)
  secs -= m * 60
  if (d > 0) return `${d}d ${h}h`
  if (h > 0) return `${h}h ${m}m`
  if (m > 0) return `${m}m ${secs}s`
  return `${secs}s`
}

// formatTime is t in local time, to the second: "2026-01-02 03:04:05".
export function formatTime(t: TimeLike): string {
  const d = toDate(t)
  return d ? format(d, 'yyyy-MM-dd HH:mm:ss') : dash
}

// formatAgo is how long before now t was: "just now", "30s ago", "5m ago",
// "3h ago", "2d ago".
export function formatAgo(t: TimeLike, now: Date = new Date()): string {
  const d = toDate(t)
  if (!d) return dash
  const secs = Math.floor((now.getTime() - d.getTime()) / 1000)
  if (secs < 5) return 'just now'
  if (secs < 60) return `${secs}s ago`
  if (secs < 3600) return `${Math.floor(secs / 60)}m ago`
  if (secs < 86400) return `${Math.floor(secs / 3600)}h ago`
  return `${Math.floor(secs / 86400)}d ago`
}

// formatCores is a CPU rate in cores: "0 cores", "0.25 cores", "1 core",
// "12 cores" (two decimals below 10, trailing zeros dropped); below 0.01
// two significant digits, so an idle container reads "0.0042 cores", not
// "0 cores".
export function formatCores(n: number): string {
  const v = Number.isFinite(n) ? Math.max(0, n) : 0
  const s = v >= 10 ? String(Math.round(v)) : v > 0 && v < 0.01 ? v.toLocaleString('en-US', { maximumSignificantDigits: 2 }) : String(Number(v.toFixed(2)))
  return `${s} ${s === '1' ? 'core' : 'cores'}`
}

// formatPercent is a whole percentage: "87 %".
export function formatPercent(n: number): string {
  return `${Number.isFinite(n) ? Math.round(n) : 0} %`
}

// formatMoney is an amount of currency: two decimals from one unit up
// ("2.31 USD", "1,234.50 USD"), four below ("0.0042 USD"), zero as
// "0.00". atLeast marks an amount that leaves out unpriced time ("≥ ").
// An empty currency (no price ever set) is left out.
export function formatMoney(amount: number, currency: string, atLeast = false): string {
  const v = Number.isFinite(amount) ? amount : 0
  const digits = v === 0 || Math.abs(v) >= 1 ? 2 : 4
  const n = v.toLocaleString('en-US', { minimumFractionDigits: digits, maximumFractionDigits: digits })
  return `${atLeast ? '≥ ' : ''}${n}${currency ? ` ${currency}` : ''}`
}

// formatMachineHours is machine-seconds as hours: whole from 10 up ("14"),
// one decimal from 1 ("1.5"), two below ("0.02"), trailing zeros dropped.
export function formatMachineHours(seconds: number): string {
  const h = Number.isFinite(seconds) ? Math.max(0, seconds) / 3600 : 0
  if (h >= 10) return Math.round(h).toLocaleString('en-US')
  return String(Number(h.toFixed(h >= 1 ? 1 : 2)))
}

// formatUnpricedTime is machine-seconds without a price as the unpriced
// note says them: machine-hours from a hundredth of an hour ("14
// machine-hours", "0.02 machine-hours"), else machine-minutes to two
// decimals ("0.5 machine-minutes"); never "0", which would contradict the
// "at least" marks the note explains.
export function formatUnpricedTime(seconds: number): string {
  const s = Number.isFinite(seconds) ? Math.max(0, seconds) : 0
  if (s / 3600 >= 0.01) {
    const h = formatMachineHours(s)
    return `${h} ${h === '1' ? 'machine-hour' : 'machine-hours'}`
  }
  const m = Number((s / 60).toFixed(2))
  if (m === 0) return 'under 0.01 machine-minutes'
  return `${m} ${m === 1 ? 'machine-minute' : 'machine-minutes'}`
}
