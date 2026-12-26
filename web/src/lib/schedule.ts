// Display helpers of Schedules: a time in a Schedule's own time zone, and
// the time zones the editor offers. The browser parses no cron: fire
// times come from the console (POST /api/schedules/preview, the
// Schedule's status).
import { formatTime } from './format'

const dash = '—'

// offsetText is a zone name of Intl's longOffset form ("GMT+01:00",
// "GMT") as "+01:00".
function offsetText(name: string): string {
  const o = name.replace(/^GMT/, '')
  return o === '' ? '+00:00' : o
}

// zonedTime is the instant iso (RFC 3339) as it reads in timeZone (an
// IANA name; empty means UTC), to the minute, with the zone's offset then:
// "2026-12-17 02:00 +01:00". A zone this browser does not know falls back
// to iso's own offset, and failing that to local time.
export function zonedTime(iso: string | undefined, timeZone: string): string {
  if (!iso) return dash
  const d = new Date(iso)
  if (Number.isNaN(d.getTime())) return dash
  try {
    const parts = new Intl.DateTimeFormat('en-US', {
      timeZone: timeZone || 'UTC',
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      hourCycle: 'h23',
      timeZoneName: 'longOffset',
    }).formatToParts(d)
    const p = Object.fromEntries(parts.map((x) => [x.type, x.value]))
    return `${p.year}-${p.month}-${p.day} ${p.hour}:${p.minute} ${offsetText(p.timeZoneName ?? '')}`
  } catch {
    const m = /^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2})(?::\d{2}(?:\.\d+)?)?(Z|[+-]\d{2}:\d{2})$/.exec(iso)
    if (m) return `${m[1]} ${m[2]} ${m[3] === 'Z' ? '+00:00' : m[3]}`
    return formatTime(d)
  }
}

// browserTimeZone is this browser's IANA time zone; "" when unknown.
export function browserTimeZone(): string {
  try {
    return Intl.DateTimeFormat().resolvedOptions().timeZone ?? ''
  } catch {
    return ''
  }
}

// timeZoneChoices are the IANA zones the platform knows, the browser's
// own and UTC first; empty when the platform cannot list them (the editor
// then offers a plain text field).
export function timeZoneChoices(): string[] {
  const list = (Intl as { supportedValuesOf?: (key: string) => string[] }).supportedValuesOf
  if (typeof list !== 'function') return []
  let zones: string[]
  try {
    zones = list('timeZone')
  } catch {
    return []
  }
  const first = [browserTimeZone(), 'UTC'].filter((z, i, a) => z !== '' && a.indexOf(z) === i)
  return [...first, ...zones.filter((z) => !first.includes(z))]
}

// skipReasons are the words a skip reason is shown as.
export const skipReasons: Record<string, string> = {
  MissedDeadline: 'missed deadline',
  PreviousRunning: 'previous run still running',
}
