import { JsonEditor } from './JsonEditor'

// pretty is v as indented JSON; a string that is JSON is re-indented, any
// other string is shown as it is.
export function pretty(v: unknown): string {
  if (typeof v === 'string') {
    try {
      return JSON.stringify(JSON.parse(v), null, 2)
    } catch {
      return v
    }
  }
  return JSON.stringify(v, null, 2) ?? ''
}

// JsonView shows a value as pretty-printed, highlighted, read-only JSON.
export function JsonView({ value, label, minHeight, className }: { value: unknown; label: string; minHeight?: string; className?: string }) {
  return <JsonEditor value={pretty(value)} readOnly label={label} minHeight={minHeight} className={className} />
}
