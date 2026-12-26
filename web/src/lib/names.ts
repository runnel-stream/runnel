// Names the cluster accepts. Projects, environments and node classes are
// DNS-1123 labels, as the Project CRD's pattern checks them; Secrets,
// Pipelines and Queues are DNS-1123 subdomains (the console API's
// isSubdomain); a Secret's keys are ConfigMap keys.

const maxLabel = 63
const maxSubdomain = 253
const maxKey = 253

// The engine's rule for output port names (PortNamePattern in
// internal/pipeline/resolve.go): a plain word of at most 63 characters.
const portNamePattern = /^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$/
const maxPort = 63

// dnsLabelProblem is why name is not a DNS label, "" when it is one (an
// empty name is the caller's to refuse).
export function dnsLabelProblem(name: string): string {
  if (name === '') return ''
  if (name.length > maxLabel) return `At most ${maxLabel} characters (this is ${name.length}).`
  if (!/^[a-z0-9-]+$/.test(name)) return 'Only lowercase letters, digits and "-".'
  if (name.startsWith('-') || name.endsWith('-')) return 'Must start and end with a letter or digit.'
  return ''
}

// dnsSubdomainProblem is why name is not a DNS subdomain: dot-separated
// parts, each starting and ending with a letter or digit; "" when it is
// one (or empty).
export function dnsSubdomainProblem(name: string): string {
  if (name === '') return ''
  if (name.length > maxSubdomain) return `At most ${maxSubdomain} characters (this is ${name.length}).`
  if (!/^[a-z0-9.-]+$/.test(name)) return 'Only lowercase letters, digits, "-" and ".".'
  if (name.split('.').some((part) => !/^[a-z0-9]([a-z0-9-]*[a-z0-9])?$/.test(part))) {
    return 'Each part between dots must start and end with a letter or digit.'
  }
  return ''
}

// secretKeyProblem is why key cannot be a key of a Secret's data; "" when
// it can (or is empty).
export function secretKeyProblem(key: string): string {
  if (key === '') return ''
  if (key.length > maxKey) return `At most ${maxKey} characters (this is ${key.length}).`
  if (!/^[-._a-zA-Z0-9]+$/.test(key)) return 'Only letters, digits, "-", "_" and ".".'
  if (key === '.' || key === '..') return 'A key is not "." or "..".'
  return ''
}

// portNameProblem is why name cannot name an output port, "" when it can.
// An empty name is refused here: a port needs one.
export function portNameProblem(name: string): string {
  if (name === '') return 'A port needs a name.'
  if (portNamePattern.test(name)) return ''
  if (name.length > maxPort) return `At most ${maxPort} characters (this is ${name.length}).`
  return 'Only letters, digits, "_" and "-", starting with a letter or digit.'
}

// A label's name part, and its value when not empty (Kubernetes'
// qualified name and label value): letters, digits, "-", "_" and ".",
// starting and ending with a letter or digit, at most 63 characters.
const labelPart = /^[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$/
const maxLabelPart = 63
const labelPartRule = 'must start and end with a letter or digit, with only letters, digits, "-", "_" and "." between'

// labelKeyProblem is why key cannot be a label key: an optional DNS
// subdomain prefix and "/", then a name; "" when it can (or is empty).
export function labelKeyProblem(key: string): string {
  if (key === '') return ''
  const parts = key.split('/')
  if (parts.length > 2) return 'At most one "/".'
  const name = parts[parts.length - 1]
  if (parts.length === 2) {
    if (parts[0] === '') return 'The prefix before "/" is empty.'
    const p = dnsSubdomainProblem(parts[0])
    if (p) return `The prefix: ${p}`
    if (name === '') return 'The name after "/" is empty.'
  }
  if (name.length > maxLabelPart) return `The name part has at most ${maxLabelPart} characters (this is ${name.length}).`
  if (!labelPart.test(name)) return `The name part ${labelPartRule}.`
  return ''
}

// labelValueProblem is why value cannot be a label value; "" when it can.
// An empty value is allowed.
export function labelValueProblem(value: string): string {
  if (value === '') return ''
  if (value.length > maxLabelPart) return `At most ${maxLabelPart} characters (this is ${value.length}).`
  if (!labelPart.test(value)) return `A value ${labelPartRule}.`
  return ''
}

// The CRD's pattern of every duration field (DurationPattern in
// api/v1alpha1), its longest text, and the longest duration a Go
// time.Duration holds, in seconds (the CEL rule "must be a duration that
// fits in 2562047h"). The pipeline settings and the queue form share them.
const durationPattern = /^(0|([0-9]+(\.[0-9]+)?(ns|us|µs|μs|ms|s|m|h))+)$/
const maxDurationText = 64
const maxDurationSeconds = 9223372036.854775807

const unitSeconds: Record<string, number> = { ns: 1e-9, us: 1e-6, µs: 1e-6, μs: 1e-6, ms: 1e-3, s: 1, m: 60, h: 3600 }

// durationSeconds is a duration that matches durationPattern, in seconds.
export function durationSeconds(text: string): number {
  let total = 0
  for (const m of text.matchAll(/([0-9]+(?:\.[0-9]+)?)(ns|us|µs|μs|ms|s|m|h)/g)) total += Number(m[1]) * unitSeconds[m[2]]
  return total
}

// durationProblem is why text is not a duration the CRD takes; "" when it
// is one (or empty).
export function durationProblem(text: string): string {
  if (text === '') return ''
  if (text.length > maxDurationText) return `At most ${maxDurationText} characters (this is ${text.length}).`
  if (!durationPattern.test(text)) return 'A duration such as 90s, 1h30m or 0; units ns, us, ms, s, m, h (no days).'
  if (durationSeconds(text) > maxDurationSeconds) return 'At most 2562047h.'
  return ''
}
