// Downloading a pipeline as YAML. The text is the object a save sends
// (putBody): no status, metadata only name, labels and annotations.
import { putBody } from './editor'
import type { Doc } from './pipelineDoc'

// toYaml is d as a YAML document that every reader takes the same way,
// by construction rather than by guessing each reader's rules (kubectl's
// sigs.k8s.io/yaml and yaml.v3 resolve more plain scalars as numbers than
// the YAML 1.1 schema says). Block style, two-space indents, and:
// - every string value is double-quoted on one line, with escapes for
//   what is not printable (see quote): a string in every YAML version;
// - a key is plain only when it is a plain word that no reader takes for
//   a boolean or null (plainKey); else it is quoted the same way;
// - numbers, booleans and null are written as JSON writes them;
// - no anchors, aliases, tags, directives or document markers: an object
//   used twice is written twice.
// It calls no parser; it throws only for a document nested deeper than
// MAX_DEPTH.
export function toYaml(d: Doc): string {
  const body = putBody(d, false)
  // apiVersion, kind and metadata first, as people write them.
  const ordered = Object.assign({ apiVersion: body.apiVersion, kind: body.kind, metadata: body.metadata }, body)
  const lines: string[] = []
  block(ordered, 0, 1, lines)
  return lines.join('\n') + '\n'
}

// The plain words some reader takes for a boolean or null (YAML 1.1 and
// the Go readers), compared without case.
const RESERVED_KEYS = new Set(['y', 'n', 'yes', 'no', 'on', 'off', 'true', 'false', 'null'])

function plainKey(k: string): boolean {
  return /^[A-Za-z][A-Za-z0-9_-]*$/.test(k) && !RESERVED_KEYS.has(k.toLowerCase())
}

const isObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v)

// The deepest nesting toYaml writes; deeper is refused, not written.
export const MAX_DEPTH = 1000

// The longest key written in the implicit form ("key: value"): YAML
// limits an implicit key to 1024 characters; a longer one is written in
// the explicit form ("? key" then ": value").
const MAX_IMPLICIT_KEY = 1024

// block appends to lines the lines of v, a non-empty object or array, at
// indent; depth is how deep v is. Loops, not spreads: an array of any
// length is written without growing the stack.
function block(v: unknown, indent: number, depth: number, lines: string[]): void {
  if (depth > MAX_DEPTH) throw new Error('too deeply nested to write as YAML')
  const pad = ' '.repeat(indent)
  if (Array.isArray(v)) {
    for (const item of v) {
      const it = item === undefined ? null : item
      if (isComposite(it)) {
        // The item's own lines, one level in, its first line after "- ".
        const start = lines.length
        block(it, indent + 2, depth + 1, lines)
        lines[start] = pad + '- ' + lines[start].slice(indent + 2)
      } else lines.push(`${pad}- ${scalar(it)}`)
    }
    return
  }
  for (const [k, val] of Object.entries(v as Record<string, unknown>)) {
    if (val === undefined) continue
    const key = plainKey(k) ? k : quote(k)
    const composite = isComposite(val)
    if (key.length > MAX_IMPLICIT_KEY) {
      lines.push(`${pad}? ${key}`)
      if (composite) {
        lines.push(`${pad}:`)
        block(val, indent + 2, depth + 1, lines)
      } else lines.push(`${pad}: ${scalar(val)}`)
    } else if (composite) {
      lines.push(`${pad}${key}:`)
      block(val, indent + 2, depth + 1, lines)
    } else lines.push(`${pad}${key}: ${scalar(val)}`)
  }
}

// isComposite reports whether v is written as a block of its own: a
// non-empty object or array (empty ones are {} and []).
function isComposite(v: unknown): boolean {
  if (Array.isArray(v)) return v.length > 0
  return isObject(v) && Object.values(v).some((x) => x !== undefined)
}

function scalar(v: unknown): string {
  if (v === null || v === undefined) return 'null'
  if (typeof v === 'boolean') return v ? 'true' : 'false'
  // JSON's form (123, 1.5, 1e+21, 1e-7) reads as the same number in YAML
  // 1.1, 1.2 and the Go readers; a document from JSON holds no NaN or
  // Infinity, which would read null here as in JSON.
  if (typeof v === 'number') return Number.isFinite(v) ? JSON.stringify(v) : 'null'
  if (typeof v === 'string') return quote(v)
  if (Array.isArray(v)) return '[]'
  if (isObject(v)) return '{}'
  // Not JSON (a bigint, a function): written as its text, quoted.
  return quote(String(v))
}

// quote is s as a YAML double-quoted scalar on one line: a backslash
// before " and \, the short escapes for tab, line feed and carriage
// return, and a \u escape for every other C0 or C1 control character,
// DEL, U+2028, U+2029, U+FEFF, U+FFFE and U+FFFF, so the file is
// printable text only. A lone surrogate, which no escape can carry to the
// Go readers (they refuse \uD800), is written as U+FFFD; a valid pair
// stays the character it encodes.
function quote(s: string): string {
  let out = '"'
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i)
    if (c === 0x22) out += '\\"'
    else if (c === 0x5c) out += '\\\\'
    else if (c === 0x09) out += '\\t'
    else if (c === 0x0a) out += '\\n'
    else if (c === 0x0d) out += '\\r'
    else if (c < 0x20 || (c >= 0x7f && c <= 0x9f) || c === 0x2028 || c === 0x2029 || c === 0xfeff || c === 0xfffe || c === 0xffff) out += hex(c)
    else if (c >= 0xd800 && c <= 0xdbff) {
      const next = s.charCodeAt(i + 1)
      if (next >= 0xdc00 && next <= 0xdfff) {
        out += s[i] + s[i + 1]
        i++
      } else out += REPLACEMENT
    } else if (c >= 0xdc00 && c <= 0xdfff) out += REPLACEMENT
    else out += s[i]
  }
  return out + '"'
}

// U+FFFD, written raw in place of a lone surrogate.
const REPLACEMENT = '\uFFFD'

function hex(c: number): string {
  return '\\u' + c.toString(16).toUpperCase().padStart(4, '0')
}

// yamlFileName is the file a pipeline downloads as. name is a pipeline's
// name, a DNS subdomain: nothing in it needs escaping.
export function yamlFileName(name: string): string {
  return `${name}.pipeline.yaml`
}

// How long a download's Blob URL stays valid: long enough for the browser
// to have read it.
export const REVOKE_AFTER_MS = 60_000

// downloadText saves text as a file named filename: through a Blob URL
// and a temporary anchor, the URL revoked once the click is handled.
export function downloadText(filename: string, text: string): void {
  const url = URL.createObjectURL(new Blob([text], { type: 'application/yaml;charset=utf-8' }))
  const a = document.createElement('a')
  a.href = url
  a.download = filename
  a.rel = 'noopener'
  a.style.display = 'none'
  document.body.appendChild(a)
  try {
    a.click()
  } finally {
    a.remove()
    // Revoked once the browser has surely read it.
    setTimeout(() => URL.revokeObjectURL(url), REVOKE_AFTER_MS)
  }
}
