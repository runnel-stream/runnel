// Lines of a stream read by byte range: a page of bytes split into whole
// lines, each with its offset in the stream. Only whole lines are decoded,
// so a character split across two pages is never decoded in halves.

// The bytes one range read asks for.
export const pageBytes = 262144

// The longest line shown whole; a longer one is shown cut.
export const maxLineBytes = pageBytes

export interface StreamLine {
  offset: number // byte offset of the line's first byte in the stream
  size: number // bytes of the line, without its newline
  text: string // decoded; `base64:<…>` when the bytes are not valid UTF-8; the first maxLineBytes when cut
  cut?: boolean // the line is longer than maxLineBytes; text is its beginning
}

const lf = 0x0a

// decodeLines splits bytes (which begin at stream offset base) into whole
// lines. atLineStart says bytes[0] begins a line; when it does not,
// everything up to and including the first LF is skipped. final says no
// more bytes follow, so a last piece without LF is a line. next is the
// stream offset of the first byte not consumed: the start of an unfinished
// last line, or base+bytes.length. A piece of maxLineBytes or more without
// LF is returned as one cut line and consumed.
export function decodeLines(bytes: Uint8Array, base: number, opts: { atLineStart: boolean; final: boolean }): { lines: StreamLine[]; next: number } {
  const lines: StreamLine[] = []
  let pos = 0
  if (!opts.atLineStart) {
    const i = bytes.indexOf(lf)
    if (i < 0) return { lines, next: base + bytes.length }
    pos = i + 1
  }
  while (pos < bytes.length) {
    const j = bytes.indexOf(lf, pos)
    if (j < 0) {
      const rest = bytes.length - pos
      if (!opts.final && rest < maxLineBytes) break
      lines.push(line(bytes.subarray(pos), base + pos, opts.final ? rest > maxLineBytes : true))
      pos = bytes.length
      break
    }
    lines.push(line(bytes.subarray(pos, j), base + pos, j - pos > maxLineBytes))
    pos = j + 1
  }
  return { lines, next: base + pos }
}

// line makes the line of b at offset; a cut one keeps its first
// maxLineBytes, less a character the cut splits.
function line(b: Uint8Array, offset: number, cut: boolean): StreamLine {
  if (!cut) return { offset, size: b.length, text: decode(b) }
  return { offset, size: b.length, text: decode(whole(b.subarray(0, maxLineBytes))), cut: true }
}

// whole drops a last character of b that is not all there.
function whole(b: Uint8Array): Uint8Array {
  let i = b.length - 1
  while (i >= 0 && b.length - i < 4 && (b[i] & 0xc0) === 0x80) i--
  if (i < 0) return b
  const lead = b[i]
  const need = lead >= 0xf0 ? 4 : lead >= 0xe0 ? 3 : lead >= 0xc0 ? 2 : 1
  return b.length - i < need ? b.subarray(0, i) : b
}

const utf8 = new TextDecoder('utf-8', { fatal: true })

// decode gives b as text, or as base64: when it is not valid UTF-8.
function decode(b: Uint8Array): string {
  try {
    return utf8.decode(b)
  } catch {
    return 'base64:' + base64(b)
  }
}

function base64(b: Uint8Array): string {
  let s = ''
  for (let i = 0; i < b.length; i += 0x8000) s += String.fromCharCode(...b.subarray(i, i + 0x8000))
  return btoa(s)
}
