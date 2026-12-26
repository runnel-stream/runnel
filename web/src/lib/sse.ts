// A reader of event streams answered to a POST (a registry's scan), which
// EventSource cannot make: it only GETs.
import { ApiError, answerError, apiUrl } from './api'

export interface EventStreamHandlers {
  // event is called once per event, in the order sent, with its name and
  // its data parsed as JSON.
  event(name: string, data: unknown): void
}

function aborted(): DOMException {
  return new DOMException('aborted', 'AbortError')
}

// postEventStream POSTs to path, with no body, and reads the answer as an
// event stream: frames end with a blank line, each with an "event:" line
// (default "message") and "data:" lines holding JSON; lines end with LF,
// CRLF or a lone CR. It resolves when the stream ends, whether or not a
// last event said it was done; a caller that waits for one must treat its
// absence as the stream cut short.
//
// A non-2xx answer rejects with the ApiError request() would give; a
// failed call with ApiError 0; data that is not JSON with ApiError 0. An
// abort rejects with an AbortError, and no event is delivered after it.
export async function postEventStream(path: string, handlers: EventStreamHandlers, opts?: { signal?: AbortSignal }): Promise<void> {
  const signal = opts?.signal
  let res: Response
  try {
    res = await fetch(apiUrl(path), {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'text/event-stream' },
      credentials: 'same-origin',
      cache: 'no-store',
      signal,
    })
  } catch (e) {
    if (e instanceof DOMException && e.name === 'AbortError') throw e
    throw new ApiError(0, `the console cannot be reached: ${e instanceof Error ? e.message : String(e)}`)
  }
  if (!res.ok) throw await answerError(res)
  if (!res.body) throw new ApiError(0, 'the console answered with no event stream')

  const reader = res.body.getReader()
  const stop = () => void reader.cancel().catch(() => {})
  signal?.addEventListener('abort', stop)
  const decoder = new TextDecoder()
  let buf = ''
  // A CR ended the text read so far: an LF starting the next is part of
  // the same line ending.
  let afterCR = false
  let done = false
  try {
    for (;;) {
      if (signal?.aborted) throw aborted()
      let chunk: ReadableStreamReadResult<Uint8Array>
      try {
        chunk = await reader.read()
      } catch (e) {
        if (signal?.aborted) throw aborted()
        throw new ApiError(0, `the event stream broke: ${e instanceof Error ? e.message : String(e)}`)
      }
      if (signal?.aborted) throw aborted()
      if (chunk.done) {
        done = true
        // A frame not ended by a blank line is dropped, as EventSource
        // does.
        return
      }
      let text = decoder.decode(chunk.value, { stream: true })
      if (text === '') continue
      if (afterCR && text.startsWith('\n')) text = text.slice(1)
      afterCR = text.endsWith('\r')
      // Every line ending (CRLF, CR or LF) is read as LF.
      buf += text.replace(/\r\n?/g, '\n')
      let end: number
      while ((end = buf.indexOf('\n\n')) >= 0) {
        const frame = buf.slice(0, end)
        buf = buf.slice(end + 2)
        dispatch(frame, handlers, signal)
      }
    }
  } finally {
    signal?.removeEventListener('abort', stop)
    if (!done) stop()
  }
}

// dispatch reads one frame and hands its event over; a frame with no data
// (a comment) is skipped.
function dispatch(frame: string, handlers: EventStreamHandlers, signal: AbortSignal | undefined) {
  let name = 'message'
  const data: string[] = []
  for (const line of frame.split('\n')) {
    if (line === '' || line.startsWith(':')) continue
    const colon = line.indexOf(':')
    const field = colon < 0 ? line : line.slice(0, colon)
    let value = colon < 0 ? '' : line.slice(colon + 1)
    if (value.startsWith(' ')) value = value.slice(1)
    if (field === 'event') name = value
    else if (field === 'data') data.push(value)
  }
  if (data.length === 0) return
  let parsed: unknown
  try {
    parsed = JSON.parse(data.join('\n'))
  } catch {
    throw new ApiError(0, `the console sent a ${name} event whose data is not JSON`)
  }
  if (signal?.aborted) throw aborted()
  handlers.event(name, parsed)
}
