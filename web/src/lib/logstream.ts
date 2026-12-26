// A node's log as it is written: the logs route with follow=1 answers
// server-sent events, "line" (its data the line) for each line and "end"
// when the log ends.

export interface FollowHandlers {
  line(s: string): void
  end(): void
  // The stream broke, or the server sent an error event; it is closed
  // and not made again.
  error(e: unknown): void
}

// followLogs follows the log at url (made with apiUrl) until its end, an
// error or the returned close, whichever comes first; nothing is called
// after it. A broken stream is not reconnected: EventSource would retry
// on its own, which the caller decides instead.
export function followLogs(url: string, on: FollowHandlers): () => void {
  const es = new EventSource(url)
  let done = false
  const close = () => {
    done = true
    es.close()
  }
  es.addEventListener('line', (e) => {
    if (!done) on.line((e as MessageEvent<string>).data)
  })
  es.addEventListener('end', () => {
    if (done) return
    close()
    on.end()
  })
  // The server's own error event carries its message; a broken
  // connection's carries none.
  es.addEventListener('error', (e) => {
    if (done) return
    close()
    const data = (e as MessageEvent<unknown>).data
    on.error(new Error(typeof data === 'string' && data ? data : 'the log stream broke'))
  })
  return close
}
