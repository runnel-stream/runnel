// The console API client: URLs relative to the app's root, same-origin
// credentials, JSON in and out (text for a pod's log), and errors as
// ApiError.

// ApiError is a non-2xx answer: its status and the server's message
// (status 0 when the console could not be reached), and the answer's body
// when it was JSON (a 504 of a Bundle write carries the revision the write
// got and its object revision; a 412 the object revision stored now).
export class ApiError extends Error {
  readonly status: number
  readonly body: unknown

  constructor(status: number, message: string, body?: unknown) {
    super(message)
    this.name = 'ApiError'
    this.status = status
    this.body = body
  }
}

// refusal reports whether e is an answer that says a write or delete did
// not happen: a client error other than not found, timeout and rate
// limit. Any other failure (a timeout, the console out of reach, a server
// error) leaves it unknown whether it happened.
export function refusal(e: unknown): boolean {
  return e instanceof ApiError && e.status >= 400 && e.status < 500 && ![404, 408, 429].includes(e.status)
}

// The longest error message kept from an answer.
const maxMessage = 500

// apiUrl resolves path (e.g. "api/projects") against the app's root, the
// page's directory. The page may sit under a path prefix (/c/<slug>/),
// which the result keeps.
export function apiUrl(path: string): string {
  return new URL(path, new URL('.', document.baseURI)).href
}

export type Method = 'GET' | 'POST' | 'PUT' | 'DELETE'

// request calls the API. A body is sent as JSON; POST and PUT always say
// application/json (the console refuses any other type for state
// changes), and a bodyless DELETE sends no type. An empty answer (202,
// 204) resolves to undefined; an answer that is not JSON rejects with an
// ApiError that quotes none of it. An abort rejects with the AbortError as
// is. init.headers are sent as well (a write's If-Match, say).
export async function request<T>(method: Method, path: string, body?: unknown, init?: { signal?: AbortSignal; headers?: Record<string, string> }): Promise<T> {
  const headers: Record<string, string> = { ...init?.headers, Accept: 'application/json' }
  if (method === 'POST' || method === 'PUT' || body !== undefined) headers['Content-Type'] = 'application/json'
  const { status, text } = await send(path, { method, headers, body: body === undefined ? undefined : JSON.stringify(body), signal: init?.signal })
  if (!text) return undefined as T
  try {
    return JSON.parse(text) as T
  } catch {
    throw new ApiError(status, 'the console answered with something that is not JSON')
  }
}

// requestText reads path as text (a pod's log): it asks for text/plain
// and resolves to the body as it is.
export async function requestText(path: string, init?: { signal?: AbortSignal }): Promise<string> {
  const { text } = await send(path, { method: 'GET', headers: { Accept: 'text/plain' }, signal: init?.signal })
  return text
}

// requestBytes reads path as bytes (a range of a stream): it asks for
// application/octet-stream and resolves to the body and the answer's
// headers. A non-2xx answer rejects with ApiError as request does.
export async function requestBytes(path: string, init?: { signal?: AbortSignal }): Promise<{ bytes: Uint8Array; headers: Headers }> {
  const res = await call(path, { method: 'GET', headers: { Accept: 'application/octet-stream' }, signal: init?.signal })
  return { bytes: new Uint8Array(await res.arrayBuffer()), headers: res.headers }
}

// send makes a same-origin, uncached call of path and reads its body; a
// non-2xx answer rejects with ApiError, a failed call with ApiError 0.
async function send(path: string, init: { method: Method; headers: Record<string, string>; body?: string; signal?: AbortSignal }): Promise<{ status: number; text: string }> {
  const res = await call(path, init)
  return { status: res.status, text: await res.text() }
}

// call makes a same-origin, uncached call of path and answers its 2xx
// response unread; a non-2xx answer rejects with ApiError, a failed call
// with ApiError 0.
async function call(path: string, init: { method: Method; headers: Record<string, string>; body?: string; signal?: AbortSignal }): Promise<Response> {
  let res: Response
  try {
    res = await fetch(apiUrl(path), { ...init, credentials: 'same-origin', cache: 'no-store' })
  } catch (e) {
    if (e instanceof DOMException && e.name === 'AbortError') throw e
    throw new ApiError(0, `the console cannot be reached: ${e instanceof Error ? e.message : String(e)}`)
  }
  if (!res.ok) throw await answerError(res)
  return res
}

// answerError reads a non-2xx answer into the ApiError it stands for: its
// status, its message and its JSON body (see errorAnswer).
export async function answerError(res: Response): Promise<ApiError> {
  const text = await res.text()
  if (isPage(res.headers.get('Content-Type'), text)) return new ApiError(res.status, pageMessage(res.status, text))
  const { message, body } = errorAnswer(text)
  return new ApiError(res.status, message || `HTTP ${res.status}`, body)
}

// isPage reports whether an error answer is an HTML page: one a proxy in
// front of the console wrote (a gateway's 502, a sign-in page), never the
// console. Its markup is not a message to show.
function isPage(contentType: string | null, text: string): boolean {
  return (contentType ?? '').toLowerCase().includes('text/html') || /^\s*<(!doctype|html)[\s>]/i.test(text)
}

// pageMessage is what is shown for a page: its status and its title, as
// text, when it has one.
function pageMessage(status: number, text: string): string {
  const title = /<title[^>]*>([^<]*)<\/title>/i.exec(text)?.[1].replace(/\s+/g, ' ').trim()
  return title ? `HTTP ${status}: ${title.slice(0, 120)}` : `HTTP ${status}`
}

// errorAnswer reads an error answer: its message, the {"error"} when it
// is one (as the console writes them), else its text, trimmed and cut;
// and its body when it is JSON.
function errorAnswer(text: string): { message: string; body?: unknown } {
  let msg = text
  let body: unknown
  try {
    body = JSON.parse(text)
    if (body && typeof body === 'object' && typeof (body as { error?: unknown }).error === 'string') msg = (body as { error: string }).error
  } catch {
    // plain text
  }
  return { message: msg.trim().slice(0, maxMessage), body }
}
