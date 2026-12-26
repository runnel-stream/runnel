// The console's route, shared with the page that frames it. Behind the
// Runnel platform the console runs in a frame on another origin, so its
// hash route never reaches the address bar; the two pages tell each other:
//
//   console -> parent  {runnel: 'route', hash: '#/…'}     at the start and on each change
//   parent -> console  {runnel: 'navigate', hash: '#/…'}  go there (a link opened, back/forward)
//
// The route goes out to any origin ('*'): the console cannot know its
// framer's, and it is framed only by the origin its frame-ancestors policy
// names (none at all when served directly). A navigate is taken only from
// the parent window, and only as a hash route: all it can do is what the
// framer could do anyway by setting the frame's address.

const maxHash = 2048

function isRoute(hash: unknown): hash is string {
  return typeof hash === 'string' && hash.startsWith('#/') && hash.length <= maxHash
}

// isFramed says whether another page frames the console: the platform's,
// which shows the Runnel mark itself.
export function isFramed(win: Window = window): boolean {
  return !!win.parent && win.parent !== win
}

// tellRoute tells the framing page the console's route; unframed, it does
// nothing. The router changes the route through the History API, which
// fires no hashchange: FrameRoute calls this on each of its changes.
export function tellRoute(win: Window = window): void {
  const parent = win.parent
  if (!parent || parent === win) return
  const hash = win.location.hash || '#/'
  if (isRoute(hash)) parent.postMessage({ runnel: 'route', hash }, '*')
}

// startFrameRoute starts the exchange when win is framed, and returns the
// function that stops it.
export function startFrameRoute(win: Window = window): () => void {
  const parent = win.parent
  if (!parent || parent === win) return () => {}

  const tell = () => tellRoute(win)
  const hear = (e: MessageEvent) => {
    if (e.source !== parent) return
    const data: unknown = e.data
    if (typeof data !== 'object' || data === null) return
    const { runnel, hash } = data as { runnel?: unknown; hash?: unknown }
    if (runnel !== 'navigate' || !isRoute(hash)) return
    if (win.location.hash !== hash) win.location.hash = hash
  }
  win.addEventListener('hashchange', tell)
  win.addEventListener('message', hear)
  tell()
  return () => {
    win.removeEventListener('hashchange', tell)
    win.removeEventListener('message', hear)
  }
}
