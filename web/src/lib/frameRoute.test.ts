import { afterEach, describe, expect, it, vi } from 'vitest'
import { startFrameRoute } from './frameRoute'

// A stand-in for the framed console's window: its own hash, a parent to
// post to, and the listeners startFrameRoute adds.
function fakeWindow(hash: string, framed = true) {
  const listeners: Record<string, ((e: unknown) => void)[]> = {}
  const parent = { postMessage: vi.fn() }
  const win = {
    location: { hash },
    addEventListener: (type: string, fn: (e: unknown) => void) => void (listeners[type] ??= []).push(fn),
    removeEventListener: (type: string, fn: (e: unknown) => void) => {
      listeners[type] = (listeners[type] ?? []).filter((f) => f !== fn)
    },
    parent: undefined as unknown,
  }
  win.parent = framed ? parent : win
  const fire = (type: string, e: unknown = {}) => (listeners[type] ?? []).forEach((fn) => fn(e))
  return { win: win as unknown as Window, parent, fire, raw: win }
}

afterEach(() => vi.restoreAllMocks())

describe('startFrameRoute', () => {
  it('does nothing when the console is not framed', () => {
    const { win, parent, fire } = fakeWindow('#/projects', false)
    startFrameRoute(win)
    fire('hashchange')
    expect(parent.postMessage).not.toHaveBeenCalled()
  })

  it('tells the parent its route at the start and on each change', () => {
    const { win, parent, fire, raw } = fakeWindow('#/projects/demo/dev')
    startFrameRoute(win)
    expect(parent.postMessage).toHaveBeenLastCalledWith({ runnel: 'route', hash: '#/projects/demo/dev' }, '*')
    raw.location.hash = '#/cluster/rills'
    fire('hashchange')
    expect(parent.postMessage).toHaveBeenLastCalledWith({ runnel: 'route', hash: '#/cluster/rills' }, '*')
  })

  it('reports the home route when the address has no hash', () => {
    const { win, parent } = fakeWindow('')
    startFrameRoute(win)
    expect(parent.postMessage).toHaveBeenLastCalledWith({ runnel: 'route', hash: '#/' }, '*')
  })

  it('goes where its parent says', () => {
    const { win, parent, fire, raw } = fakeWindow('#/')
    startFrameRoute(win)
    fire('message', { source: parent, data: { runnel: 'navigate', hash: '#/projects/demo/dev?tab=runs' } })
    expect(raw.location.hash).toBe('#/projects/demo/dev?tab=runs')
  })

  it('ignores a message that is not its parent\'s, or not a route', () => {
    const { win, parent, fire, raw } = fakeWindow('#/')
    startFrameRoute(win)
    const stay = (e: unknown) => {
      fire('message', e)
      expect(raw.location.hash).toBe('#/')
    }
    stay({ source: {}, data: { runnel: 'navigate', hash: '#/projects' } })
    stay({ source: null, data: { runnel: 'navigate', hash: '#/projects' } })
    stay({ source: parent, data: { runnel: 'navigate', hash: 'https://example.com/' } })
    stay({ source: parent, data: { runnel: 'navigate', hash: 'javascript:alert(1)' } })
    stay({ source: parent, data: { runnel: 'navigate', hash: '#projects' } })
    stay({ source: parent, data: { runnel: 'navigate', hash: '#/' + 'a'.repeat(2048) } })
    stay({ source: parent, data: { runnel: 'navigate', hash: 7 } })
    stay({ source: parent, data: { runnel: 'route', hash: '#/projects' } })
    stay({ source: parent, data: 'navigate' })
    stay({ source: parent, data: null })
  })

  it('stops when told', () => {
    const { win, parent, fire } = fakeWindow('#/')
    const stop = startFrameRoute(win)
    parent.postMessage.mockClear()
    stop()
    fire('hashchange')
    expect(parent.postMessage).not.toHaveBeenCalled()
  })
})
