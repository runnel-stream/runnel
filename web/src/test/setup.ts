import '@testing-library/jest-dom/vitest'
import { cleanup } from '@testing-library/react'
import { afterEach } from 'vitest'

// jsdom lacks what Radix's menus and selects call on open.
if (!Element.prototype.hasPointerCapture) {
  Element.prototype.hasPointerCapture = () => false
  Element.prototype.setPointerCapture = () => {}
  Element.prototype.releasePointerCapture = () => {}
}
if (!Element.prototype.scrollIntoView) Element.prototype.scrollIntoView = () => {}
if (!globalThis.ResizeObserver) {
  globalThis.ResizeObserver = class {
    observe() {}
    unobserve() {}
    disconnect() {}
  }
}

// No test talks to a network. Installed before any test stubs fetch, so
// vi.unstubAllGlobals() restores to this, never to the real fetch: a request
// a component sends after its test's stubs are gone fails here, quietly.
globalThis.fetch = () => Promise.reject(new TypeError('no network in tests'))

afterEach(() => {
  cleanup()
  localStorage.clear()
  document.documentElement.className = ''
})
