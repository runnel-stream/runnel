// The colour theme: light, dark, or the system's, kept in localStorage
// and shown as the class "dark" on <html>.

export type Theme = 'light' | 'dark' | 'system'

const storageKey = 'runnel.theme'
const darkQuery = '(prefers-color-scheme: dark)'

export function storedTheme(): Theme {
  const t = localStorage.getItem(storageKey)
  return t === 'light' || t === 'dark' ? t : 'system'
}

function systemDark(): boolean {
  return typeof window.matchMedia === 'function' && window.matchMedia(darkQuery).matches
}

function apply(t: Theme) {
  const dark = t === 'dark' || (t === 'system' && systemDark())
  document.documentElement.classList.toggle('dark', dark)
}

// setTheme keeps t and shows it.
export function setTheme(t: Theme) {
  localStorage.setItem(storageKey, t)
  apply(t)
}

// initTheme shows the kept theme and follows the system's while the
// choice is "system". Called once, before the first render.
export function initTheme() {
  apply(storedTheme())
  if (typeof window.matchMedia !== 'function') return
  window.matchMedia(darkQuery).addEventListener('change', () => {
    if (storedTheme() === 'system') apply('system')
  })
}
