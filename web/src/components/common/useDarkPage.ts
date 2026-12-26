import { useEffect, useState } from 'react'

// useDarkPage follows the "dark" class on <html>, which the theme switch
// sets.
export function useDarkPage(): boolean {
  const root = document.documentElement
  const [dark, setDark] = useState(() => root.classList.contains('dark'))
  useEffect(() => {
    const watch = new MutationObserver(() => setDark(root.classList.contains('dark')))
    watch.observe(root, { attributes: true, attributeFilter: ['class'] })
    return () => watch.disconnect()
  }, [root])
  return dark
}
