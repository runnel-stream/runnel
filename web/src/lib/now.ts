import { useEffect, useState } from 'react'

// useNow is the current time, read again every interval ms while active:
// a running duration ticks with it and stops when the run ends.
export function useNow(active: boolean, interval = 1000): Date {
  const [now, setNow] = useState(() => new Date())
  useEffect(() => {
    if (!active) return
    setNow(new Date())
    const t = setInterval(() => setNow(new Date()), interval)
    return () => clearInterval(t)
  }, [active, interval])
  return now
}
