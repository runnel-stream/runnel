// deepFreeze freezes v and everything it holds, so that a test sees any
// attempt to change it (in strict mode a write to a frozen object throws).
export function deepFreeze<T>(v: T): T {
  if (typeof v === 'object' && v !== null && !Object.isFrozen(v)) {
    Object.freeze(v)
    for (const k of Object.keys(v)) deepFreeze((v as Record<string, unknown>)[k])
  }
  return v
}
