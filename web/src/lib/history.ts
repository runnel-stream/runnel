// An undo history of states, in memory. push takes the state before a
// change; undo and redo take the current state and give the one to show.

export interface History<T> {
  push(t: T): void
  undo(cur: T): T | undefined
  redo(cur: T): T | undefined
  readonly canUndo: boolean
  readonly canRedo: boolean
  clear(): void
}

// createHistory keeps at most limit states to undo; the oldest go first.
export function createHistory<T>(limit = 200): History<T> {
  let past: T[] = []
  let future: T[] = []
  return {
    push(t) {
      past.push(t)
      if (past.length > limit) past = past.slice(past.length - limit)
      future = []
    },
    undo(cur) {
      if (past.length === 0) return undefined
      future.push(cur)
      return past.pop()
    },
    redo(cur) {
      if (future.length === 0) return undefined
      past.push(cur)
      return future.pop()
    },
    get canUndo() {
      return past.length > 0
    },
    get canRedo() {
      return future.length > 0
    },
    clear() {
      past = []
      future = []
    },
  }
}
