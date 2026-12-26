import { describe, expect, it } from 'vitest'
import { createHistory } from './history'

describe('createHistory', () => {
  it('starts with nothing to undo or redo', () => {
    const h = createHistory<number>()
    expect(h.canUndo).toBe(false)
    expect(h.canRedo).toBe(false)
    expect(h.undo(0)).toBeUndefined()
    expect(h.redo(0)).toBeUndefined()
  })

  it('undo returns the previous state and makes the current one redoable', () => {
    const h = createHistory<string>()
    h.push('a') // the state before the change to 'b'
    expect(h.canUndo).toBe(true)
    expect(h.undo('b')).toBe('a')
    expect(h.canUndo).toBe(false)
    expect(h.canRedo).toBe(true)
    expect(h.redo('a')).toBe('b')
    expect(h.canRedo).toBe(false)
    expect(h.undo('b')).toBe('a')
  })

  it('keeps at most limit steps, dropping the oldest', () => {
    const h = createHistory<number>()
    for (let i = 0; i < 250; i++) h.push(i)
    let cur = 250
    let undone = 0
    for (let s = h.undo(cur); s !== undefined; s = h.undo(cur)) {
      cur = s
      undone++
    }
    expect(undone).toBe(200)
    expect(cur).toBe(50)
  })

  it('honours a custom limit', () => {
    const h = createHistory<number>(2)
    h.push(1)
    h.push(2)
    h.push(3)
    expect(h.undo(4)).toBe(3)
    expect(h.undo(3)).toBe(2)
    expect(h.undo(2)).toBeUndefined()
  })

  it('a push clears what could be redone', () => {
    const h = createHistory<string>()
    h.push('a')
    h.undo('b')
    expect(h.canRedo).toBe(true)
    h.push('a')
    expect(h.canRedo).toBe(false)
    expect(h.redo('c')).toBeUndefined()
  })

  it('clear forgets both directions', () => {
    const h = createHistory<string>()
    h.push('a')
    h.push('b')
    h.undo('c')
    h.clear()
    expect(h.canUndo).toBe(false)
    expect(h.canRedo).toBe(false)
  })
})
