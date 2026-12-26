import { describe, expect, it } from 'vitest'
import { deepFreeze } from '../test/freeze'
import { parseLayout as parseLayoutFromGraph } from './graph'
import { LAYOUT_KEY, LAYOUT_REMOVE, MAX_LAYOUT_BYTES, dagrePositions, parseLayout, readLayout, writeLayout } from './layout'
import type { PipelineObject } from './types'

function doc(ids: string[], annotations?: Record<string, string>): PipelineObject {
  return {
    apiVersion: 'runnel.stream/v1alpha1',
    kind: 'Pipeline',
    metadata: annotations ? { name: 'p', annotations } : { name: 'p' },
    spec: { nodes: ids.map((id) => ({ id, image: 'busybox' })) },
  }
}

const bytes = (s: string) => new TextEncoder().encode(s).length

describe('layout constants', () => {
  it('names the annotation, its cap and the value that removes it', () => {
    expect(LAYOUT_KEY).toBe('runnel.stream/layout')
    expect(MAX_LAYOUT_BYTES).toBe(65536)
    expect(LAYOUT_REMOVE).toBe('{}')
  })

  it('graph.ts still exports parseLayout', () => {
    expect(parseLayoutFromGraph).toBe(parseLayout)
  })
})

describe('readLayout', () => {
  it('reads the stored positions', () => {
    const d = doc(['a', 'b'], { [LAYOUT_KEY]: '{"a":{"x":10,"y":-5.5},"b":{"x":0,"y":0}}' })
    expect(readLayout(d)).toEqual({ a: { x: 10, y: -5.5 }, b: { x: 0, y: 0 } })
  })

  it('gives an empty layout for no annotation or garbage', () => {
    expect(readLayout(doc(['a']))).toEqual({})
    expect(readLayout(doc(['a'], {}))).toEqual({})
    expect(readLayout(doc(['a'], { [LAYOUT_KEY]: 'not json' }))).toEqual({})
    expect(readLayout(doc(['a'], { [LAYOUT_KEY]: '[1]' }))).toEqual({})
    expect(readLayout(doc(['a'], { [LAYOUT_KEY]: '{"a":{"x":"1","y":2},"b":{"x":1,"y":2}}' }))).toEqual({ b: { x: 1, y: 2 } })
  })
})

describe('writeLayout', () => {
  it('rounds positions to integers and keeps only nodes of the spec', () => {
    const d = deepFreeze(doc(['a', 'b']))
    const out = writeLayout(d, { a: { x: 10.4, y: -5.6 }, b: { x: 0.5, y: 2 }, gone: { x: 1, y: 1 } })
    expect(JSON.parse(out.metadata.annotations![LAYOUT_KEY])).toEqual({ a: { x: 10, y: -6 }, b: { x: 1, y: 2 } })
    expect(out).not.toBe(d)
    expect(d.metadata.annotations).toBeUndefined()
  })

  it('writes entries in the order of spec.nodes, with only x and y', () => {
    const d = doc(['b', 'a'])
    const out = writeLayout(d, { a: { x: 1, y: 2 }, b: { x: 3, y: 4 } })
    expect(out.metadata.annotations![LAYOUT_KEY]).toBe('{"b":{"x":3,"y":4},"a":{"x":1,"y":2}}')
  })

  it('skips positions that are not finite', () => {
    const out = writeLayout(doc(['a', 'b']), { a: { x: NaN, y: 1 }, b: { x: 1, y: Infinity } })
    expect(out.metadata.annotations).toBeUndefined()
  })

  it('keeps other annotations and labels', () => {
    const d = deepFreeze({ ...doc(['a'], { other: 'x', [LAYOUT_KEY]: '{}' }), metadata: { name: 'p', labels: { team: 'a' }, annotations: { other: 'x' } } })
    const out = writeLayout(d, { a: { x: 1, y: 1 } })
    expect(out.metadata).toEqual({ name: 'p', labels: { team: 'a' }, annotations: { other: 'x', [LAYOUT_KEY]: '{"a":{"x":1,"y":1}}' } })
  })

  it('an empty layout removes the key, and annotations when nothing else is left', () => {
    const d = deepFreeze(doc(['a'], { [LAYOUT_KEY]: '{"a":{"x":1,"y":1}}' }))
    const out = writeLayout(d, {})
    expect(out.metadata).toEqual({ name: 'p' })
    expect('annotations' in out.metadata).toBe(false)

    const kept = writeLayout(doc(['a'], { [LAYOUT_KEY]: '{"a":{"x":1,"y":1}}', other: 'x' }), {})
    expect(kept.metadata.annotations).toEqual({ other: 'x' })
  })

  it('a layout naming only unknown nodes removes the key', () => {
    const out = writeLayout(doc(['a'], { [LAYOUT_KEY]: '{"a":{"x":1,"y":1}}' }), { zz: { x: 1, y: 1 } })
    expect(out.metadata.annotations).toBeUndefined()
  })

  it('drops positions from the end of spec.nodes until the value fits in 64 KiB', () => {
    const ids = Array.from({ length: 3000 }, (_, i) => `node-${String(i).padStart(4, '0')}`)
    const layout = Object.fromEntries(ids.map((id, i) => [id, { x: 100000 + i, y: -100000 - i }]))
    const d = deepFreeze(doc(ids))
    const raw = writeLayout(d, layout).metadata.annotations![LAYOUT_KEY]
    expect(bytes(raw)).toBeLessThanOrEqual(MAX_LAYOUT_BYTES)
    const kept = Object.keys(JSON.parse(raw))
    expect(kept.length).toBeGreaterThan(0)
    expect(kept.length).toBeLessThan(3000)
    // The first nodes are kept, in order, the rest dropped.
    expect(kept).toEqual(ids.slice(0, kept.length))
    // One more entry would not have fitted.
    const next = ids[kept.length]
    const oneMore = raw.slice(0, -1) + `,${JSON.stringify(next)}:${JSON.stringify(layout[next])}}`
    expect(bytes(oneMore)).toBeGreaterThan(MAX_LAYOUT_BYTES)
  })

  it('counts UTF-8 bytes, not characters', () => {
    // Node ids are DNS labels, but a document from outside may hold any id.
    const ids = Array.from({ length: 2000 }, (_, i) => `ü${'é'.repeat(10)}${i}`)
    const layout = Object.fromEntries(ids.map((id) => [id, { x: 1, y: 1 }]))
    const raw = writeLayout(doc(ids), layout).metadata.annotations![LAYOUT_KEY]
    expect(raw.length).toBeLessThan(MAX_LAYOUT_BYTES)
    expect(bytes(raw)).toBeLessThanOrEqual(MAX_LAYOUT_BYTES)
    expect(bytes(raw)).toBeGreaterThan(MAX_LAYOUT_BYTES - 64)
  })
})

describe('dagrePositions', () => {
  it('places nodes left to right as top-left corners', () => {
    const p = dagrePositions(
      [
        { id: 'a', width: 100, height: 50 },
        { id: 'b', width: 100, height: 50 },
      ],
      [{ from: 'a', to: 'b' }],
    )
    expect(p.get('b')!.x).toBeGreaterThan(p.get('a')!.x + 100)
    expect(p.get('a')!.y).toBe(p.get('b')!.y)
  })
})
