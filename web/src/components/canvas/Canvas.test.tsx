import { act, render } from '@testing-library/react'
import type { NodeChange, ReactFlowProps } from '@xyflow/react'
import { describe, expect, it, vi } from 'vitest'
import { Canvas, type CanvasNode } from './Canvas'

// The props the canvas last gave React Flow: its node changes are driven
// through them, as jsdom has no focus or layout for React Flow's keys.
const flow = vi.hoisted(() => ({ props: undefined as ReactFlowProps | undefined }))
vi.mock('@xyflow/react', async (importOriginal) => {
  const mod = await importOriginal<typeof import('@xyflow/react')>()
  return {
    ...mod,
    ReactFlow: (p: ReactFlowProps) => {
      flow.props = p
      return null
    },
  }
})

const nodes: CanvasNode[] = [
  { id: 'a', position: { x: 0, y: 0 }, title: 'a', inputs: [], outputs: [] } as unknown as CanvasNode,
  { id: 'b', position: { x: 300, y: 0 }, title: 'b', inputs: [], outputs: [] } as unknown as CanvasNode,
]

function change(c: NodeChange[]) {
  act(() => flow.props!.onNodesChange!(c))
}

describe('Canvas', () => {
  it('selects a node React Flow selects (Enter or Space on a focused card)', () => {
    const onSelect = vi.fn()
    render(<Canvas nodes={nodes} edges={[]} onSelect={onSelect} editable />)
    change([{ type: 'select', id: 'b', selected: true }])
    expect(onSelect).toHaveBeenCalledWith('b')
  })

  it('does nothing for a node React Flow deselects', () => {
    const onSelect = vi.fn()
    render(<Canvas nodes={nodes} edges={[]} onSelect={onSelect} selectedId="a" editable />)
    change([{ type: 'select', id: 'a', selected: false }])
    expect(onSelect).not.toHaveBeenCalled()
  })

  it('selects with the keys in run mode too, where cards are not dragged', () => {
    const onSelect = vi.fn()
    render(<Canvas nodes={nodes} edges={[]} onSelect={onSelect} readOnly />)
    change([{ type: 'select', id: 'a', selected: true }])
    expect(onSelect).toHaveBeenCalledWith('a')
  })

  it('raises an edge label that carries a rate above its line, and leaves a bytes-only one on it', () => {
    const edges = [
      { id: 'e1', from: 'a', port: 'out', to: 'b', label: '986 KB · 35 KB/s' },
      { id: 'e2', from: 'a', port: 'rows', to: 'b', label: '986 KB' },
    ]
    render(<Canvas nodes={nodes} edges={edges} onSelect={vi.fn()} readOnly />)
    const [rate, bytes] = flow.props!.edges!
    expect(rate.labelStyle?.transform).toMatch(/^translateY\(-\d+px\)$/)
    expect(rate.labelBgStyle?.transform).toBe(rate.labelStyle?.transform)
    expect(bytes.labelStyle?.transform).toBeUndefined()
    expect(bytes.labelBgStyle?.transform).toBeUndefined()
    expect(rate.label).toBe('986 KB · 35 KB/s')
  })
})
