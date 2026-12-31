import { QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { useState } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { HistoryMode } from '../../lib/editor'
import { updateNode, type Doc } from '../../lib/pipelineDoc'
import type { PipelineNode, RillDetail, RillSummary } from '../../lib/types'
import { testQueryClient } from '../../test/render'
import { mockFetch, type Route } from '../../test/server'
import { ConfigPanel } from './ConfigPanel'

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

function summary(name: string, versions: string[], over: Partial<RillSummary['ports'][number]> = {}): RillSummary {
  return {
    name,
    registry: 'main',
    title: name.toUpperCase(),
    description: '',
    category: 'transform',
    versions,
    needs: [],
    network: false,
    ports: versions.map((version) => ({ version, input: { mediaType: '' }, outputs: [], dynamicOutputs: false, hasConfigSchema: false, ...over })),
  }
}

function detail(name: string, version: string, descriptor: Partial<RillDetail['descriptor']>): RillDetail {
  return {
    name,
    registry: 'main',
    version,
    image: `reg/${name}@sha256:0`,
    installed: '2026-12-01T00:00:00Z',
    usedBy: [],
    descriptor: { name, version, category: 'transform', ...descriptor },
  }
}

const httpSchema = {
  type: 'object',
  required: ['url'],
  properties: { url: { type: 'string', title: 'url' }, retries: { type: 'integer' } },
}

const routes = (over: Record<string, Route> = {}): Record<string, Route> => ({
  'GET /api/rills': {
    body: [summary('http', ['1.1.0', '1.2.0'], { hasConfigSchema: true }), summary('split', ['1.0.0'], { dynamicOutputs: true }), summary('load', ['1.0.0']), summary('vault', ['1.0.0'])],
  },
  'GET /api/rills/http/1.2.0': {
    body: detail('http', '1.2.0', { input: { mediaType: 'text/plain' }, outputs: ['output', { name: 'errors', mediaType: 'application/x-ndjson' }], configSchema: httpSchema }),
  },
  'GET /api/rills/http/1.1.0': { body: detail('http', '1.1.0', { configSchema: httpSchema }) },
  'POST /api/rills/http/1.2.0/validate': { body: { valid: true, errors: [] } },
  'POST /api/rills/http/1.1.0/validate': { body: { valid: true, errors: [] } },
  'GET /api/rills/split/1.0.0': { body: detail('split', '1.0.0', { dynamicOutputs: true, outputs: [] }) },
  'GET /api/rills/load/1.0.0': { body: detail('load', '1.0.0', { category: 'sink', needs: [{ kind: 'gcp' }] }) },
  'GET /api/rills/vault/1.0.0': {
    body: detail('vault', '1.0.0', { configSchema: { type: 'object', properties: { token: { type: 'string', 'x-sensitive': true } } } }),
  },
  'POST /api/rills/vault/1.0.0/validate': { body: { valid: true, errors: [] } },
  'GET /api/rills/gone/1.0.0': { status: 404, body: { error: 'rill gone 1.0.0 is not installed' } },
  'GET /api/nodeclasses': { body: { nodeClasses: [{ name: 'small', description: '', resources: {} }, { name: 'big', description: '', resources: {} }] } },
  'GET /api/credentials': {
    body: [
      { name: 'gcp-main', kind: 'gcp', source: {}, projects: ['p'], defaultFor: [], description: '', status: {} },
      { name: 'gcp-other', kind: 'gcp', source: {}, projects: ['q', 'p'], defaultFor: [], description: '', status: {} },
      { name: 'gcp-foreign', kind: 'gcp', source: {}, projects: ['q'], defaultFor: [], description: '', status: {} },
      { name: 'aws-main', kind: 'aws', source: {}, projects: ['p'], defaultFor: [], description: '', status: {} },
    ],
  },
  'GET /api/envs/p/dev/secrets': { body: { secrets: ['db', 'api-keys'] } },
  ...over,
})

function docOf(nodes: PipelineNode[], edges: Doc['spec']['edges'] = []): Doc {
  return { apiVersion: 'runnel.stream/v1alpha1', kind: 'Pipeline', metadata: { name: 'etl' }, spec: { nodes, edges } }
}

const baseNodes: PipelineNode[] = [
  { id: 'fetch', rill: 'http@1.2.0', config: { url: 'a', extra: { keep: true } } },
  {
    id: 'img',
    image: 'ghcr.io/acme/shape:1',
    outputs: ['out', { name: 'err', mediaType: 'text/plain' }],
    env: [
      { name: 'MODE', value: 'fast' },
      { name: 'PASSWORD', valueFrom: { secretKeyRef: { name: 'legacy', key: 'pw' } } },
    ],
    nodeSelector: { pool: 'a' },
  },
  { id: 'store', rill: 'load@1.0.0', credentials: { gcp: 'gcp-main' } },
]

interface Change {
  doc: Doc
  o?: { history?: HistoryMode }
}

function setup(opts: { nodes?: PipelineNode[]; edges?: Doc['spec']['edges']; node?: string; routes?: Record<string, Route> } = {}) {
  const f = mockFetch(routes(opts.routes))
  const changes: Change[] = []
  const onRename = vi.fn()
  const onClose = vi.fn()
  let select: (id: string) => void = () => {}
  let replaceDoc: (d: Doc) => void = () => {}
  let current: Doc = docOf(opts.nodes ?? baseNodes, opts.edges ?? [{ from: 'img', port: 'out', to: 'store' }])
  function Harness() {
    const [doc, setDoc] = useState(current)
    const [id, setId] = useState(opts.node ?? 'fetch')
    select = setId
    replaceDoc = (d) => {
      current = d
      setDoc(d)
    }
    return (
      <ConfigPanel
        project="p"
        env="dev"
        doc={doc}
        nodeId={id}
        onChange={(next, o) => {
          changes.push({ doc: next, o })
          current = next
          setDoc(next)
        }}
        onRename={(to) => {
          onRename(to)
          setId(to)
        }}
        onClose={onClose}
      />
    )
  }
  render(
    <QueryClientProvider client={testQueryClient()}>
      <Harness />
    </QueryClientProvider>,
  )
  const node = (id: string) => current.spec.nodes.find((n) => n.id === id)
  return { f, changes, onRename, onClose, user: userEvent.setup(), node, doc: () => current, select: (id: string) => act(() => select(id)), replace: (d: Doc) => act(() => replaceDoc(d)) }
}

const lastChange = (changes: Change[]) => changes[changes.length - 1]

async function pick(user: ReturnType<typeof userEvent.setup>, combobox: string, option: string) {
  await user.click(screen.getByRole('combobox', { name: combobox }))
  await user.click(await screen.findByRole('option', { name: option }))
}

describe('ConfigPanel header', () => {
  it('renames on Enter, shows a refused name under the field, closes', async () => {
    const { user, changes, onRename, onClose, node } = setup()
    const name = screen.getByRole('textbox', { name: 'Node name' })
    expect(name).toHaveValue('fetch')
    await user.clear(name)
    await user.type(name, 'img{Enter}')
    expect(screen.getByText('A node named "img" already exists.')).toBeInTheDocument()
    expect(changes).toHaveLength(0)
    expect(node('fetch')).toBeDefined()

    await user.clear(name)
    await user.type(name, 'Bad_Name')
    await user.tab()
    expect(screen.getByText('Only lowercase letters, digits and "-".')).toBeInTheDocument()
    expect(changes).toHaveLength(0)

    await user.clear(name)
    await user.type(name, 'get{Enter}')
    expect(onRename).toHaveBeenCalledWith('get')
    expect(node('get')?.rill).toBe('http@1.2.0')
    expect(node('fetch')).toBeUndefined()
    expect(screen.queryByText('A node named "img" already exists.')).toBeNull()

    await user.click(screen.getByRole('button', { name: 'Close' }))
    expect(onClose).toHaveBeenCalled()
  })

  it('renames on blur and leaves the edges following the node', async () => {
    const { user, node, doc } = setup({ node: 'img' })
    const name = screen.getByRole('textbox', { name: 'Node name' })
    await user.clear(name)
    await user.type(name, 'shape')
    await user.tab()
    expect(node('shape')?.image).toBe('ghcr.io/acme/shape:1')
    expect(doc().spec.edges).toEqual([{ from: 'shape', port: 'out', to: 'store' }])
  })
})

describe('ConfigPanel config tab', () => {
  it('edits through the form with history merge and keeps unknown keys', async () => {
    const { user, changes } = setup()
    const url = await screen.findByRole('textbox', { name: /url/ })
    expect(url).toHaveValue('a')
    await user.type(url, 'b')
    const c = lastChange(changes)
    expect(c.o).toEqual({ history: 'merge' })
    expect(c.doc.spec.nodes[0].config).toEqual({ url: 'ab', extra: { keep: true } })
  })

  it('toggles to JSON and back without losing keys', async () => {
    const { user, node } = setup()
    await screen.findByRole('textbox', { name: /url/ })
    await user.click(screen.getByRole('button', { name: 'JSON' }))
    const json = screen.getByRole('textbox', { name: 'Config (JSON)' })
    expect(JSON.parse((json as HTMLTextAreaElement).value)).toEqual({ url: 'a', extra: { keep: true } })
    await user.clear(json)
    await user.click(json)
    await user.paste('{"url": "z", "extra": {"keep": true}, "more": 1}')
    expect(node('fetch')?.config).toEqual({ url: 'z', extra: { keep: true }, more: 1 })
    await user.click(screen.getByRole('button', { name: 'Form' }))
    expect(screen.getByRole('textbox', { name: /url/ })).toHaveValue('z')
    expect(node('fetch')?.config).toEqual({ url: 'z', extra: { keep: true }, more: 1 })
  })

  it('refuses JSON text that does not parse without writing it', async () => {
    const { user, changes } = setup()
    await screen.findByRole('textbox', { name: /url/ })
    await user.click(screen.getByRole('button', { name: 'JSON' }))
    const json = screen.getByRole('textbox', { name: 'Config (JSON)' })
    await user.type(json, 'x')
    expect(screen.getByText('Not valid JSON.')).toBeInTheDocument()
    expect(changes).toHaveLength(0)
  })

  it('shows Checking… then the server’s errors on the fields', async () => {
    setup({ routes: { 'POST /api/rills/http/1.2.0/validate': { body: { valid: false, errors: [{ path: '/url', message: 'must be a URI' }], truncated: true } } } })
    expect(await screen.findByText('Checking…')).toBeInTheDocument()
    expect(await screen.findByText('must be a URI', {}, { timeout: 2000 })).toBeInTheDocument()
    expect(screen.getByText('Only the first 100 problems are shown.')).toBeInTheDocument()
    expect(screen.queryByText('Checking…')).toBeNull()
  })

  it('says when the config could not be checked and still writes edits', async () => {
    const { user, node } = setup({ routes: { 'POST /api/rills/http/1.2.0/validate': { status: 500, body: { error: 'boom' } } } })
    expect(await screen.findByText('The config could not be checked.', {}, { timeout: 2000 })).toBeInTheDocument()
    await user.type(screen.getByRole('textbox', { name: /url/ }), 'q')
    expect(node('fetch')?.config).toEqual({ url: 'aq', extra: { keep: true } })
  })

  it('hides the whole-config JSON of a schema with sensitive fields until asked', async () => {
    const { user } = setup({ nodes: [{ id: 'v', rill: 'vault@1.0.0', config: { token: 'hunter2' } }], edges: [], node: 'v' })
    await screen.findByLabelText(/token/)
    await user.click(screen.getByRole('button', { name: 'JSON' }))
    expect(screen.getByText('Contains fields marked sensitive.')).toBeInTheDocument()
    expect(screen.queryByRole('textbox', { name: 'Config (JSON)' })).toBeNull()
    expect(document.body.textContent).not.toContain('hunter2')
    await user.click(screen.getByRole('button', { name: 'Show and edit as JSON' }))
    expect(screen.getByRole('textbox', { name: 'Config (JSON)' })).toBeInTheDocument()
  })

  it('has only the JSON editor for a custom image', () => {
    setup({ node: 'img' })
    expect(screen.getByRole('textbox', { name: 'Config (JSON)' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Form' })).toBeNull()
    expect(screen.queryByText('Checking…')).toBeNull()
  })

  it('a rill without a schema has the JSON editor only', async () => {
    setup({ nodes: [{ id: 's', rill: 'split@1.0.0' }], edges: [], node: 's' })
    expect(await screen.findByRole('textbox', { name: 'Config (JSON)' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Form' })).toBeNull()
  })

  it('a rill that is not installed: the note, and the JSON editor once asked', async () => {
    const { user, node } = setup({ nodes: [{ id: 'g', rill: 'gone@1.0.0', config: { a: 1 } }], edges: [], node: 'g' })
    expect(await screen.findByText(/Rill gone@1\.0\.0 is not installed, or cannot be read/)).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Show and edit as JSON' }))
    const json = screen.getByRole('textbox', { name: 'Config (JSON)' })
    await user.clear(json)
    await user.click(json)
    await user.paste('{"a": 2}')
    expect(node('g')?.config).toEqual({ a: 2 })
  })
})

describe('ConfigPanel ports tab', () => {
  it('edits a custom image’s outputs: add, name rules, media type, remove with its edge', async () => {
    const { user, node, doc } = setup({ node: 'img' })
    await user.click(screen.getByRole('tab', { name: 'Ports' }))
    expect(screen.getByRole('textbox', { name: 'Output 1 name' })).toHaveValue('out')
    expect(screen.getByRole('textbox', { name: 'Output 2 media type' })).toHaveValue('text/plain')

    await user.click(screen.getByRole('button', { name: 'Add output' }))
    expect(node('img')?.outputs).toEqual(['out', { name: 'err', mediaType: 'text/plain' }, 'output'])

    const third = screen.getByRole('textbox', { name: 'Output 3 name' })
    await user.clear(third)
    await user.type(third, '-bad')
    expect(screen.getByText('Only letters, digits, "_" and "-", starting with a letter or digit.')).toBeInTheDocument()
    // The engine's port names, not DNS labels: capitals and "_" are fine.
    await user.clear(third)
    await user.type(third, 'Out_1')
    expect(screen.queryByText(/Only letters/)).toBeNull()
    expect(node('img')?.outputs?.[2]).toBe('Out_1')
    await user.clear(third)
    await user.type(third, 'err')
    expect(screen.getByText('There is already an output named "err".')).toBeInTheDocument()
    expect(node('img')?.outputs).toHaveLength(3)

    // A media type turns a bare name into an object.
    await user.type(screen.getByRole('textbox', { name: 'Output 1 media type' }), 'a/b')
    expect(node('img')?.outputs?.[0]).toEqual({ name: 'out', mediaType: 'a/b' })

    await user.click(screen.getByRole('button', { name: 'Remove output out' }))
    const dialog = await screen.findByRole('dialog')
    expect(within(dialog).getByText(/img → store/)).toBeInTheDocument()
    await user.click(within(dialog).getByRole('button', { name: 'Remove' }))
    expect(node('img')?.outputs?.map((o) => (typeof o === 'string' ? o : o.name))).toEqual(['err', 'er'])
    expect(doc().spec.edges).toEqual([])
  })

  it('renaming an output moves the edges that read it', async () => {
    const { user, doc } = setup({ node: 'img' })
    await user.click(screen.getByRole('tab', { name: 'Ports' }))
    await user.type(screen.getByRole('textbox', { name: 'Output 1 name' }), 'x')
    expect(doc().spec.edges).toEqual([{ from: 'img', port: 'outx', to: 'store' }])
  })

  it('declares a custom image’s input', async () => {
    const { user, node } = setup({ node: 'img' })
    await user.click(screen.getByRole('tab', { name: 'Ports' }))
    await user.click(screen.getByRole('switch', { name: 'Takes input' }))
    expect(node('img')?.input).toEqual({})
    await user.type(screen.getByRole('textbox', { name: 'Input media type' }), 'text/csv')
    expect(node('img')?.input).toEqual({ mediaType: 'text/csv' })
  })

  it('edits the outputs of a rill with dynamic outputs', async () => {
    const { user, node } = setup({ nodes: [{ id: 's', rill: 'split@1.0.0' }], edges: [], node: 's' })
    await user.click(screen.getByRole('tab', { name: 'Ports' }))
    await user.click(await screen.findByRole('button', { name: 'Add output' }))
    expect(node('s')?.outputs).toEqual(['output'])
  })

  it('lists another rill’s ports read-only', async () => {
    const { user } = setup()
    await screen.findByRole('textbox', { name: /url/ })
    await user.click(screen.getByRole('tab', { name: 'Ports' }))
    const panel = screen.getByRole('tabpanel')
    expect(within(panel).getByText('text/plain')).toBeInTheDocument()
    expect(within(panel).getByText('errors')).toBeInTheDocument()
    expect(within(panel).queryByRole('textbox')).toBeNull()
    expect(within(panel).queryByRole('button', { name: 'Add output' })).toBeNull()
  })
})

describe('ConfigPanel runtime tab', () => {
  it('changes the rill version and the node class', async () => {
    const { user, node } = setup({ nodes: [{ ...baseNodes[0], nodeClass: 'small' }, baseNodes[1], baseNodes[2]] })
    await screen.findByRole('textbox', { name: /url/ })
    await user.click(screen.getByRole('tab', { name: 'Runtime' }))
    await pick(user, 'Rill version', '1.1.0')
    expect(node('fetch')?.rill).toBe('http@1.1.0')
    await pick(user, 'Node class', 'big')
    expect(node('fetch')?.nodeClass).toBe('big')
    await pick(user, 'Node class', 'Environment default')
    expect(node('fetch')).not.toHaveProperty('nodeClass')
  })

  it('writes resources as text, refuses a bad quantity, removes empty ones', async () => {
    const { user, node, changes } = setup()
    await user.click(screen.getByRole('tab', { name: 'Runtime' }))
    const cpu = screen.getByRole('textbox', { name: 'CPU request' })
    await user.type(cpu, '500m')
    expect(node('fetch')?.resources).toEqual({ requests: { cpu: '500m' } })
    expect(lastChange(changes).o).toEqual({ history: 'merge' })
    await user.type(screen.getByRole('textbox', { name: 'Memory limit' }), '1Gi')
    expect(node('fetch')?.resources).toEqual({ requests: { cpu: '500m' }, limits: { memory: '1Gi' } })
    await user.type(cpu, 'x')
    expect(screen.getByText(/Not a quantity/)).toBeInTheDocument()
    expect(node('fetch')?.resources?.requests?.cpu).toBe('500m')
    await user.clear(cpu)
    await user.clear(screen.getByRole('textbox', { name: 'Memory limit' }))
    expect(node('fetch')).not.toHaveProperty('resources')
  })

  it('sets and clears the recovery mode', async () => {
    const { user, node } = setup()
    await user.click(screen.getByRole('tab', { name: 'Runtime' }))
    await pick(user, 'Recovery', 'checkpoint')
    expect(node('fetch')?.recovery).toBe('checkpoint')
    await pick(user, 'Recovery', 'Rill default')
    expect(node('fetch')).not.toHaveProperty('recovery')
  })

  it('sets and clears start after input, and does not offer it on a parallel node', async () => {
    const { user, node } = setup({ node: 'store' })
    await user.click(screen.getByRole('tab', { name: 'Runtime' }))
    const start = screen.getByRole('switch', { name: 'Start after input' })
    await user.click(start)
    expect(node('store')?.startAfterInput).toBe(true)
    await user.click(screen.getByRole('switch', { name: 'Start after input' }))
    expect(node('store')).not.toHaveProperty('startAfterInput')
    await user.click(screen.getByRole('switch', { name: 'Parallel' }))
    expect(screen.getByRole('switch', { name: 'Start after input' })).toBeDisabled()
  })

  it('turns parallel on with its fields, and warns of an edge that does not carry records', async () => {
    const { user, node } = setup({ node: 'store', nodes: [baseNodes[0], baseNodes[1], { ...baseNodes[2], recovery: 'replay' }] })
    await user.click(screen.getByRole('tab', { name: 'Runtime' }))
    expect(screen.queryByText(/a parallel node takes/)).toBeNull()
    await user.click(screen.getByRole('switch', { name: 'Parallel' }))
    expect(node('store')?.parallel).toEqual({ maxReplicas: 2 })
    expect(node('store')).not.toHaveProperty('recovery')
    // img's port "out" declares no media type: nothing known to warn of.
    expect(screen.queryByText(/a parallel node takes/)).toBeNull()

    const max = screen.getByRole('textbox', { name: 'Max replicas' })
    await user.clear(max)
    await user.type(max, '65')
    expect(screen.getByText('A whole number from 1 to 64.')).toBeInTheDocument()
    await user.clear(max)
    await user.type(max, '8')
    await user.type(screen.getByRole('textbox', { name: 'Batch bytes' }), '2Mi')
    await user.type(screen.getByRole('textbox', { name: 'Batch timeout' }), '90s')
    await user.type(screen.getByRole('textbox', { name: 'Drain seconds' }), '10')
    await pick(user, 'Process', 'worker')
    expect(node('store')?.parallel).toEqual({ maxReplicas: 8, batchBytes: '2Mi', batchTimeout: '90s', drainSeconds: 10, process: 'worker' })
    await user.type(screen.getByRole('textbox', { name: 'Batch timeout' }), 'x')
    expect(screen.getByText(/A duration/)).toBeInTheDocument()
    expect(node('store')?.parallel?.batchTimeout).toBe('90s')

    await user.click(screen.getByRole('switch', { name: 'Parallel' }))
    expect(node('store')).not.toHaveProperty('parallel')
  })

  it('warns when the incoming edge carries another known media type', async () => {
    const { user } = setup({ node: 'store', edges: [{ from: 'img', port: 'err', to: 'store' }] })
    await user.click(screen.getByRole('tab', { name: 'Runtime' }))
    await user.click(screen.getByRole('switch', { name: 'Parallel' }))
    expect(screen.getByText(/The edge into this node carries text\/plain; a parallel node takes application\/x-ndjson/)).toBeInTheDocument()
  })

  it('edits a custom image’s image, command and args', async () => {
    const { user, node } = setup({ node: 'img' })
    await user.click(screen.getByRole('tab', { name: 'Runtime' }))
    const image = screen.getByRole('textbox', { name: 'Image' })
    await user.clear(image)
    expect(screen.getByText('A custom image needs an image reference.')).toBeInTheDocument()
    expect(node('img')?.image).toBe('ghcr.io/acme/shape:1')
    await user.type(image, 'busybox:1')
    expect(node('img')?.image).toBe('busybox:1')
    await user.type(screen.getByRole('textbox', { name: 'Command' }), 'sh{Enter}-c')
    expect(node('img')?.command).toEqual(['sh', '-c'])
    await user.type(screen.getByRole('textbox', { name: 'Args' }), 'echo hi')
    expect(node('img')?.args).toEqual(['echo hi'])
    // Fields the panel does not edit are carried through.
    expect(node('img')?.nodeSelector).toEqual({ pool: 'a' })
  })
})

describe('ConfigPanel environment tab', () => {
  it('edits env vars by value and from a Secret; never asks for a Secret’s value', async () => {
    const { user, node, f, changes } = setup({ node: 'img' })
    await user.click(screen.getByRole('tab', { name: 'Environment' }))
    expect(screen.getByRole('textbox', { name: 'Variable 1 name' })).toHaveValue('MODE')
    expect(screen.getByRole('textbox', { name: 'Variable 1 value' })).toHaveValue('fast')
    // A Secret the console did not make.
    expect(await screen.findByText('Not a Secret made in the console.')).toBeInTheDocument()
    expect(screen.getByRole('textbox', { name: 'Variable 2 key' })).toHaveValue('pw')

    await user.type(screen.getByRole('textbox', { name: 'Variable 1 value' }), 'er')
    expect(node('img')?.env?.[0]).toEqual({ name: 'MODE', value: 'faster' })

    await pick(user, 'Variable 2 Secret', 'db')
    expect(node('img')?.env?.[1]).toEqual({ name: 'PASSWORD', valueFrom: { secretKeyRef: { name: 'db', key: 'pw' } } })
    expect(screen.queryByText('Not a Secret made in the console.')).toBeNull()

    await user.click(screen.getByRole('button', { name: 'Add variable' }))
    expect(node('img')?.env?.[2]).toEqual({ name: 'VAR', value: '' })
    const before = changes.length
    await pick(user, 'Variable 3 source', 'From Secret')
    // Nothing is written until a Secret and a key are both set.
    expect(changes).toHaveLength(before)
    expect(node('img')?.env?.[2]).toEqual({ name: 'VAR', value: '' })
    await user.type(screen.getByRole('textbox', { name: 'Variable 3 key' }), 'token')
    expect(node('img')?.env?.[2]).toEqual({ name: 'VAR', valueFrom: { secretKeyRef: { name: 'db', key: 'token' } } })

    await user.click(screen.getByRole('button', { name: 'Remove variable 1' }))
    expect(node('img')?.env?.map((e) => e.name)).toEqual(['PASSWORD', 'VAR'])

    const secretCalls = f.calls.filter((c) => c.url.pathname.includes('/secrets'))
    expect(secretCalls.every((c) => c.method === 'GET' && c.url.pathname === '/api/envs/p/dev/secrets')).toBe(true)
  })

  it('drops a pending "From Secret" choice when its row gets another variable', async () => {
    const { user } = setup({ node: 'img' })
    await user.click(screen.getByRole('tab', { name: 'Environment' }))
    await user.click(screen.getByRole('button', { name: 'Add variable' }))
    await pick(user, 'Variable 1 source', 'From Secret')
    expect(screen.getByRole('textbox', { name: 'Variable 1 key' })).toBeInTheDocument()
    // MODE goes, then PASSWORD: row 1 now holds VAR, a plain value.
    await user.click(screen.getByRole('button', { name: 'Remove variable 1' }))
    await user.click(screen.getByRole('button', { name: 'Remove variable 1' }))
    expect(screen.getByRole('textbox', { name: 'Variable 1 name' })).toHaveValue('VAR')
    expect(screen.queryByRole('textbox', { name: 'Variable 1 key' })).toBeNull()
    expect(screen.getByRole('textbox', { name: 'Variable 1 value' })).toBeInTheDocument()
  })

  it('keeps a pending "From Secret" choice while its own row is edited, then writes the reference', async () => {
    const { user, node } = setup({ node: 'img' })
    await user.click(screen.getByRole('tab', { name: 'Environment' }))
    await user.click(screen.getByRole('button', { name: 'Add variable' }))
    await pick(user, 'Variable 3 source', 'From Secret')
    const name = screen.getByRole('textbox', { name: 'Variable 3 name' })
    await user.clear(name)
    await user.type(name, 'TOKEN')
    expect(node('img')?.env?.[2]).toEqual({ name: 'TOKEN', value: '' })
    expect(screen.getByRole('textbox', { name: 'Variable 3 key' })).toBeInTheDocument()
    expect(screen.getByRole('combobox', { name: 'Variable 3 source' })).toHaveTextContent('From Secret')
    await pick(user, 'Variable 3 Secret', 'db')
    await user.type(screen.getByRole('textbox', { name: 'Variable 3 key' }), 'token')
    expect(node('img')?.env?.[2]).toEqual({ name: 'TOKEN', valueFrom: { secretKeyRef: { name: 'db', key: 'token' } } })
  })

  it('picks a credential per need of the rill, filtered by kind', async () => {
    const { user, node } = setup({ node: 'store' })
    await user.click(screen.getByRole('tab', { name: 'Environment' }))
    await user.click(await screen.findByRole('combobox', { name: 'Credential for gcp' }))
    const options = (await screen.findAllByRole('option')).map((o) => o.textContent)
    // gcp-foreign is not granted to project p; aws-main is another kind.
    expect(options).toEqual(['Project default', 'gcp-main', 'gcp-other'])
    await user.click(screen.getByRole('option', { name: 'gcp-other' }))
    expect(node('store')?.credentials).toEqual({ gcp: 'gcp-other' })
    await pick(user, 'Credential for gcp', 'Project default')
    expect(node('store')).not.toHaveProperty('credentials')
  })
})

describe('ConfigPanel fix round 1', () => {
  it('keeps a credential that is not granted, or not found, selected with a warning', async () => {
    const { user } = setup({
      node: 'store',
      nodes: [baseNodes[0], baseNodes[1], { id: 'store', rill: 'load@1.0.0', credentials: { gcp: 'gcp-foreign' } }],
    })
    await user.click(screen.getByRole('tab', { name: 'Environment' }))
    const select = await screen.findByRole('combobox', { name: 'Credential for gcp' })
    expect(select).toHaveTextContent('gcp-foreign (not granted to this project)')
    expect(await screen.findByText('Credential gcp-foreign is not granted to project p: the pipeline will not be valid.')).toBeInTheDocument()
    await user.click(select)
    expect((await screen.findAllByRole('option')).map((o) => o.textContent)).toEqual([
      'Project default',
      'gcp-main',
      'gcp-other',
      'gcp-foreign (not granted to this project)',
    ])
  })

  it('shows a credential that does not exist as not found', async () => {
    const { user } = setup({
      node: 'store',
      nodes: [baseNodes[0], baseNodes[1], { id: 'store', rill: 'load@1.0.0', credentials: { gcp: 'nope' } }],
    })
    await user.click(screen.getByRole('tab', { name: 'Environment' }))
    expect(await screen.findByRole('combobox', { name: 'Credential for gcp' })).toHaveTextContent('nope (not found)')
    expect(await screen.findByText('There is no gcp credential named nope: the pipeline will not be valid.')).toBeInTheDocument()
  })

  it('a node’s own need of a kind replaces its rill’s', async () => {
    const { user } = setup({ node: 'store', nodes: [baseNodes[0], baseNodes[1], { id: 'store', rill: 'load@1.0.0', needs: [{ kind: 'gcp', optional: true }] }] })
    await user.click(screen.getByRole('tab', { name: 'Environment' }))
    await screen.findByRole('combobox', { name: 'Credential for gcp' })
    expect(screen.getByText('Optional.')).toBeInTheDocument()
  })

  it('lists a rill node’s own outputs and input media type over the descriptor’s', async () => {
    const { user } = setup({
      nodes: [{ id: 'fetch', rill: 'http@1.2.0', input: { mediaType: 'text/csv' }, outputs: ['errors', 'extra'] }],
      edges: [],
    })
    await screen.findByRole('textbox', { name: /url/ })
    await user.click(screen.getByRole('tab', { name: 'Ports' }))
    const panel = screen.getByRole('tabpanel')
    expect(within(panel).getByText('text/csv')).toBeInTheDocument()
    expect(within(panel).queryByText('text/plain')).toBeNull()
    expect(within(panel).getByText('extra')).toBeInTheDocument()
    expect(within(panel).queryByText('output')).toBeNull()
    // errors takes the descriptor's media type of that name.
    expect(within(panel).getByText('application/x-ndjson')).toBeInTheDocument()
  })

  it('warns when a rill with dynamic outputs lists none', async () => {
    const { user } = setup({ nodes: [{ id: 's', rill: 'split@1.0.0', outputs: ['a'] }], edges: [], node: 's' })
    await user.click(screen.getByRole('tab', { name: 'Ports' }))
    expect(await screen.findByRole('textbox', { name: 'Output 1 name' })).toHaveValue('a')
    expect(screen.queryByText(/declares dynamic outputs/)).toBeNull()
    await user.click(screen.getByRole('button', { name: 'Remove output a' }))
    expect(screen.getByText('This rill declares dynamic outputs: list at least one output, or the pipeline is not valid.')).toBeInTheDocument()
  })

  it('removes the output named in the confirm dialog, or nothing once it is gone', async () => {
    const { user, node, replace, doc, changes } = setup({ node: 'img' })
    await user.click(screen.getByRole('tab', { name: 'Ports' }))
    await user.click(screen.getByRole('button', { name: 'Remove output out' }))
    let dialog = await screen.findByRole('dialog')
    // The list changes under the open dialog: "out" moves to index 1.
    const moved = updateNode(doc(), 'img', (n) => ({ ...n, outputs: [{ name: 'err', mediaType: 'text/plain' }, 'out'] }))
    replace(moved)
    await user.click(within(dialog).getByRole('button', { name: 'Remove' }))
    expect(node('img')?.outputs).toEqual([{ name: 'err', mediaType: 'text/plain' }])
    expect(doc().spec.edges).toEqual([])

    // Gone before the confirm: nothing happens.
    replace(docOf(baseNodes, [{ from: 'img', port: 'out', to: 'store' }]))
    await user.click(screen.getByRole('button', { name: 'Remove output out' }))
    dialog = await screen.findByRole('dialog')
    replace(updateNode(doc(), 'img', (n) => ({ ...n, outputs: ['err'] })))
    const before = changes.length
    await user.click(within(dialog).getByRole('button', { name: 'Remove' }))
    expect(changes).toHaveLength(before)
    expect(node('img')?.outputs).toEqual(['err'])
  })

  it('makes no change on mount or on switching tabs', async () => {
    const { user, changes } = setup()
    await screen.findByRole('textbox', { name: /url/ })
    for (const t of ['Ports', 'Runtime', 'Environment', 'Config']) await user.click(screen.getByRole('tab', { name: t }))
    await screen.findByRole('textbox', { name: /url/ })
    expect(changes).toHaveLength(0)
  })

  it('hides the sensitive JSON again for another node', async () => {
    const { user, select } = setup({
      nodes: [
        { id: 'v', rill: 'vault@1.0.0', config: { token: 'x' } },
        { id: 'w', rill: 'vault@1.0.0', config: { token: 'y' } },
      ],
      edges: [],
      node: 'v',
    })
    await screen.findByLabelText(/token/)
    await user.click(screen.getByRole('button', { name: 'JSON' }))
    await user.click(screen.getByRole('button', { name: 'Show and edit as JSON' }))
    expect(screen.getByRole('textbox', { name: 'Config (JSON)' })).toBeInTheDocument()
    select('w')
    await screen.findByLabelText(/token/)
    await user.click(screen.getByRole('button', { name: 'JSON' }))
    expect(screen.queryByRole('textbox', { name: 'Config (JSON)' })).toBeNull()
    expect(screen.getByRole('button', { name: 'Show and edit as JSON' })).toBeInTheDocument()
  })

  it('makes no validate request for a custom image or a rill without a schema', async () => {
    const { f, select } = setup({ nodes: [baseNodes[1], { id: 's', rill: 'split@1.0.0' }], edges: [], node: 'img' })
    expect(screen.getByRole('textbox', { name: 'Config (JSON)' })).toBeInTheDocument()
    select('s')
    await screen.findByText('This rill declares no config schema: the config is not checked before a run.')
    await new Promise((r) => setTimeout(r, 700))
    expect(f.calls.filter((c) => c.url.pathname.endsWith('/validate'))).toHaveLength(0)
  })
})

describe('ConfigPanel selection', () => {
  it('shows the panel of the node it is given and waits for its rill', async () => {
    setup()
    await waitFor(() => expect(screen.getByRole('textbox', { name: /url/ })).toBeInTheDocument())
  })
})
