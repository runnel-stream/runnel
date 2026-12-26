import { act, cleanup, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { EnvSummary, EnvView, NotifierObject, NotifierView, ProjectSummary } from '../../lib/types'
import { renderApp } from '../../test/render'
import { FakeEventSource, mockFetch, type Route } from '../../test/server'

const dev: EnvSummary = { name: 'dev', namespace: 'p-dev', phase: 'Ready', message: '', appliedRevision: 3, nodeClass: 'small' }

const notif = (over: Partial<NotifierView>): NotifierView => ({
  name: 'ops',
  events: ['failed'],
  pipelines: [],
  format: 'slack',
  secret: 'ops-webhook',
  urlKey: 'url',
  suspend: false,
  ready: true,
  message: 'webhook at hooks.slack.com',
  delivered: 0,
  failed: 0,
  ...over,
})

const notifiers: NotifierView[] = [
  notif({
    name: 'ops',
    delivered: 12,
    failed: 1,
    lastDelivery: { time: '2026-12-16T09:00:00Z', run: 'etl-123', event: 'failed', delivered: true, httpStatus: 204, message: '' },
  }),
  notif({
    name: 'paused',
    suspend: true,
    events: ['failed', 'succeeded'],
    pipelines: ['etl', 'report'],
    format: 'json',
    signingKey: 'sig',
    lastDelivery: { time: '2026-12-16T09:00:00Z', run: 'etl-124', event: 'failed', delivered: false, httpStatus: 500, message: 'example.com answered 500' },
  }),
  notif({ name: 'broken', ready: false, message: 'Secret ops-webhook has no key url' }),
]

const view: EnvView = {
  namespace: 'p-dev',
  phase: 'Ready',
  bundle: { revision: 3, appliedRevision: 3, objects: [], conditions: [] },
  pipelines: [{ name: 'etl', valid: true, message: '', nodes: [], edges: [] }],
  queues: [],
  schedules: [],
  notifiers,
  runs: [],
}

const object = (name: string, spec: NotifierObject['spec']): NotifierObject => ({ apiVersion: 'runnel.stream/v1alpha1', kind: 'Notifier', metadata: { name }, spec })
const ops = object('ops', { format: 'slack', secretRef: { name: 'ops-webhook' } })
const paused = object('paused', { format: 'json', secretRef: { name: 'ops-webhook', signingKey: 'sig' }, suspend: true })
const notApplied = object('later', { format: 'slack', secretRef: { name: 'ops-webhook' } })
const bundle = { revision: 4, appliedRevision: 3, objects: [ops, paused, notApplied], objectRevisions: ['rev-o', 'rev-p', 'rev-l'] }
const written = { revision: 5, applied: true, message: '', valid: null, validMessage: '' }
const testRoute = 'POST /api/envs/p/dev/notifiers/ops/test'

function routes(over: Record<string, Route> = {}) {
  return mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: [{ name: 'p', environments: [dev] }] satisfies ProjectSummary[] },
    'GET /api/envs/p/dev': { body: view },
    'GET /api/envs/p/dev/bundle': { body: bundle },
    'GET /api/envs/p/dev/secrets': { body: { secrets: ['ops-webhook'] } },
    ...over,
  })
}

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('alerts', () => {
  it('shows each state, the events, pipelines, format, last delivery and counts', async () => {
    routes()
    renderApp('/projects/p/dev?tab=alerts')
    const o = await screen.findByRole('row', { name: /^ops / })
    expect(within(o).getByText('Active')).toBeInTheDocument()
    expect(o).not.toHaveTextContent('webhook at hooks.slack.com')
    expect(within(o).getByLabelText('Pipelines')).toHaveTextContent('all')
    expect(within(o).getByLabelText('Format')).toHaveTextContent('Slack')
    expect(within(o).getByLabelText('Last delivery')).toHaveTextContent('delivered · 204')
    expect(within(o).getByRole('link', { name: 'etl-123' })).toHaveAttribute('href', '/projects/p/dev/runs/etl-123')
    expect(within(o).getByLabelText('Counts')).toHaveTextContent('12 / 1')

    const p = screen.getByRole('row', { name: /paused/ })
    expect(within(p).getByText('Paused')).toBeInTheDocument()
    expect(within(p).getByLabelText('Events')).toHaveTextContent('failed, succeeded')
    expect(within(p).getByLabelText('Pipelines')).toHaveTextContent('etl, report')
    expect(within(p).getByLabelText('Format')).toHaveTextContent('JSON · signed')
    expect(within(p).getByLabelText('Last delivery')).toHaveTextContent('not delivered · example.com answered 500')
    expect(within(p).getByTitle('example.com answered 500')).toHaveClass('truncate')

    const b = screen.getByRole('row', { name: /broken/ })
    expect(within(b).getByText('Not ready')).toBeInTheDocument()
    expect(b).toHaveTextContent('Secret ops-webhook has no key url')

    const l = screen.getByRole('row', { name: /later/ })
    expect(await within(l).findByText('Not applied')).toBeInTheDocument()
  })

  it('sends a test delivery and says it was delivered', async () => {
    const user = userEvent.setup()
    let answer: (a: { body: unknown }) => void = () => {}
    const f = routes({ [testRoute]: () => new Promise((r) => (answer = r)) })
    renderApp('/projects/p/dev?tab=alerts')
    const o = await screen.findByRole('row', { name: /^ops / })
    await user.click(within(o).getByRole('button', { name: 'Send test to ops' }))
    expect(within(o).getByRole('button', { name: 'Send test to ops' })).toBeDisabled()
    expect(o).toHaveTextContent('Sending…')
    await user.click(within(o).getByRole('button', { name: 'Send test to ops' }))
    expect(f.callsTo(testRoute)).toHaveLength(1)
    await act(async () => answer({ body: { delivered: true, httpStatus: 204, message: '', time: '2026-12-17T09:00:00Z' } }))
    expect(await screen.findByText('Test delivered (204)')).toBeInTheDocument()
    expect(within(o).getByRole('button', { name: 'Send test to ops' })).toBeEnabled()
  })

  it('says a test that was not delivered, and one still pending', async () => {
    const user = userEvent.setup()
    const answers = [{ body: { delivered: false, httpStatus: 0, message: 'Secret ops-webhook has no key url', time: '2026-12-17T09:00:00Z' } }, { status: 202, body: { pending: true } }]
    routes({ [testRoute]: () => answers.shift()! })
    renderApp('/projects/p/dev?tab=alerts')
    const o = await screen.findByRole('row', { name: /^ops / })
    await user.click(within(o).getByRole('button', { name: 'Send test to ops' }))
    expect(await screen.findByText('Test not delivered: Secret ops-webhook has no key url')).toBeInTheDocument()
    await waitFor(() => expect(within(o).getByRole('button', { name: 'Send test to ops' })).toBeEnabled())
    await user.click(within(o).getByRole('button', { name: 'Send test to ops' }))
    expect(await screen.findByText('Test asked for; the result shows in Last delivery.')).toBeInTheDocument()
  })

  it('sends a test to a paused notifier', async () => {
    const user = userEvent.setup()
    const f = routes({ 'POST /api/envs/p/dev/notifiers/paused/test': { body: { delivered: true, httpStatus: 200, message: '', time: '2026-12-17T09:00:00Z' } } })
    renderApp('/projects/p/dev?tab=alerts')
    const p = await screen.findByRole('row', { name: /paused/ })
    await user.click(within(p).getByRole('button', { name: 'Send test to paused' }))
    expect(await screen.findByText('Test delivered (200)')).toBeInTheDocument()
    expect(f.callsTo('POST /api/envs/p/dev/notifiers/paused/test')).toHaveLength(1)
  })

  it('sends no test from a row the bundle does not manage, as it pauses none', async () => {
    routes({ 'GET /api/envs/p/dev': { body: { ...view, notifiers: [notif({ name: 'hand' })] } } })
    renderApp('/projects/p/dev?tab=alerts')
    const h = await screen.findByRole('row', { name: /^hand / })
    expect(await within(h).findByText("Not managed by this environment's bundle.")).toBeInTheDocument()
    expect(within(h).getByRole('button', { name: 'Send test to hand' })).toBeDisabled()
    expect(within(h).getByRole('button', { name: 'Pause hand' })).toBeDisabled()
  })

  it('shows a refused test as plain text, under a neutral title, and allows another', async () => {
    const user = userEvent.setup()
    const msg = 'superseded by another test delivery: <b>x</b>'
    routes({ [testRoute]: { status: 409, body: { error: msg } } })
    renderApp('/projects/p/dev?tab=alerts')
    const o = await screen.findByRole('row', { name: /^ops / })
    await waitFor(() => expect(within(o).getByRole('button', { name: 'Send test to ops' })).toBeEnabled())
    await user.click(within(o).getByRole('button', { name: 'Send test to ops' }))
    expect(await screen.findByText('No answer to the test of notifier "ops".')).toBeInTheDocument()
    expect(screen.getByText(msg)).toBeInTheDocument()
    expect(document.querySelector('b')).toBeNull()
    await waitFor(() => expect(within(o).getByRole('button', { name: 'Send test to ops' })).toBeEnabled())
  })

  it('says a test that got no answer may have been sent', async () => {
    const user = userEvent.setup()
    routes({
      [testRoute]: () => {
        throw new TypeError('Failed to fetch')
      },
    })
    renderApp('/projects/p/dev?tab=alerts')
    const o = await screen.findByRole('row', { name: /^ops / })
    await waitFor(() => expect(within(o).getByRole('button', { name: 'Send test to ops' })).toBeEnabled())
    await user.click(within(o).getByRole('button', { name: 'Send test to ops' }))
    expect(await screen.findByText('No answer to the test of notifier "ops".')).toBeInTheDocument()
    expect(screen.getByText(/It may have been sent; Last delivery shows it if it was\./)).toBeInTheDocument()
  })

  it('sends one test for two clicks in the same tick', async () => {
    const f = routes({ [testRoute]: () => new Promise(() => {}) })
    renderApp('/projects/p/dev?tab=alerts')
    const o = await screen.findByRole('row', { name: /^ops / })
    const b = within(o).getByRole('button', { name: 'Send test to ops' })
    await waitFor(() => expect(b).toBeEnabled())
    act(() => {
      b.click()
      b.click()
    })
    await waitFor(() => expect(within(o).getByRole('button', { name: 'Send test to ops' })).toBeDisabled())
    await new Promise((r) => setTimeout(r, 20))
    expect(f.callsTo(testRoute)).toHaveLength(1)
  })

  it("keeps another row's Send test on while one row's test is in flight", async () => {
    const user = userEvent.setup()
    routes({ [testRoute]: () => new Promise(() => {}) })
    renderApp('/projects/p/dev?tab=alerts')
    const o = await screen.findByRole('row', { name: /^ops / })
    const p = screen.getByRole('row', { name: /^paused / })
    await waitFor(() => expect(within(o).getByRole('button', { name: 'Send test to ops' })).toBeEnabled())
    await user.click(within(o).getByRole('button', { name: 'Send test to ops' }))
    expect(within(o).getByRole('button', { name: 'Send test to ops' })).toBeDisabled()
    expect(within(p).getByRole('button', { name: 'Send test to paused' })).toBeEnabled()
  })

  it('keeps an open dialog and what is typed in it when a read of the view fails', async () => {
    const user = userEvent.setup()
    let fail = false
    routes({ 'GET /api/envs/p/dev': () => (fail ? { status: 500, body: { error: 'boom' } } : { body: view }) })
    const { client } = renderApp('/projects/p/dev?tab=alerts')
    await screen.findByRole('row', { name: /^ops / })
    await user.click(screen.getByRole('button', { name: 'New notifier' }))
    const dialog = await screen.findByRole('dialog', { name: 'New notifier' })
    await user.type(within(dialog).getByRole('textbox', { name: 'Name' }), 'kept')
    fail = true
    await act(() => client.refetchQueries({ queryKey: ['env', 'p', 'dev'] }))
    await waitFor(() => expect(client.getQueryState(['env', 'p', 'dev'])?.status).toBe('error'))
    expect(screen.queryByText('Notifiers cannot be read')).toBeNull()
    expect(within(screen.getByRole('dialog', { name: 'New notifier' })).getByRole('textbox', { name: 'Name' })).toHaveValue('kept')
  })

  it('pauses with the stored object, suspend set, and If-Match', async () => {
    const user = userEvent.setup()
    const f = routes({ 'PUT /api/envs/p/dev/bundle/notifier/ops': { body: written } })
    renderApp('/projects/p/dev?tab=alerts')
    const o = await screen.findByRole('row', { name: /^ops / })
    await waitFor(() => expect(within(o).getByRole('button', { name: 'Pause ops' })).toBeEnabled())
    await user.click(within(o).getByRole('button', { name: 'Pause ops' }))
    await waitFor(() => expect(f.callsTo('PUT /api/envs/p/dev/bundle/notifier/ops')).toHaveLength(1))
    const req = f.callsTo('PUT /api/envs/p/dev/bundle/notifier/ops')[0]
    expect(JSON.parse(req.body!)).toEqual({ ...ops, spec: { ...ops.spec, suspend: true } })
    expect(req.headers.get('If-Match')).toBe('"rev-o"')
    expect(await screen.findByText('Notifier "ops" paused in dev.')).toBeInTheDocument()
  })

  it('resumes a paused notifier, and says when it changed elsewhere', async () => {
    const user = userEvent.setup()
    const f = routes({ 'PUT /api/envs/p/dev/bundle/notifier/paused': { status: 412, body: { error: 'Notifier paused was changed since it was read' } } })
    renderApp('/projects/p/dev?tab=alerts')
    const p = await screen.findByRole('row', { name: /paused/ })
    await waitFor(() => expect(within(p).getByRole('button', { name: 'Resume paused' })).toBeEnabled())
    await user.click(within(p).getByRole('button', { name: 'Resume paused' }))
    await waitFor(() => expect(f.callsTo('PUT /api/envs/p/dev/bundle/notifier/paused')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('PUT /api/envs/p/dev/bundle/notifier/paused')[0].body!).spec.suspend).toBeUndefined()
    expect(await screen.findByText(/changed elsewhere; reopen/)).toBeInTheDocument()
  })

  it('deletes a notifier after asking', async () => {
    const user = userEvent.setup()
    const f = routes({ 'DELETE /api/envs/p/dev/bundle/notifier/ops': { body: written } })
    renderApp('/projects/p/dev?tab=alerts')
    const o = await screen.findByRole('row', { name: /^ops / })
    await waitFor(() => expect(within(o).getByRole('button', { name: 'Delete ops' })).toBeEnabled())
    await user.click(within(o).getByRole('button', { name: 'Delete ops' }))
    const dialog = await screen.findByRole('dialog', { name: 'Delete notifier "ops"?' })
    expect(dialog).toHaveTextContent('Its Secret is kept')
    await user.click(within(dialog).getByRole('button', { name: 'Delete' }))
    await waitFor(() => expect(f.callsTo('DELETE /api/envs/p/dev/bundle/notifier/ops')).toHaveLength(1))
    expect(f.callsTo('DELETE /api/envs/p/dev/bundle/notifier/ops')[0].url.search).toBe('?wait=60')
    expect(await screen.findByText('Notifier "ops" deleted in dev.')).toBeInTheDocument()
  })

  it('edits with the revision of the object it opened', async () => {
    const user = userEvent.setup()
    const f = routes({ 'PUT /api/envs/p/dev/bundle/notifier/ops': { body: written } })
    renderApp('/projects/p/dev?tab=alerts')
    const o = await screen.findByRole('row', { name: /^ops / })
    await waitFor(() => expect(within(o).getByRole('button', { name: 'Edit ops' })).toBeEnabled())
    await user.click(within(o).getByRole('button', { name: 'Edit ops' }))
    const dialog = await screen.findByRole('dialog', { name: 'Edit notifier ops' })
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(f.callsTo('PUT /api/envs/p/dev/bundle/notifier/ops')).toHaveLength(1))
    expect(f.callsTo('PUT /api/envs/p/dev/bundle/notifier/ops')[0].headers.get('If-Match')).toBe('"rev-o"')
    expect(await screen.findByText('Notifier "ops" saved in dev.')).toBeInTheDocument()
  })

  it('says a notifier waits for the operator', async () => {
    routes({ 'GET /api/envs/p/dev': { body: { ...view, notifiers: [notif({ ready: false, message: '' })] } } })
    renderApp('/projects/p/dev?tab=alerts')
    const o = await screen.findByRole('row', { name: /^ops / })
    expect(within(o).getByText('Not ready')).toBeInTheDocument()
    expect(o).toHaveTextContent('waiting for the operator')
  })

  it('says when there are no notifiers, and offers to create one', async () => {
    const user = userEvent.setup()
    routes({ 'GET /api/envs/p/dev': { body: { ...view, notifiers: [] } }, 'GET /api/envs/p/dev/bundle': { body: { revision: 1, appliedRevision: 1, objects: [] } } })
    renderApp('/projects/p/dev?tab=alerts')
    expect(await screen.findByText('No notifiers')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'New notifier' }))
    expect(await screen.findByRole('dialog', { name: 'New notifier' })).toBeInTheDocument()
  })

  it('keeps the dialog of the first notifier while its row arrives, and closes it once saved', async () => {
    const user = userEvent.setup()
    let done: (r: { body: typeof written }) => void = () => {}
    routes({
      'GET /api/envs/p/dev': { body: { ...view, notifiers: [] } },
      'GET /api/envs/p/dev/bundle': { body: { ...bundle, objects: [], objectRevisions: [] } },
      'PUT /api/envs/p/dev/bundle/notifier/first': () => new Promise((resolve) => (done = resolve)),
    })
    renderApp('/projects/p/dev?tab=alerts')
    await user.click(await screen.findByRole('button', { name: 'New notifier' }))
    const dialog = await screen.findByRole('dialog')
    await user.type(within(dialog).getByRole('textbox', { name: 'Name' }), 'first')
    await user.click(within(dialog).getByRole('combobox', { name: 'Format' }))
    await user.click(await screen.findByRole('option', { name: 'Slack' }))
    await user.click(within(dialog).getByRole('combobox', { name: 'Secret' }))
    await user.click(await screen.findByRole('option', { name: 'ops-webhook' }))
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))

    // The applier made the Notifier before the write answered: the row
    // comes over the event stream while the dialog still waits.
    const es = FakeEventSource.instances.find((e) => e.url.includes('/events'))!
    act(() => es.emit('env', { project: 'p', env: 'dev', view: { ...view, notifiers: [notif({ name: 'first' })] } }))
    expect(await screen.findByRole('row', { name: /first/, hidden: true })).toBeInTheDocument()
    expect(within(screen.getByRole('dialog')).getByRole('textbox', { name: 'Name' })).toHaveValue('first')

    await act(async () => done({ body: written }))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    expect(await screen.findByText('Notifier "first" saved in dev.')).toBeInTheDocument()
  })
})
