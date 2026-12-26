import { act, cleanup, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { EnvSummary, EnvView, ProjectSummary, ScheduleObject, ScheduleView } from '../../lib/types'
import { renderApp } from '../../test/render'
import { FakeEventSource, mockFetch, type Route } from '../../test/server'

const dev: EnvSummary = { name: 'dev', namespace: 'p-dev', phase: 'Ready', message: '', appliedRevision: 3, nodeClass: 'small' }

const sched = (over: Partial<ScheduleView>): ScheduleView => ({
  name: 'nightly',
  pipeline: 'etl',
  cron: '0 2 * * *',
  timeZone: 'Europe/Berlin',
  suspend: false,
  overlap: 'Skip',
  ready: true,
  message: '',
  ...over,
})

const schedules: ScheduleView[] = [
  sched({
    name: 'nightly',
    nextScheduleTime: '2026-12-17T01:00:00Z',
    lastScheduleTime: '2026-12-16T01:00:00Z',
    lastRun: { name: 'nightly-29912345', phase: '' },
    lastSkipped: { time: '2026-12-15T01:00:00Z', reason: 'MissedDeadline', message: 'missed by 2h0m0s (startingDeadline 10m)' },
  }),
  sched({ name: 'paused', suspend: true }),
  sched({ name: 'orphan', pipeline: 'gone', ready: false, message: 'pipeline gone not found' }),
]

const view: EnvView = {
  namespace: 'p-dev',
  phase: 'Ready',
  bundle: { revision: 3, appliedRevision: 3, objects: [], conditions: [] },
  pipelines: [{ name: 'etl', valid: true, message: '', nodes: [], edges: [] }],
  queues: [],
  schedules,
  runs: [],
}

const object = (name: string, spec: ScheduleObject['spec']): ScheduleObject => ({ apiVersion: 'runnel.stream/v1alpha1', kind: 'Schedule', metadata: { name }, spec })
const nightly = object('nightly', { pipelineRef: { name: 'etl' }, cron: '0 2 * * *', timeZone: 'Europe/Berlin', params: { day: 'mon' } })
const paused = object('paused', { pipelineRef: { name: 'etl' }, cron: '0 2 * * *', timeZone: 'Europe/Berlin', suspend: true })
const notApplied = object('later', { pipelineRef: { name: 'etl' }, cron: '*/5 * * * *' })
const bundle = { revision: 4, appliedRevision: 3, objects: [nightly, paused, notApplied], objectRevisions: ['rev-n', 'rev-p', 'rev-l'] }
const written = { revision: 5, applied: true, message: '', valid: null, validMessage: '' }

function routes(over: Record<string, Route> = {}) {
  return mockFetch({
    'GET /api/ping': { body: { version: 'v1' } },
    'GET /api/projects': { body: [{ name: 'p', environments: [dev] }] satisfies ProjectSummary[] },
    'GET /api/envs/p/dev': { body: view },
    'GET /api/envs/p/dev/bundle': { body: bundle },
    ...over,
  })
}

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('schedules', () => {
  it('shows each state, the next fire in its zone, the last run and the last skip', async () => {
    routes()
    renderApp('/projects/p/dev?tab=schedules')
    const n = await screen.findByRole('row', { name: /nightly/ })
    expect(within(n).getByText('Active')).toBeInTheDocument()
    expect(within(n).getByText('0 2 * * *')).toBeInTheDocument()
    expect(within(n).getByText('Europe/Berlin')).toBeInTheDocument()
    expect(within(n).getByText('2026-12-17 02:00 +01:00')).toBeInTheDocument()
    expect(within(n).getByRole('link', { name: 'nightly-29912345' })).toHaveAttribute('href', '/projects/p/dev/runs/nightly-29912345')
    expect(within(n).getByText('Pending')).toBeInTheDocument()
    expect(within(n).getByLabelText('Last skip')).toHaveTextContent('2026-12-15 02:00 +01:00 · missed deadline')
    expect(within(n).getByLabelText('Last skip')).toHaveTextContent('missed by 2h0m0s (startingDeadline 10m)')

    const p = screen.getByRole('row', { name: /paused/ })
    expect(within(p).getByText('Paused')).toBeInTheDocument()
    expect(within(p).getByLabelText('Next')).toHaveTextContent('—')

    const o = screen.getByRole('row', { name: /orphan/ })
    expect(within(o).getByText('Not ready')).toBeInTheDocument()
    expect(o).toHaveTextContent('pipeline gone not found')

    const l = screen.getByRole('row', { name: /later/ })
    expect(await within(l).findByText('Not applied')).toBeInTheDocument()
  })

  it('pauses with the stored object, suspend set, and If-Match', async () => {
    const user = userEvent.setup()
    const f = routes({ 'PUT /api/envs/p/dev/bundle/schedule/nightly': { body: written } })
    renderApp('/projects/p/dev?tab=schedules')
    const n = await screen.findByRole('row', { name: /nightly/ })
    await waitFor(() => expect(within(n).getByRole('button', { name: 'Pause nightly' })).toBeEnabled())
    await user.click(within(n).getByRole('button', { name: 'Pause nightly' }))
    await waitFor(() => expect(f.callsTo('PUT /api/envs/p/dev/bundle/schedule/nightly')).toHaveLength(1))
    const req = f.callsTo('PUT /api/envs/p/dev/bundle/schedule/nightly')[0]
    expect(JSON.parse(req.body!)).toEqual({ ...nightly, spec: { ...nightly.spec, suspend: true } })
    expect(req.headers.get('If-Match')).toBe('"rev-n"')
    expect(await screen.findByText('Schedule "nightly" paused in dev.')).toBeInTheDocument()
  })

  it('resumes a paused schedule, and says when it changed elsewhere', async () => {
    const user = userEvent.setup()
    const f = routes({
      'PUT /api/envs/p/dev/bundle/schedule/paused': { status: 412, body: { error: 'Schedule paused was changed since it was read', objectRevision: 'rev-x' } },
    })
    renderApp('/projects/p/dev?tab=schedules')
    const p = await screen.findByRole('row', { name: /paused/ })
    await waitFor(() => expect(within(p).getByRole('button', { name: 'Resume paused' })).toBeEnabled())
    await user.click(within(p).getByRole('button', { name: 'Resume paused' }))
    await waitFor(() => expect(f.callsTo('PUT /api/envs/p/dev/bundle/schedule/paused')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('PUT /api/envs/p/dev/bundle/schedule/paused')[0].body!).spec.suspend).toBeUndefined()
    expect(await screen.findByText(/changed elsewhere; reopen/)).toBeInTheDocument()
  })

  it('runs now with the pipeline and params of the schedule', async () => {
    const user = userEvent.setup()
    const f = routes({ 'POST /api/envs/p/dev/runs': { body: { name: 'etl-777' } } })
    renderApp('/projects/p/dev?tab=schedules')
    const n = await screen.findByRole('row', { name: /nightly/ })
    await waitFor(() => expect(within(n).getByRole('button', { name: 'Run nightly now' })).toBeEnabled())
    await user.click(within(n).getByRole('button', { name: 'Run nightly now' }))
    await waitFor(() => expect(f.callsTo('POST /api/envs/p/dev/runs')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('POST /api/envs/p/dev/runs')[0].body!)).toEqual({ pipeline: 'etl', params: { day: 'mon' } })
    expect(await screen.findByText('Run etl-777 started')).toBeInTheDocument()
  })

  it('deletes a schedule after saying its runs are kept', async () => {
    const user = userEvent.setup()
    const f = routes({ 'DELETE /api/envs/p/dev/bundle/schedule/nightly': { body: written } })
    renderApp('/projects/p/dev?tab=schedules')
    const n = await screen.findByRole('row', { name: /nightly/ })
    await waitFor(() => expect(within(n).getByRole('button', { name: 'Delete nightly' })).toBeEnabled())
    await user.click(within(n).getByRole('button', { name: 'Delete nightly' }))
    const dialog = await screen.findByRole('dialog', { name: 'Delete schedule "nightly"?' })
    expect(dialog).toHaveTextContent('Its runs are kept')
    await user.click(within(dialog).getByRole('button', { name: 'Delete' }))
    await waitFor(() => expect(f.callsTo('DELETE /api/envs/p/dev/bundle/schedule/nightly')).toHaveLength(1))
    expect(f.callsTo('DELETE /api/envs/p/dev/bundle/schedule/nightly')[0].url.search).toBe('?wait=60')
    expect(await screen.findByText('Schedule "nightly" deleted in dev.')).toBeInTheDocument()
  })

  it('says when there are no schedules, and offers to create one', async () => {
    const user = userEvent.setup()
    routes({ 'GET /api/envs/p/dev': { body: { ...view, schedules: [] } }, 'GET /api/envs/p/dev/bundle': { body: { revision: 1, appliedRevision: 1, objects: [] } } })
    renderApp('/projects/p/dev?tab=schedules')
    expect(await screen.findByText('No schedules')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'New schedule' }))
    expect(await screen.findByRole('dialog', { name: 'New schedule' })).toBeInTheDocument()
  })

  it('edits with the revision of the object it opened', async () => {
    const user = userEvent.setup()
    const f = routes({ 'POST /api/schedules/preview': { body: { times: ['2026-12-17T01:00:00Z'] } }, 'PUT /api/envs/p/dev/bundle/schedule/nightly': { body: written } })
    renderApp('/projects/p/dev?tab=schedules')
    const n = await screen.findByRole('row', { name: /nightly/ })
    await waitFor(() => expect(within(n).getByRole('button', { name: 'Edit nightly' })).toBeEnabled())
    await user.click(within(n).getByRole('button', { name: 'Edit nightly' }))
    const dialog = await screen.findByRole('dialog', { name: 'Edit schedule nightly' })
    await within(dialog).findByRole('list', { name: 'Next fire times' })
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(f.callsTo('PUT /api/envs/p/dev/bundle/schedule/nightly')).toHaveLength(1))
    expect(f.callsTo('PUT /api/envs/p/dev/bundle/schedule/nightly')[0].headers.get('If-Match')).toBe('"rev-n"')
  })

  it('does not run now without the stored schedule, and says why', async () => {
    const f = routes({ 'GET /api/envs/p/dev/bundle': { status: 500, body: { error: 'boom' } } })
    renderApp('/projects/p/dev?tab=schedules')
    const n = await screen.findByRole('row', { name: /nightly/ })
    expect(await within(n).findByText('The bundle cannot be read.')).toBeInTheDocument()
    expect(within(n).getByRole('button', { name: 'Run nightly now' })).toBeDisabled()
    expect(f.callsTo('POST /api/envs/p/dev/runs')).toHaveLength(0)
  })

  it('runs now with the pipeline and params of the stored object, and pauses from what is stored', async () => {
    const user = userEvent.setup()
    // The applied view lags: it still names the old pipeline and says the
    // schedule is paused, while the Bundle has it on report and running.
    const lag = { ...view, schedules: [sched({ name: 'nightly', pipeline: 'etl', suspend: true })] }
    const stored = object('nightly', { pipelineRef: { name: 'report' }, cron: '0 2 * * *', params: { day: 'tue' } })
    const f = routes({
      'GET /api/envs/p/dev': { body: lag },
      'GET /api/envs/p/dev/bundle': { body: { revision: 4, appliedRevision: 3, objects: [stored], objectRevisions: ['rev-n'] } },
      'POST /api/envs/p/dev/runs': { body: { name: 'report-1' } },
      'PUT /api/envs/p/dev/bundle/schedule/nightly': { body: written },
    })
    renderApp('/projects/p/dev?tab=schedules')
    const n = await screen.findByRole('row', { name: /nightly/ })
    expect(within(n).getByText('Paused')).toBeInTheDocument()
    await waitFor(() => expect(within(n).getByRole('button', { name: 'Pause nightly' })).toBeEnabled())
    await user.click(within(n).getByRole('button', { name: 'Run nightly now' }))
    await waitFor(() => expect(f.callsTo('POST /api/envs/p/dev/runs')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('POST /api/envs/p/dev/runs')[0].body!)).toEqual({ pipeline: 'report', params: { day: 'tue' } })
    await user.click(within(n).getByRole('button', { name: 'Pause nightly' }))
    await waitFor(() => expect(f.callsTo('PUT /api/envs/p/dev/bundle/schedule/nightly')).toHaveLength(1))
    expect(JSON.parse(f.callsTo('PUT /api/envs/p/dev/bundle/schedule/nightly')[0].body!).spec.suspend).toBe(true)
    expect(await screen.findByText('Schedule "nightly" paused in dev.')).toBeInTheDocument()
  })

  it('says a schedule waits for the operator, and hides Next when not ready', async () => {
    const waiting = { ...view, schedules: [sched({ name: 'nightly', ready: false, message: '', nextScheduleTime: '2026-12-17T01:00:00Z' })] }
    routes({ 'GET /api/envs/p/dev': { body: waiting } })
    renderApp('/projects/p/dev?tab=schedules')
    const n = await screen.findByRole('row', { name: /nightly/ })
    expect(within(n).getByText('Not ready')).toBeInTheDocument()
    expect(n).toHaveTextContent('waiting for the operator')
    expect(within(n).getByLabelText('Next')).toHaveTextContent('—')
  })

  it('truncates long schedule and run names, with the full name in a title', async () => {
    const long = 'a'.repeat(63)
    const run = 'r'.repeat(72)
    const wide = { ...view, schedules: [sched({ name: long, lastRun: { name: run, phase: 'Running' } })] }
    routes({ 'GET /api/envs/p/dev': { body: wide } })
    renderApp('/projects/p/dev?tab=schedules')
    const name = await screen.findByText(long)
    expect(name).toHaveClass('truncate')
    expect(name).toHaveAttribute('title', long)
    const link = screen.getByRole('link', { name: run })
    expect(link).toHaveClass('truncate')
    expect(link).toHaveAttribute('title', run)
  })

  it('keeps an open dialog and what is typed in it when a read of the view fails', async () => {
    const user = userEvent.setup()
    let fail = false
    routes({ 'GET /api/envs/p/dev': () => (fail ? { status: 500, body: { error: 'boom' } } : { body: view }) })
    const { client } = renderApp('/projects/p/dev?tab=schedules')
    await screen.findByRole('row', { name: /nightly/ })
    await user.click(screen.getByRole('button', { name: 'New schedule' }))
    const dialog = await screen.findByRole('dialog', { name: 'New schedule' })
    await user.type(within(dialog).getByRole('textbox', { name: 'Name' }), 'kept')
    fail = true
    await act(() => client.refetchQueries({ queryKey: ['env', 'p', 'dev'] }))
    await waitFor(() => expect(client.getQueryState(['env', 'p', 'dev'])?.status).toBe('error'))
    expect(screen.queryByText('Schedules cannot be read')).toBeNull()
    expect(within(screen.getByRole('dialog', { name: 'New schedule' })).getByRole('textbox', { name: 'Name' })).toHaveValue('kept')
  })

  it('keeps the dialog of the first schedule while its row arrives, and closes it once saved', async () => {
    const user = userEvent.setup()
    let done: (r: { body: typeof written }) => void = () => {}
    routes({
      'GET /api/envs/p/dev': { body: { ...view, schedules: [] } },
      'GET /api/envs/p/dev/bundle': { body: { ...bundle, objects: [], objectRevisions: [] } },
      'POST /api/schedules/preview': { body: { times: ['2026-12-17T02:00:00Z'] } },
      'PUT /api/envs/p/dev/bundle/schedule/first': () => new Promise((resolve) => (done = resolve)),
    })
    renderApp('/projects/p/dev?tab=schedules')
    await user.click(await screen.findByRole('button', { name: 'New schedule' }))
    const dialog = await screen.findByRole('dialog')
    await user.type(within(dialog).getByRole('textbox', { name: 'Name' }), 'first')
    await user.click(within(dialog).getByRole('combobox', { name: 'Pipeline' }))
    await user.click(screen.getByRole('option', { name: 'etl' }))
    await user.type(within(dialog).getByRole('textbox', { name: 'Cron' }), '0 2 * * *')
    await within(dialog).findByRole('list', { name: 'Next fire times' })
    await user.click(within(dialog).getByRole('button', { name: 'Save' }))

    // The applier made the Schedule before the write answered: the row
    // comes over the event stream while the dialog still waits.
    const es = FakeEventSource.instances.find((e) => e.url.includes('/events'))!
    act(() => es.emit('env', { project: 'p', env: 'dev', view: { ...view, schedules: [sched({ name: 'first' })] } }))
    expect(await screen.findByRole('row', { name: /first/, hidden: true })).toBeInTheDocument()
    expect(within(screen.getByRole('dialog')).getByRole('textbox', { name: 'Name' })).toHaveValue('first')

    await act(async () => done({ body: written }))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    expect(await screen.findByText('Schedule "first" saved in dev.')).toBeInTheDocument()
  })
})
