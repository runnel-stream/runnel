import { QueryClientProvider } from '@tanstack/react-query'
import { cleanup, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { BundleWriteResult, QueueObject } from '../../lib/types'
import { testQueryClient } from '../../test/render'
import { mockFetch, type MockAnswer, type Route } from '../../test/server'
import { QueueDialog } from './QueueDialog'

const put = 'PUT /api/envs/p/dev/bundle/queue/videos'
const bundle = 'GET /api/envs/p/dev/bundle'
const ok: BundleWriteResult = { revision: 5, applied: true, message: '', valid: null, validMessage: '' }
const emptyBundle = { body: { revision: 4, appliedRevision: 4, objects: [] } }

function setup(opts: { queue?: QueueObject; routes?: Record<string, Route>; existing?: string[] } = {}) {
  const f = mockFetch({ [bundle]: emptyBundle, [put]: { body: ok }, ...opts.routes })
  const onClose = vi.fn()
  const onSaved = vi.fn()
  render(
    <QueryClientProvider client={testQueryClient()}>
      <QueueDialog
        project="p"
        env="dev"
        queue={opts.queue}
        existing={opts.existing ?? ['jobs']}
        pipelines={['etl', 'broken']}
        onClose={onClose}
        onSaved={onSaved}
      />
    </QueryClientProvider>,
  )
  return { f, onClose, onSaved, user: userEvent.setup(), dialog: screen.getByRole('dialog') }
}

const field = (d: HTMLElement, name: string) => within(d).getByRole('textbox', { name })
const saveButton = (d: HTMLElement) => within(d).getByRole('button', { name: 'Save' })

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('QueueDialog: create', () => {
  it('shows why Save is off when the name typed is now in the list, untouched since', async () => {
    mockFetch({ [bundle]: emptyBundle, [put]: { body: ok } })
    const client = testQueryClient()
    const tree = (existing: string[]) => (
      <QueryClientProvider client={client}>
        <QueueDialog project="p" env="dev" existing={existing} pipelines={['etl']} onClose={() => {}} onSaved={() => {}} />
      </QueryClientProvider>
    )
    const r = render(tree(['jobs']))
    const user = userEvent.setup()
    const dialog = screen.getByRole('dialog')
    await user.type(field(dialog, 'Name'), 'videos')
    expect(saveButton(dialog)).toBeEnabled()
    // The list read again after a create whose answer was lost.
    r.rerender(tree(['jobs', 'videos']))
    expect(saveButton(dialog)).toBeDisabled()
    expect(field(dialog, 'Name')).toHaveAccessibleDescription('dev already has a queue named videos.')
  })

  it('checks every field, shows the limits, and writes only what was set', async () => {
    const { f, onClose, onSaved, user, dialog } = setup()
    const save = saveButton(dialog)
    expect(save).toBeDisabled()

    await user.type(field(dialog, 'Name'), 'Jobs')
    expect(field(dialog, 'Name')).toHaveAccessibleDescription(/Only lowercase letters/)
    await user.clear(field(dialog, 'Name'))
    await user.type(field(dialog, 'Name'), 'jobs')
    expect(field(dialog, 'Name')).toHaveAccessibleDescription('dev already has a queue named jobs.')
    expect(save).toBeDisabled()
    await user.clear(field(dialog, 'Name'))
    await user.type(field(dialog, 'Name'), 'videos')
    expect(save).toBeEnabled()

    await user.click(within(dialog).getByRole('combobox', { name: 'Pipeline' }))
    expect(screen.getByRole('option', { name: 'None (items wait)' })).toBeInTheDocument()
    await user.click(screen.getByRole('option', { name: 'etl' }))

    await user.type(field(dialog, 'Max concurrent'), '0')
    expect(within(dialog).getByText('0 pauses the queue.')).toBeInTheDocument()
    await user.type(field(dialog, 'Max concurrent'), '3')
    expect(within(dialog).queryByText('0 pauses the queue.')).toBeNull()
    await user.clear(field(dialog, 'Max concurrent'))
    await user.type(field(dialog, 'Max concurrent'), '1001')
    expect(field(dialog, 'Max concurrent')).toHaveAccessibleDescription(/At most 1000\./)
    expect(save).toBeDisabled()
    await user.clear(field(dialog, 'Max concurrent'))
    await user.type(field(dialog, 'Max concurrent'), '8')

    await user.type(field(dialog, 'Max attempts'), '0')
    expect(field(dialog, 'Max attempts')).toHaveAccessibleDescription(/At least 1\./)
    expect(save).toBeDisabled()
    await user.clear(field(dialog, 'Max attempts'))
    await user.type(field(dialog, 'Max attempts'), '2.5')
    expect(field(dialog, 'Max attempts')).toHaveAccessibleDescription(/A whole number, 1 to 100\./)
    await user.clear(field(dialog, 'Max attempts'))
    await user.type(field(dialog, 'Max attempts'), '5')

    await user.type(field(dialog, 'Max restarts'), '1001')
    expect(field(dialog, 'Max restarts')).toHaveAccessibleDescription(/At most 1000\./)
    await user.clear(field(dialog, 'Max restarts'))

    await user.type(field(dialog, 'Item timeout'), '7d')
    expect(field(dialog, 'Item timeout')).toHaveAccessibleDescription(/A duration such as/)
    expect(save).toBeDisabled()
    await user.clear(field(dialog, 'Item timeout'))

    // min above the default max (10m) is refused, as the CRD refuses it.
    await user.type(field(dialog, 'Backoff min'), '20m')
    expect(within(dialog).getByText(/Backoff max must not be less than min/)).toBeInTheDocument()
    expect(save).toBeDisabled()
    await user.type(field(dialog, 'Backoff max'), '1h')
    expect(within(dialog).queryByText(/Backoff max must not be less than min/)).toBeNull()

    await user.type(field(dialog, 'Keep runs'), '48h')
    expect(save).toBeEnabled()
    await user.click(save)

    await waitFor(() => expect(onClose).toHaveBeenCalled())
    expect(f.callsTo(bundle)).toHaveLength(1)
    expect(JSON.parse(f.callsTo(put)[0].body!)).toEqual({
      apiVersion: 'runnel.stream/v1alpha1',
      kind: 'Queue',
      metadata: { name: 'videos' },
      spec: { pipelineRef: { name: 'etl' }, maxConcurrent: 8, maxAttempts: 5, retryBackoff: { min: '20m', max: '1h' }, keepRuns: '48h' },
    })
    expect(f.callsTo(put)[0].url.search).toBe('?wait=10')
    expect(onSaved).toHaveBeenCalledWith('videos', ok)
  })

  it('writes an empty spec when nothing is set, so every default applies', async () => {
    const { f, onClose, user, dialog } = setup()
    await user.type(field(dialog, 'Name'), 'videos')
    await user.click(saveButton(dialog))
    await waitFor(() => expect(onClose).toHaveBeenCalled())
    expect(JSON.parse(f.callsTo(put)[0].body!)).toEqual({ apiVersion: 'runnel.stream/v1alpha1', kind: 'Queue', metadata: { name: 'videos' }, spec: {} })
  })

  it('does not replace a queue of that name made meanwhile elsewhere', async () => {
    const { f, onClose, user, dialog } = setup({
      routes: {
        [bundle]: { body: { revision: 5, appliedRevision: 5, objects: [{ apiVersion: 'runnel.stream/v1alpha1', kind: 'Queue', metadata: { name: 'videos' } }] } },
      },
    })
    await user.type(field(dialog, 'Name'), 'videos')
    await user.click(saveButton(dialog))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent('A queue named videos was added to the bundle meanwhile; it was not replaced.')
    expect(f.callsTo(put)).toHaveLength(0)
    expect(onClose).not.toHaveBeenCalled()
  })

  it('does not write when the bundle cannot be read first', async () => {
    const { f, user, dialog } = setup({ routes: { [bundle]: { status: 500, body: { error: 'boom' } } } })
    await user.type(field(dialog, 'Name'), 'videos')
    await user.click(saveButton(dialog))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent('boom')
    expect(f.callsTo(put)).toHaveLength(0)
  })

  it("shows the applier's message when it did not apply, stays open, and a second save edits its own write", async () => {
    const { f, onClose, user, dialog } = setup({
      routes: { [put]: { body: { ...ok, applied: false, message: 'Queue.runnel.stream "videos" is invalid: spec.maxAttempts' } } },
    })
    await user.type(field(dialog, 'Name'), 'videos')
    await user.click(saveButton(dialog))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent('Not applied: Queue.runnel.stream "videos" is invalid: spec.maxAttempts')
    expect(onClose).not.toHaveBeenCalled()
    // The name is now its own write's: it cannot change, and the bundle
    // holding it does not stop the next save.
    expect(field(dialog, 'Name')).toBeDisabled()
    await user.click(saveButton(dialog))
    await waitFor(() => expect(f.callsTo(put)).toHaveLength(2))
    expect(f.callsTo(bundle)).toHaveLength(1)
  })

  it('says a timed-out save may not have been applied, and stays open', async () => {
    const { onClose, user, dialog } = setup({
      routes: { [put]: { status: 504, body: { revision: 5, message: 'the applier did not report within 10s; the write stays (revision 5)', error: 'the applier did not report within 10s; the write stays (revision 5)' } } },
    })
    await user.type(field(dialog, 'Name'), 'videos')
    await user.click(saveButton(dialog))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent(
      'The change may not have been applied: the applier did not report within 10s; the write stays (revision 5)',
    )
    expect(onClose).not.toHaveBeenCalled()
  })

  it('locks the name after a create that timed out: the write stays', async () => {
    const { f, user, dialog } = setup({
      routes: { [put]: { status: 504, body: { revision: 5, message: 'the applier did not report within 10s', error: 'the applier did not report within 10s' } } },
    })
    await user.type(field(dialog, 'Name'), 'videos')
    await user.click(saveButton(dialog))
    await within(dialog).findByRole('alert')
    expect(field(dialog, 'Name')).toBeDisabled()
    await user.click(saveButton(dialog))
    await waitFor(() => expect(f.callsTo(put)).toHaveLength(2))
    expect(f.callsTo(bundle)).toHaveLength(1)
  })

  it('after a save that could not reach the console, says the queue now in the bundle may be its own', async () => {
    let reads = 0
    const { f, user, dialog } = setup({
      routes: {
        [bundle]: () => (reads++ === 0 ? emptyBundle : { body: { revision: 5, appliedRevision: 5, objects: [{ apiVersion: 'runnel.stream/v1alpha1', kind: 'Queue', metadata: { name: 'videos' } }] } }),
        [put]: () => {
          throw new TypeError('Failed to fetch')
        },
      },
    })
    await user.type(field(dialog, 'Name'), 'videos')
    await user.click(saveButton(dialog))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent(/may not have been applied/)
    await user.click(saveButton(dialog))
    await waitFor(() =>
      expect(within(dialog).getByRole('alert')).toHaveTextContent('A queue named "videos" is in the bundle now, perhaps from your earlier save; it was not replaced.'),
    )
    expect(f.callsTo(put)).toHaveLength(1)
  })

  it('says a save that could not reach the console may not have been applied', async () => {
    const { user, dialog } = setup({
      routes: {
        [put]: () => {
          throw new TypeError('Failed to fetch')
        },
      },
    })
    await user.type(field(dialog, 'Name'), 'videos')
    await user.click(saveButton(dialog))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent(/^The change may not have been applied: the console cannot be reached/)
  })

  it('sends one save at a time', async () => {
    let release!: (a: MockAnswer) => void
    const { f, user, dialog } = setup({ routes: { [put]: () => new Promise<MockAnswer>((r) => (release = r)) } })
    await user.type(field(dialog, 'Name'), 'videos')
    await user.click(saveButton(dialog))
    await waitFor(() => expect(f.callsTo(put)).toHaveLength(1))
    expect(saveButton(dialog)).toBeDisabled()
    await user.click(saveButton(dialog))
    expect(f.callsTo(put)).toHaveLength(1)
    release({ body: ok })
  })
})

describe('QueueDialog: edit', () => {
  const stored: QueueObject = {
    apiVersion: 'runnel.stream/v1alpha1',
    kind: 'Queue',
    metadata: { name: 'videos', labels: { team: 'a' } },
    spec: { pipelineRef: { name: 'gone' }, maxConcurrent: 4, retryBackoff: { min: '5s', jitter: true }, keepFinished: '24h', future: { x: 1 } },
  }

  it('opens with the stored spec, keeps what it does not know, and drops what is cleared', async () => {
    const { f, onClose, user, dialog } = setup({ queue: stored, existing: ['jobs', 'videos'] })
    expect(field(dialog, 'Name')).toHaveValue('videos')
    expect(field(dialog, 'Name')).toBeDisabled()
    expect(within(dialog).getByRole('combobox', { name: 'Pipeline' })).toHaveTextContent('gone (not found)')
    expect(field(dialog, 'Max concurrent')).toHaveValue('4')
    expect(field(dialog, 'Backoff min')).toHaveValue('5s')
    expect(field(dialog, 'Keep finished items')).toHaveValue('24h')
    expect(field(dialog, 'Max attempts')).toHaveValue('')

    await user.clear(field(dialog, 'Keep finished items'))
    await user.clear(field(dialog, 'Backoff min'))
    await user.clear(field(dialog, 'Max concurrent'))
    await user.type(field(dialog, 'Max concurrent'), '2')
    await user.click(saveButton(dialog))
    await waitFor(() => expect(onClose).toHaveBeenCalled())
    // An edit does not read the bundle first: the queue is its own.
    expect(f.callsTo(bundle)).toHaveLength(0)
    expect(JSON.parse(f.callsTo(put)[0].body!)).toEqual({
      apiVersion: 'runnel.stream/v1alpha1',
      kind: 'Queue',
      metadata: { name: 'videos', labels: { team: 'a' } },
      spec: { pipelineRef: { name: 'gone' }, maxConcurrent: 2, retryBackoff: { jitter: true }, future: { x: 1 } },
    })
  })

  it('flags stored values out of range or of the wrong type at open, and saves only once they are fixed', async () => {
    const odd = {
      ...stored,
      spec: { maxConcurrent: 5000, maxAttempts: 'many', itemTimeout: 30, maxRestarts: null, retryBackoff: { min: '1h' } },
    } as unknown as QueueObject
    const { f, onClose, user, dialog } = setup({ queue: odd, existing: ['videos'] })
    expect(field(dialog, 'Max concurrent')).toHaveValue('5000')
    expect(field(dialog, 'Max concurrent')).toHaveAccessibleDescription(/At most 1000\./)
    expect(field(dialog, 'Max attempts')).toHaveValue('many')
    expect(field(dialog, 'Max attempts')).toHaveAccessibleDescription(/A whole number, 1 to 100\./)
    expect(field(dialog, 'Item timeout')).toHaveValue('30')
    expect(field(dialog, 'Item timeout')).toHaveAccessibleDescription(/A duration such as/)
    expect(field(dialog, 'Max restarts')).toHaveValue('')
    expect(within(dialog).getByText(/Backoff max must not be less than min/)).toBeInTheDocument()
    expect(saveButton(dialog)).toBeDisabled()

    await user.clear(field(dialog, 'Max concurrent'))
    await user.clear(field(dialog, 'Max attempts'))
    await user.type(field(dialog, 'Max attempts'), '4')
    await user.clear(field(dialog, 'Item timeout'))
    expect(saveButton(dialog)).toBeDisabled()
    await user.type(field(dialog, 'Backoff max'), '2h')
    expect(saveButton(dialog)).toBeEnabled()
    await user.click(saveButton(dialog))
    await waitFor(() => expect(onClose).toHaveBeenCalled())
    expect(JSON.parse(f.callsTo(put)[0].body!).spec).toEqual({ maxAttempts: 4, retryBackoff: { min: '1h', max: '2h' } })
  })

  it('takes the pipeline away with "None (items wait)"', async () => {
    const { f, onClose, user, dialog } = setup({ queue: stored, existing: ['videos'] })
    await user.click(within(dialog).getByRole('combobox', { name: 'Pipeline' }))
    await user.click(screen.getByRole('option', { name: 'None (items wait)' }))
    await user.click(saveButton(dialog))
    await waitFor(() => expect(onClose).toHaveBeenCalled())
    expect(JSON.parse(f.callsTo(put)[0].body!).spec.pipelineRef).toBeUndefined()
  })
})
