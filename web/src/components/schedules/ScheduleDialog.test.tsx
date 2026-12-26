import { QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, onTestFinished, vi } from 'vitest'
import type { BundleWriteResult, ScheduleObject } from '../../lib/types'
import { testQueryClient } from '../../test/render'
import { mockFetch, type Route } from '../../test/server'
import { PREVIEW_DEBOUNCE_MS, ScheduleDialog } from './ScheduleDialog'

const put = 'PUT /api/envs/p/dev/bundle/schedule/nightly'
const bundle = 'GET /api/envs/p/dev/bundle'
const preview = 'POST /api/schedules/preview'
const ok: BundleWriteResult = { revision: 5, applied: true, message: '', valid: null, validMessage: '' }
const emptyBundle = { body: { revision: 4, appliedRevision: 4, objects: [], objectRevisions: [] } }
const times = [
  '2026-12-17T02:00:00+01:00',
  '2026-12-18T02:00:00+01:00',
  '2026-12-19T02:00:00+01:00',
  '2026-12-20T02:00:00+01:00',
  '2026-12-21T02:00:00+01:00',
]

function setup(opts: { schedule?: ScheduleObject; revision?: string; routes?: Record<string, Route> } = {}) {
  const f = mockFetch({ [bundle]: emptyBundle, [put]: { body: ok }, [preview]: { body: { times } }, ...opts.routes })
  const onClose = vi.fn()
  const onSaved = vi.fn()
  render(
    <QueryClientProvider client={testQueryClient()}>
      <ScheduleDialog
        project="p"
        env="dev"
        schedule={opts.schedule}
        revision={opts.revision}
        existing={['hourly']}
        pipelines={['etl', 'report']}
        onClose={onClose}
        onSaved={onSaved}
      />
    </QueryClientProvider>,
  )
  return { f, onClose, onSaved, user: userEvent.setup(), dialog: screen.getByRole('dialog') }
}

const field = (d: HTMLElement, name: string) => within(d).getByRole(name === 'Time zone' ? 'combobox' : 'textbox', { name })
const saveButton = (d: HTMLElement) => within(d).getByRole('button', { name: 'Save' })

async function pickPipeline(user: ReturnType<typeof userEvent.setup>, d: HTMLElement, name: string) {
  await user.click(within(d).getByRole('combobox', { name: 'Pipeline' }))
  await user.click(screen.getByRole('option', { name }))
}

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('ScheduleDialog: create', () => {
  it('writes only what was set, and lists the five times of the preview', async () => {
    const { f, onClose, onSaved, user, dialog } = setup()
    expect(saveButton(dialog)).toBeDisabled()
    await user.type(field(dialog, 'Name'), 'nightly')
    await pickPipeline(user, dialog, 'etl')
    await user.type(field(dialog, 'Cron'), '0 2 * * *')
    await user.type(field(dialog, 'Time zone'), 'Europe/Berlin')

    const list = await within(dialog).findByRole('list', { name: 'Next fire times' })
    expect(within(list).getAllByRole('listitem')).toHaveLength(5)
    expect(list).toHaveTextContent('2026-12-17 02:00 +01:00')
    await waitFor(() => expect(f.callsTo(preview).at(-1)?.body).toBe(JSON.stringify({ cron: '0 2 * * *', timeZone: 'Europe/Berlin' })))

    await user.click(saveButton(dialog))
    await waitFor(() => expect(onClose).toHaveBeenCalled())
    expect(f.callsTo(bundle)).toHaveLength(1)
    expect(JSON.parse(f.callsTo(put)[0].body!)).toEqual({
      apiVersion: 'runnel.stream/v1alpha1',
      kind: 'Schedule',
      metadata: { name: 'nightly' },
      spec: { pipelineRef: { name: 'etl' }, cron: '0 2 * * *', timeZone: 'Europe/Berlin' },
    })
    expect(f.callsTo(put)[0].url.search).toBe('?wait=10')
    expect(onSaved).toHaveBeenCalledWith('nightly', ok)
  })

  it("shows the preview's refusal under the cron and keeps Save off", async () => {
    const { f, user, dialog } = setup({
      routes: { [preview]: { status: 400, body: { error: 'expected exactly 5 fields, found 6: [0 0 2 * * *]' } } },
    })
    await user.type(field(dialog, 'Name'), 'nightly')
    await pickPipeline(user, dialog, 'etl')
    await user.type(field(dialog, 'Cron'), '0 0 2 * * *')
    expect(await within(dialog).findByText('expected exactly 5 fields, found 6: [0 0 2 * * *]')).toBeInTheDocument()
    expect(saveButton(dialog)).toBeDisabled()
    await user.click(saveButton(dialog))
    expect(f.callsTo(put)).toHaveLength(0)
  })

  it('checks the starting deadline (1m to 24h), max restarts and params', async () => {
    const { user, dialog } = setup()
    await user.type(field(dialog, 'Name'), 'nightly')
    await pickPipeline(user, dialog, 'etl')
    await user.type(field(dialog, 'Cron'), '0 2 * * *')
    await within(dialog).findByRole('list', { name: 'Next fire times' })
    expect(saveButton(dialog)).toBeEnabled()

    await user.type(field(dialog, 'Starting deadline'), '30s')
    expect(field(dialog, 'Starting deadline')).toHaveAccessibleDescription(/At least 1m\./)
    expect(saveButton(dialog)).toBeDisabled()
    await user.clear(field(dialog, 'Starting deadline'))
    await user.type(field(dialog, 'Starting deadline'), '25h')
    expect(field(dialog, 'Starting deadline')).toHaveAccessibleDescription(/At most 24h\./)
    await user.clear(field(dialog, 'Starting deadline'))
    await user.type(field(dialog, 'Starting deadline'), '1h30m')
    expect(saveButton(dialog)).toBeEnabled()

    await user.type(field(dialog, 'Max restarts'), '1001')
    expect(field(dialog, 'Max restarts')).toHaveAccessibleDescription(/At most 1000\./)
    await user.clear(field(dialog, 'Max restarts'))

    const params = within(dialog).getByLabelText('Params (JSON)')
    await user.type(params, '[[1]')
    expect(params).toHaveAccessibleDescription('Params must be a JSON object.')
    expect(saveButton(dialog)).toBeDisabled()
    await user.clear(params)
    await user.type(params, '{{"day": "mon"}')
    expect(saveButton(dialog)).toBeEnabled()
  })

  it('refuses a name that is taken or not a DNS label', async () => {
    const { user, dialog } = setup()
    await user.type(field(dialog, 'Name'), 'hourly')
    expect(field(dialog, 'Name')).toHaveAccessibleDescription('dev already has a schedule named hourly.')
    await user.clear(field(dialog, 'Name'))
    await user.type(field(dialog, 'Name'), 'Nightly')
    expect(field(dialog, 'Name')).toHaveAccessibleDescription(/Only lowercase letters/)
  })

  it('says a timed-out save may not have been applied, and stays open', async () => {
    const { onClose, user, dialog } = setup({
      routes: { [put]: { status: 504, body: { revision: 5, message: 'the applier did not report within 10s', error: 'the applier did not report within 10s' } } },
    })
    await user.type(field(dialog, 'Name'), 'nightly')
    await pickPipeline(user, dialog, 'etl')
    await user.type(field(dialog, 'Cron'), '0 2 * * *')
    await within(dialog).findByRole('list', { name: 'Next fire times' })
    await user.click(saveButton(dialog))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent('The change may not have been applied: the applier did not report within 10s')
    expect(onClose).not.toHaveBeenCalled()
    expect(field(dialog, 'Name')).toBeDisabled()
  })

  it('writes a new schedule only if none of its name is stored, and says when one was added meanwhile', async () => {
    const { f, onClose, user, dialog } = setup({
      routes: { [put]: { status: 412, body: { error: 'Schedule nightly already exists' } } },
    })
    await user.type(field(dialog, 'Name'), 'nightly')
    await pickPipeline(user, dialog, 'etl')
    await user.type(field(dialog, 'Cron'), '0 2 * * *')
    await within(dialog).findByRole('list', { name: 'Next fire times' })
    await user.click(saveButton(dialog))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent(
      'A schedule named nightly was added to the bundle meanwhile; it was not replaced. Close this and edit that schedule instead.',
    )
    expect(f.callsTo(put)[0].headers.get('If-None-Match')).toBe('*')
    expect(f.callsTo(put)[0].headers.get('If-Match')).toBeNull()
    expect(onClose).not.toHaveBeenCalled()
  })

  it('saves again against the revision its own create got', async () => {
    const answers: BundleWriteResult[] = [
      { revision: 5, applied: false, message: 'pipeline etl is not valid', valid: null, validMessage: '', objectRevision: 'rev-1' },
      { ...ok, revision: 6, objectRevision: 'rev-2' },
    ]
    const { f, onClose, user, dialog } = setup({ routes: { [put]: () => ({ body: answers.shift() }) } })
    await user.type(field(dialog, 'Name'), 'nightly')
    await pickPipeline(user, dialog, 'etl')
    await user.type(field(dialog, 'Cron'), '0 2 * * *')
    await within(dialog).findByRole('list', { name: 'Next fire times' })
    await user.click(saveButton(dialog))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent('Not applied: pipeline etl is not valid')
    await user.click(saveButton(dialog))
    await waitFor(() => expect(onClose).toHaveBeenCalled())
    const calls = f.callsTo(put)
    expect(calls).toHaveLength(2)
    expect(calls[0].headers.get('If-None-Match')).toBe('*')
    expect(calls[1].headers.get('If-Match')).toBe('"rev-1"')
    expect(calls[1].headers.get('If-None-Match')).toBeNull()
  })
})

describe('ScheduleDialog: edit', () => {
  const stored: ScheduleObject = {
    apiVersion: 'runnel.stream/v1alpha1',
    kind: 'Schedule',
    metadata: { name: 'nightly', labels: { team: 'a' } },
    spec: {
      pipelineRef: { name: 'etl' },
      cron: '0 2 * * *',
      timeZone: 'Europe/Berlin',
      startingDeadline: '30m',
      params: { day: 'mon' },
      overlap: 'Allow',
      future: { x: 1 },
    },
  }

  it('opens with the stored spec, keeps what it does not know, and drops what is cleared', async () => {
    const { f, onClose, user, dialog } = setup({ schedule: stored })
    expect(field(dialog, 'Name')).toHaveValue('nightly')
    expect(field(dialog, 'Name')).toBeDisabled()
    expect(field(dialog, 'Cron')).toHaveValue('0 2 * * *')
    expect(field(dialog, 'Time zone')).toHaveValue('Europe/Berlin')
    expect(field(dialog, 'Starting deadline')).toHaveValue('30m')
    expect(within(dialog).getByLabelText('Params (JSON)')).toHaveValue(JSON.stringify({ day: 'mon' }, null, 2))
    await within(dialog).findByRole('list', { name: 'Next fire times' })

    await user.clear(field(dialog, 'Starting deadline'))
    await user.clear(within(dialog).getByLabelText('Params (JSON)'))
    await user.click(within(dialog).getByRole('switch', { name: 'Paused' }))
    await user.click(saveButton(dialog))
    await waitFor(() => expect(onClose).toHaveBeenCalled())
    expect(f.callsTo(bundle)).toHaveLength(0)
    expect(JSON.parse(f.callsTo(put)[0].body!)).toEqual({
      apiVersion: 'runnel.stream/v1alpha1',
      kind: 'Schedule',
      metadata: { name: 'nightly', labels: { team: 'a' } },
      spec: { pipelineRef: { name: 'etl' }, cron: '0 2 * * *', timeZone: 'Europe/Berlin', overlap: 'Allow', suspend: true, future: { x: 1 } },
    })
  })
})

describe('ScheduleDialog: review fixes', () => {
  const stored: ScheduleObject = {
    apiVersion: 'runnel.stream/v1alpha1',
    kind: 'Schedule',
    metadata: { name: 'nightly' },
    spec: { pipelineRef: { name: 'etl' }, cron: '0 2 * * *' },
  }

  // fakeClock makes timers fake but still advancing, so waitFor and the
  // mocks work, and gives a user that knows of them.
  function fakeClock() {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    onTestFinished(() => {
      vi.useRealTimers()
    })
    return userEvent.setup({ advanceTimers: vi.advanceTimersByTime })
  }

  it('turns Save off when a valid name is edited into an invalid one', async () => {
    const { f, user, dialog } = setup()
    await user.type(field(dialog, 'Name'), 'nightly')
    await pickPipeline(user, dialog, 'etl')
    await user.type(field(dialog, 'Cron'), '0 2 * * *')
    await within(dialog).findByRole('list', { name: 'Next fire times' })
    expect(saveButton(dialog)).toBeEnabled()

    await user.type(field(dialog, 'Name'), '-')
    expect(field(dialog, 'Name')).toHaveAttribute('aria-invalid', 'true')
    expect(saveButton(dialog)).toBeDisabled()
    await user.clear(field(dialog, 'Name'))
    expect(saveButton(dialog)).toBeDisabled()
    await user.click(saveButton(dialog))
    expect(f.callsTo(put)).toHaveLength(0)
  })

  it('sends the revision it opened with, and says when the schedule changed elsewhere', async () => {
    const { f, onClose, user, dialog } = setup({
      schedule: stored,
      revision: 'rev-n',
      routes: { [put]: { status: 412, body: { error: 'Schedule nightly was changed since it was read', objectRevision: 'rev-x' } } },
    })
    await within(dialog).findByRole('list', { name: 'Next fire times' })
    await user.click(within(dialog).getByRole('switch', { name: 'Paused' }))
    await user.click(saveButton(dialog))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent(/changed elsewhere; close and reopen/)
    expect(f.callsTo(put)[0].headers.get('If-Match')).toBe('"rev-n"')
    expect(onClose).not.toHaveBeenCalled()
  })

  it('asks for one preview after fast typing, once typing pauses', async () => {
    const user = fakeClock()
    const { f, dialog } = setup()
    await user.type(field(dialog, 'Cron'), '0 2 * * *')
    expect(f.callsTo(preview)).toHaveLength(0)
    await act(() => vi.advanceTimersByTimeAsync(PREVIEW_DEBOUNCE_MS * 3))
    await within(dialog).findByRole('list', { name: 'Next fire times' })
    expect(f.callsTo(preview)).toHaveLength(1)
    expect(f.callsTo(preview)[0].body).toBe(JSON.stringify({ cron: '0 2 * * *', timeZone: '' }))
  })

  it('keeps Save off while the preview of what is typed has not come back', async () => {
    const user = fakeClock()
    const { f, dialog } = setup({
      routes: {
        [preview]: (req) => {
          const { cron } = JSON.parse(req.body!) as { cron: string }
          return cron === '0 2 * * *' ? { body: { times } } : { status: 400, body: { error: 'bad cron' } }
        },
      },
    })
    await user.type(field(dialog, 'Name'), 'nightly')
    await pickPipeline(user, dialog, 'etl')
    await user.type(field(dialog, 'Cron'), '0 2 * * *')
    await act(() => vi.advanceTimersByTimeAsync(PREVIEW_DEBOUNCE_MS * 3))
    await within(dialog).findByRole('list', { name: 'Next fire times' })
    expect(saveButton(dialog)).toBeEnabled()

    await user.type(field(dialog, 'Cron'), ' *')
    expect(saveButton(dialog)).toBeDisabled()
    await user.click(saveButton(dialog))
    expect(f.callsTo(put)).toHaveLength(0)
    await act(() => vi.advanceTimersByTimeAsync(PREVIEW_DEBOUNCE_MS * 3))
    expect(await within(dialog).findByText('bad cron')).toBeInTheDocument()
    expect(saveButton(dialog)).toBeDisabled()
  })

  it('never lets an older preview answer replace a newer one', async () => {
    let release: (a: { body: unknown }) => void = () => {}
    let askedOld = false
    const later = ['2026-12-17T03:00:00Z']
    const { dialog, user } = setup({
      routes: {
        [preview]: (req) => {
          const { cron } = JSON.parse(req.body!) as { cron: string }
          if (cron === '0 2 * * *') {
            askedOld = true
            return new Promise((r) => (release = r))
          }
          return { body: { times: later } }
        },
      },
    })
    const f = field(dialog, 'Cron')
    await user.type(f, '0 2 * * *')
    await waitFor(() => expect(askedOld).toBe(true))
    expect(within(dialog).getByText('Reading the next fire times…')).toBeInTheDocument()
    await user.clear(f)
    await user.type(f, '0 3 * * *')
    const list = await within(dialog).findByRole('list', { name: 'Next fire times' })
    expect(list).toHaveTextContent('2026-12-17 03:00 +00:00')
    release({ body: { times } })
    await new Promise((r) => setTimeout(r, 50))
    expect(within(dialog).getByRole('list', { name: 'Next fire times' })).toHaveTextContent('2026-12-17 03:00 +00:00')
    expect(within(dialog).getByRole('list', { name: 'Next fire times' })).not.toHaveTextContent('2026-12-18')
  })

  it('offers a plain text field for the time zone when the browser cannot list zones', () => {
    vi.stubGlobal('Intl', Object.assign(Object.create(Intl) as typeof Intl, { supportedValuesOf: undefined }))
    const { dialog } = setup()
    const tz = within(dialog).getByRole('textbox', { name: 'Time zone' })
    expect(tz).not.toHaveAttribute('list')
    expect(dialog.querySelector('datalist')).toBeNull()
  })

  it('shows a time zone the server refuses under the time zone field', async () => {
    const { f, user, dialog } = setup({
      routes: {
        [preview]: (req) => {
          const { timeZone } = JSON.parse(req.body!) as { timeZone: string }
          return timeZone === 'Mars/Base' ? { status: 400, body: { error: 'unknown time zone "Mars/Base"' } } : { body: { times } }
        },
      },
    })
    await user.type(field(dialog, 'Name'), 'nightly')
    await pickPipeline(user, dialog, 'etl')
    await user.type(field(dialog, 'Cron'), '0 2 * * *')
    await user.type(field(dialog, 'Time zone'), 'Mars/Base')
    await waitFor(() => expect(field(dialog, 'Time zone')).toHaveAccessibleDescription(/unknown time zone "Mars\/Base"/))
    expect(field(dialog, 'Time zone')).toHaveAttribute('aria-invalid', 'true')
    expect(field(dialog, 'Cron')).not.toHaveAccessibleDescription(/unknown time zone/)
    expect(field(dialog, 'Cron')).not.toHaveAttribute('aria-invalid')
    expect(saveButton(dialog)).toBeDisabled()
    await user.click(saveButton(dialog))
    expect(f.callsTo(put)).toHaveLength(0)
  })

  it('describes the Paused switch and announces the preview', async () => {
    const { dialog } = setup({ schedule: stored })
    expect(within(dialog).getByRole('switch', { name: 'Paused' })).toHaveAccessibleDescription(/Nothing fires while paused/)
    const list = await within(dialog).findByRole('list', { name: 'Next fire times' })
    expect(list.closest('[aria-live="polite"]')).not.toBeNull()
  })
})
