import { QueryClientProvider } from '@tanstack/react-query'
import { cleanup, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router-dom'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { BundleWriteResult, NotifierObject } from '../../lib/types'
import { testQueryClient } from '../../test/render'
import { mockFetch, type Route } from '../../test/server'
import { NotifierDialog } from './NotifierDialog'

const put = 'PUT /api/envs/p/dev/bundle/notifier/ops'
const bundle = 'GET /api/envs/p/dev/bundle'
const secrets = 'GET /api/envs/p/dev/secrets'
const ok: BundleWriteResult = { revision: 5, applied: true, message: '', valid: null, validMessage: '' }
const emptyBundle = { body: { revision: 4, appliedRevision: 4, objects: [], objectRevisions: [] } }

function setup(opts: { notifier?: NotifierObject; revision?: string; routes?: Record<string, Route> } = {}) {
  const f = mockFetch({ [bundle]: emptyBundle, [put]: { body: ok }, [secrets]: { body: { secrets: ['ops-webhook', 'other'] } }, ...opts.routes })
  const onClose = vi.fn()
  const onSaved = vi.fn()
  render(
    <QueryClientProvider client={testQueryClient()}>
      <MemoryRouter>
        <NotifierDialog
          project="p"
          env="dev"
          notifier={opts.notifier}
          revision={opts.revision}
          existing={['taken']}
          pipelines={['etl', 'report']}
          onClose={onClose}
          onSaved={onSaved}
        />
      </MemoryRouter>
    </QueryClientProvider>,
  )
  return { f, onClose, onSaved, user: userEvent.setup(), dialog: screen.getByRole('dialog') }
}

const field = (d: HTMLElement, name: string) => within(d).getByRole('textbox', { name })
const saveButton = (d: HTMLElement) => within(d).getByRole('button', { name: 'Save' })

async function pick(user: ReturnType<typeof userEvent.setup>, d: HTMLElement, label: string, option: string) {
  await user.click(within(d).getByRole('combobox', { name: label }))
  await user.click(await screen.findByRole('option', { name: option }))
}

// fillNew fills what a new Notifier needs: a name, a format and a Secret.
async function fillNew(user: ReturnType<typeof userEvent.setup>, d: HTMLElement, format = 'Slack') {
  await user.type(field(d, 'Name'), 'ops')
  await pick(user, d, 'Format', format)
  await pick(user, d, 'Secret', 'ops-webhook')
}

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('NotifierDialog: create', () => {
  it('writes only what was set, and only if no Notifier of its name is stored', async () => {
    const { f, onClose, onSaved, user, dialog } = setup()
    expect(saveButton(dialog)).toBeDisabled()
    await fillNew(user, dialog)
    await user.click(saveButton(dialog))
    await waitFor(() => expect(onClose).toHaveBeenCalled())
    const req = f.callsTo(put)[0]
    expect(JSON.parse(req.body!)).toEqual({
      apiVersion: 'runnel.stream/v1alpha1',
      kind: 'Notifier',
      metadata: { name: 'ops' },
      spec: { format: 'slack', secretRef: { name: 'ops-webhook' } },
    })
    expect(req.url.search).toBe('?wait=10')
    expect(req.headers.get('If-None-Match')).toBe('*')
    expect(req.headers.get('If-Match')).toBeNull()
    expect(onSaved).toHaveBeenCalledWith('ops', ok)
  })

  it('never asks for a URL, and says which keys the Secret needs', async () => {
    const { user, dialog } = setup()
    expect(within(dialog).queryByRole('textbox', { name: /url$/i })).toBeNull()
    expect(dialog).toHaveTextContent('Create it on the Secrets tab (opens in a new tab) with the webhook URL under the key below')
    const link = within(dialog).getByRole('link', { name: 'Secrets tab (opens in a new tab)' })
    expect(link).toHaveAttribute('href', '/projects/p/dev?tab=secrets')
    expect(link).toHaveAttribute('target', '_blank')
    expect(link).toHaveAttribute('rel', 'noopener noreferrer')
    expect(within(dialog).getByRole('group', { name: 'Events' })).toHaveAccessibleDescription('A run a person cancels is never reported.')
    expect(within(dialog).getByRole('combobox', { name: 'Format' })).toHaveAccessibleDescription(
      "Slack: one line of text. JSON: the run's details; signed with HMAC-SHA256 when a signing key is set.",
    )
    expect(within(dialog).getByText(/The Secret needs the key/)).toHaveTextContent('The Secret needs the key url.')
    await pick(user, dialog, 'Format', 'JSON')
    await user.type(field(dialog, 'Signing key'), 'sig')
    expect(within(dialog).getByText(/The Secret needs the key/)).toHaveTextContent('The Secret needs the keys url and sig.')
  })

  it('offers the signing key for json only, and drops it for Slack', async () => {
    const { f, onClose, user, dialog } = setup()
    expect(within(dialog).queryByRole('textbox', { name: 'Signing key' })).toBeNull()
    await fillNew(user, dialog, 'JSON')
    await user.type(field(dialog, 'Signing key'), 'sig')
    await user.click(within(dialog).getByRole('checkbox', { name: 'Succeeded' }))
    await user.click(within(dialog).getByRole('checkbox', { name: 'report' }))
    await pick(user, dialog, 'Format', 'Slack')
    expect(within(dialog).queryByRole('textbox', { name: 'Signing key' })).toBeNull()
    await user.click(saveButton(dialog))
    await waitFor(() => expect(onClose).toHaveBeenCalled())
    expect(JSON.parse(f.callsTo(put)[0].body!).spec).toEqual({
      events: ['failed', 'succeeded'],
      pipelines: ['report'],
      format: 'slack',
      secretRef: { name: 'ops-webhook' },
    })
  })

  it('keeps Save off with no event checked', async () => {
    const { f, user, dialog } = setup()
    await fillNew(user, dialog)
    expect(saveButton(dialog)).toBeEnabled()
    await user.click(within(dialog).getByRole('checkbox', { name: 'Failed' }))
    expect(saveButton(dialog)).toBeDisabled()
    expect(dialog).toHaveTextContent('Check at least one event.')
    await user.click(saveButton(dialog))
    expect(f.callsTo(put)).toHaveLength(0)
  })

  it('flags a URL typed as a key', async () => {
    const { user, dialog } = setup()
    await fillNew(user, dialog, 'JSON')
    await user.type(field(dialog, 'URL key'), 'https://x')
    expect(field(dialog, 'URL key')).toHaveAccessibleDescription(/Put the URL in the Secret, not here\./)
    expect(saveButton(dialog)).toBeDisabled()
    await user.clear(field(dialog, 'URL key'))
    expect(saveButton(dialog)).toBeEnabled()
    await user.type(field(dialog, 'Signing key'), 'HTTP://x')
    expect(field(dialog, 'Signing key')).toHaveAccessibleDescription(/Put the URL in the Secret, not here\./)
    expect(saveButton(dialog)).toBeDisabled()

    await user.clear(field(dialog, 'Signing key'))
    for (const t of ['hooks.slack.com/services/x', 'x://y']) {
      await user.clear(field(dialog, 'URL key'))
      await user.type(field(dialog, 'URL key'), t)
      expect(field(dialog, 'URL key')).toHaveAccessibleDescription(/^Put the URL in the Secret, not here\./)
      expect(saveButton(dialog)).toBeDisabled()
    }
    await user.clear(field(dialog, 'URL key'))
    await user.type(field(dialog, 'URL key'), 'a b')
    expect(field(dialog, 'URL key')).toHaveAccessibleDescription(/^Only letters/)
  })

  it('refuses a name that is taken or not a DNS label', async () => {
    const { user, dialog } = setup()
    await user.type(field(dialog, 'Name'), 'taken')
    expect(field(dialog, 'Name')).toHaveAccessibleDescription('dev already has a notifier named taken.')
    await user.clear(field(dialog, 'Name'))
    await user.type(field(dialog, 'Name'), 'Ops')
    expect(field(dialog, 'Name')).toHaveAccessibleDescription(/Only lowercase letters/)
  })

  it('says a timed-out save may not have been applied, and stays open', async () => {
    const { onClose, user, dialog } = setup({
      routes: { [put]: { status: 504, body: { revision: 5, message: 'the applier did not report within 10s', error: 'the applier did not report within 10s', objectRevision: 'rev-1' } } },
    })
    await fillNew(user, dialog)
    await user.click(saveButton(dialog))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent('The change may not have been applied: the applier did not report within 10s')
    expect(onClose).not.toHaveBeenCalled()
    expect(field(dialog, 'Name')).toBeDisabled()
  })

  it('saves again after a timeout against the revision the timed-out write got', async () => {
    const answers: Route[] = [
      { status: 504, body: { revision: 5, error: 'the applier did not report within 10s', objectRevision: 'rev-1' } },
      { body: { ...ok, revision: 6, objectRevision: 'rev-2' } },
    ]
    const { f, onClose, user, dialog } = setup({ routes: { [put]: () => answers.shift() as { body: unknown } } })
    await fillNew(user, dialog)
    await user.click(saveButton(dialog))
    await within(dialog).findByRole('alert')
    await user.click(saveButton(dialog))
    await waitFor(() => expect(onClose).toHaveBeenCalled())
    const calls = f.callsTo(put)
    expect(calls[0].headers.get('If-None-Match')).toBe('*')
    expect(calls[1].headers.get('If-Match')).toBe('"rev-1"')
    expect(calls[1].headers.get('If-None-Match')).toBeNull()
  })

  it('says when a Notifier of its name was added meanwhile', async () => {
    const { onClose, user, dialog } = setup({ routes: { [put]: { status: 412, body: { error: 'Notifier ops already exists' } } } })
    await fillNew(user, dialog)
    await user.click(saveButton(dialog))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent(
      'A notifier named ops was added to the bundle meanwhile; it was not replaced. Close this and edit that notifier instead.',
    )
    expect(onClose).not.toHaveBeenCalled()
  })
})

describe('NotifierDialog: edit', () => {
  const stored: NotifierObject = {
    apiVersion: 'runnel.stream/v1alpha1',
    kind: 'Notifier',
    metadata: { name: 'ops', labels: { team: 'a' } },
    spec: {
      events: ['failed'],
      pipelines: ['etl', 'gone'],
      format: 'json',
      secretRef: { name: 'ops-webhook', urlKey: 'hook', signingKey: 'sig' },
      future: { x: 1 },
    },
  }

  it('sends the revision it opened with, keeps what it does not know, and drops what is cleared', async () => {
    const { f, onClose, user, dialog } = setup({ notifier: stored, revision: 'rev-n' })
    expect(field(dialog, 'Name')).toHaveValue('ops')
    expect(field(dialog, 'Name')).toBeDisabled()
    expect(field(dialog, 'URL key')).toHaveValue('hook')
    expect(field(dialog, 'Signing key')).toHaveValue('sig')
    expect(within(dialog).getByRole('checkbox', { name: 'gone (not found)' })).toBeChecked()

    await user.clear(field(dialog, 'Signing key'))
    await user.click(within(dialog).getByRole('checkbox', { name: 'gone (not found)' }))
    await user.click(within(dialog).getByRole('switch', { name: 'Paused' }))
    await user.click(saveButton(dialog))
    await waitFor(() => expect(onClose).toHaveBeenCalled())
    expect(f.callsTo(bundle)).toHaveLength(0)
    const req = f.callsTo(put)[0]
    expect(req.headers.get('If-Match')).toBe('"rev-n"')
    expect(req.headers.get('If-None-Match')).toBeNull()
    expect(JSON.parse(req.body!)).toEqual({
      apiVersion: 'runnel.stream/v1alpha1',
      kind: 'Notifier',
      metadata: { name: 'ops', labels: { team: 'a' } },
      spec: { events: ['failed'], pipelines: ['etl'], format: 'json', secretRef: { name: 'ops-webhook', urlKey: 'hook' }, suspend: true, future: { x: 1 } },
    })
  })

  it('says when the notifier changed elsewhere', async () => {
    const { onClose, user, dialog } = setup({
      notifier: stored,
      revision: 'rev-n',
      routes: { [put]: { status: 412, body: { error: 'Notifier ops was changed since it was read' } } },
    })
    await user.click(saveButton(dialog))
    expect(await within(dialog).findByRole('alert')).toHaveTextContent(/changed elsewhere; close and reopen/)
    expect(onClose).not.toHaveBeenCalled()
  })

  it('shows a stored Secret that is not listed', async () => {
    const { dialog } = setup({ notifier: { ...stored, spec: { ...stored.spec, secretRef: { name: 'lost' } } } })
    await waitFor(() => expect(within(dialog).getByRole('combobox', { name: 'Secret' })).toHaveTextContent('lost (not found)'))
  })
})
