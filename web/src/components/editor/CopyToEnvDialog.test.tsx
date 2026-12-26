import { QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router-dom'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { LAYOUT_KEY, LAYOUT_REMOVE, type Doc } from '../../lib/pipelineDoc'
import { keys } from '../../lib/queries'
import type { PipelineGet, ProjectSummary } from '../../lib/types'
import { testQueryClient } from '../../test/render'
import { mockFetch, type MockAnswer, type Route } from '../../test/server'
import { CopyToEnvDialog } from './CopyToEnvDialog'

const env = (name: string) => ({ name, namespace: `p-${name}`, phase: 'Ready', message: '', appliedRevision: 1 })
const projects: ProjectSummary[] = [
  { name: 'p', environments: [env('dev'), env('prod'), env('stage')] },
  { name: 'other', environments: [env('elsewhere')] },
]

const layout = '{"a":{"x":1,"y":2}}'
const source = {
  apiVersion: 'runnel.stream/v1alpha1',
  kind: 'Pipeline',
  metadata: { name: 'etl', labels: { team: 'data' }, annotations: { [LAYOUT_KEY]: layout }, uid: 'u-1', resourceVersion: '7' },
  spec: { nodes: [{ id: 'a', image: 'reg.test/a:1' }] },
  status: { phase: 'Valid' },
} as unknown as Doc

const sent: Doc = {
  apiVersion: 'runnel.stream/v1alpha1',
  kind: 'Pipeline',
  metadata: { name: 'etl', labels: { team: 'data' }, annotations: { [LAYOUT_KEY]: layout } },
  spec: { nodes: [{ id: 'a', image: 'reg.test/a:1' }] },
}

const GET_PROD = 'GET /api/envs/p/prod/pipelines/etl'
const PUT_PROD = 'PUT /api/envs/p/prod/bundle/pipeline/etl'

const missing: MockAnswer = { status: 404, body: { error: 'no pipeline etl' } }
const applied = (more: object = {}): MockAnswer => ({ body: { revision: 4, applied: true, message: '', valid: true, validMessage: '', ...more } })

function existing(annotations?: Record<string, string>): MockAnswer {
  const g: PipelineGet = {
    object: { apiVersion: 'runnel.stream/v1alpha1', kind: 'Pipeline', metadata: { name: 'etl', ...(annotations ? { annotations } : {}) }, spec: { nodes: [{ id: 'z', image: 'z' }] } },
    valid: true,
    message: '',
    revision: 3,
    appliedRevision: 3,
    objectRevision: '00000000000000aa',
  }
  return { body: g }
}

function setup(routes: Record<string, Route>, opts: { load?: () => Promise<Doc>; project?: ProjectSummary[] } = {}) {
  const f = mockFetch({ 'GET /api/projects': { body: opts.project ?? projects }, ...routes })
  const load = vi.fn(opts.load ?? (() => Promise.resolve(source)))
  const onOpenChange = vi.fn()
  const client = testQueryClient()
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter>
        <CopyToEnvDialog project="p" env="dev" name="etl" open onOpenChange={onOpenChange} load={load} />
      </MemoryRouter>
    </QueryClientProvider>,
  )
  return { f, client, load, onOpenChange, user: userEvent.setup(), dialog: screen.getByRole('dialog', { name: 'Copy to environment' }) }
}

async function pickProd(user: ReturnType<typeof userEvent.setup>, dialog: HTMLElement) {
  await user.click(await within(dialog).findByRole('combobox', { name: 'Target environment' }))
  const options = await screen.findAllByRole('option')
  expect(options.map((o) => o.textContent)).toEqual(['prod', 'stage'])
  await user.click(screen.getByRole('option', { name: 'prod' }))
}

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('CopyToEnvDialog', () => {
  it('copies to a free name in another environment: the object without status, the layout with it', async () => {
    const { f, user, dialog, load } = setup({ [GET_PROD]: missing, [PUT_PROD]: applied() })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    expect(await within(dialog).findByText('Copied to prod and applied.')).toBeInTheDocument()
    expect(load).toHaveBeenCalledTimes(1)
    expect(f.callsTo(GET_PROD)).toHaveLength(1)
    const put = f.callsTo(PUT_PROD)
    expect(put).toHaveLength(1)
    expect(put[0].url.search).toBe('?wait=10')
    expect(JSON.parse(put[0].body!)).toEqual(sent)
    expect(within(dialog).getByRole('link', { name: 'Open etl in prod' })).toHaveAttribute('href', '/projects/p/prod/pipelines/etl')
  })

  it('copies to a free name only while it stays free: If-None-Match: *', async () => {
    const { f, user, dialog } = setup({ [GET_PROD]: missing, [PUT_PROD]: applied() })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    await within(dialog).findByText('Copied to prod and applied.')
    const put = f.callsTo(PUT_PROD)[0]
    expect(put.headers.get('If-None-Match')).toBe('*')
    expect(put.headers.get('If-Match')).toBeNull()
  })

  it('replaces only the pipeline read for the question: If-Match with its revision', async () => {
    const target = existing()
    const { f, user, dialog } = setup({ [GET_PROD]: { body: { ...(target.body as PipelineGet), objectRevision: '00000000000000ab' } }, [PUT_PROD]: applied() })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    await user.click(await within(dialog).findByRole('button', { name: 'Replace' }))
    await within(dialog).findByText('Copied to prod and applied.')
    const put = f.callsTo(PUT_PROD)[0]
    expect(put.headers.get('If-Match')).toBe('"00000000000000ab"')
    expect(put.headers.get('If-None-Match')).toBeNull()
  })

  it('writes nothing over a target whose read did not say which version it is', async () => {
    const { f, user, dialog } = setup({ [GET_PROD]: { body: { ...(existing().body as PipelineGet), objectRevision: undefined } }, [PUT_PROD]: applied() })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    expect(await within(dialog).findByText('The console did not say which version of the pipeline is stored, so nothing was saved.')).toBeInTheDocument()
    expect(within(dialog).queryByRole('button', { name: 'Replace' })).not.toBeInTheDocument()
    expect(within(dialog).getByRole('button', { name: 'Copy' })).toBeEnabled()
    expect(f.callsTo(PUT_PROD)).toHaveLength(0)
  })

  it('shows a refusal when the target changed after it was read, without a link', async () => {
    const msg = 'Pipeline etl already exists'
    const { user, dialog } = setup({ [GET_PROD]: missing, [PUT_PROD]: { status: 412, body: { error: msg, message: msg, objectRevision: '00000000000000cd' } } })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    expect(await within(dialog).findByText('Not copied to prod:')).toBeInTheDocument()
    expect(within(dialog).getByText(msg)).toBeInTheDocument()
    expect(within(dialog).queryByRole('link')).not.toBeInTheDocument()
  })

  it('says when the project has no other environment', async () => {
    const { user, dialog } = setup({}, { project: [{ name: 'p', environments: [env('dev')] }] })
    expect(await within(dialog).findByText('This project has no other environment.')).toBeInTheDocument()
    expect(within(dialog).queryByRole('button', { name: 'Copy' })).not.toBeInTheDocument()
    await user.click(within(dialog).getByRole('button', { name: 'Done' }))
  })

  it('asks before replacing a pipeline of that name, and sends nothing on Back', async () => {
    const { f, user, dialog } = setup({ [GET_PROD]: existing({ [LAYOUT_KEY]: '{"z":{"x":0,"y":0}}' }), [PUT_PROD]: applied() })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    expect(await within(dialog).findByText('Replace pipeline "etl" in prod?')).toBeInTheDocument()
    await user.click(within(dialog).getByRole('button', { name: 'Back' }))
    expect(f.callsTo(PUT_PROD)).toHaveLength(0)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    await user.click(await within(dialog).findByRole('button', { name: 'Replace' }))
    expect(await within(dialog).findByText('Copied to prod and applied.')).toBeInTheDocument()
    expect(JSON.parse(f.callsTo(PUT_PROD)[0].body!)).toEqual(sent)
  })

  it('removes the target’s stored layout when the source has none', async () => {
    const plain = { ...sent, metadata: { name: 'etl' } }
    const { f, user, dialog } = setup({ [GET_PROD]: existing({ [LAYOUT_KEY]: '{"z":{"x":0,"y":0}}' }), [PUT_PROD]: applied() }, { load: () => Promise.resolve(plain) })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    await user.click(await within(dialog).findByRole('button', { name: 'Replace' }))
    await within(dialog).findByText('Copied to prod and applied.')
    expect(JSON.parse(f.callsTo(PUT_PROD)[0].body!)).toEqual({ ...plain, metadata: { name: 'etl', annotations: { [LAYOUT_KEY]: LAYOUT_REMOVE } } })
  })

  it('sends no layout removal when neither has a layout', async () => {
    const plain = { ...sent, metadata: { name: 'etl' } }
    const { f, user, dialog } = setup({ [GET_PROD]: existing(), [PUT_PROD]: applied() }, { load: () => Promise.resolve(plain) })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    await user.click(await within(dialog).findByRole('button', { name: 'Replace' }))
    await within(dialog).findByText('Copied to prod and applied.')
    expect(JSON.parse(f.callsTo(PUT_PROD)[0].body!)).toEqual(plain)
  })

  it('shows the operator’s verdict when the copy is not valid there', async () => {
    const { user, dialog } = setup({ [GET_PROD]: missing, [PUT_PROD]: applied({ valid: false, validMessage: 'node "a": credential gcp-main not granted' }) })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    expect(await within(dialog).findByText('Copied to prod, but it is not valid there:')).toBeInTheDocument()
    expect(within(dialog).getByText('node "a": credential gcp-main not granted')).toBeInTheDocument()
    expect(within(dialog).getByRole('link', { name: 'Open etl in prod' })).toBeInTheDocument()
  })

  it('says when the applier did not apply the copy', async () => {
    const { user, dialog } = setup({ [GET_PROD]: missing, [PUT_PROD]: applied({ applied: false, valid: null, message: 'applier is busy' }) })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    expect(await within(dialog).findByText('Written to the bundle of prod, but not applied yet:')).toBeInTheDocument()
    expect(within(dialog).getByText('applier is busy')).toBeInTheDocument()
  })

  it('on a timeout says the copy may not have been applied, with the link', async () => {
    const { user, dialog } = setup({ [GET_PROD]: missing, [PUT_PROD]: { status: 504, body: { revision: 4, message: 'm', error: 'the applier did not answer in 10s' } } })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    expect(await within(dialog).findByText('The copy may not have been applied:')).toBeInTheDocument()
    expect(within(dialog).getByText('the applier did not answer in 10s')).toBeInTheDocument()
    expect(within(dialog).getByRole('link', { name: 'Open etl in prod' })).toBeInTheDocument()
  })

  it('on a network error says the copy may not have been applied, with the link', async () => {
    const { user, dialog } = setup({
      [GET_PROD]: missing,
      [PUT_PROD]: () => {
        throw new TypeError('Failed to fetch')
      },
    })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    expect(await within(dialog).findByText('The copy may not have been applied:')).toBeInTheDocument()
    expect(within(dialog).getByRole('link', { name: 'Open etl in prod' })).toBeInTheDocument()
  })

  it('shows a refused write without a link', async () => {
    const { user, dialog } = setup({ [GET_PROD]: missing, [PUT_PROD]: { status: 400, body: { error: 'layout annotation is over 64 KiB' } } })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    expect(await within(dialog).findByText('layout annotation is over 64 KiB')).toBeInTheDocument()
    expect(within(dialog).queryByRole('link')).not.toBeInTheDocument()
  })

  it('copies nothing when the target cannot be read', async () => {
    const { f, user, dialog } = setup({ [GET_PROD]: { status: 500, body: { error: 'apiserver down' } }, [PUT_PROD]: applied() })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    expect(await within(dialog).findByText('apiserver down')).toBeInTheDocument()
    expect(f.callsTo(PUT_PROD)).toHaveLength(0)
    expect(within(dialog).getByRole('button', { name: 'Copy' })).toBeEnabled()
  })

  it('copies nothing when the source cannot be had, and says why', async () => {
    const { f, user, dialog } = setup(
      { [GET_PROD]: missing, [PUT_PROD]: applied() },
      { load: () => Promise.reject(new Error('The pipeline could not be saved, so it was not copied: apiserver down')) },
    )
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    expect(await within(dialog).findByText('The pipeline could not be saved, so it was not copied: apiserver down')).toBeInTheDocument()
    await waitFor(() => expect(f.callsTo(GET_PROD)).toHaveLength(0))
    expect(f.callsTo(PUT_PROD)).toHaveLength(0)
  })

  it('does not close while the copy is under way', async () => {
    let release: (a: MockAnswer) => void = () => {}
    const { user, dialog, onOpenChange } = setup({ [GET_PROD]: missing, [PUT_PROD]: () => new Promise<MockAnswer>((r) => (release = r)) })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    await within(dialog).findByText('Copying…')
    await user.keyboard('{Escape}')
    await user.click(within(dialog).getByRole('button', { name: 'Close' }))
    expect(onOpenChange).not.toHaveBeenCalledWith(false)
    release(applied())
    expect(await within(dialog).findByText('Copied to prod and applied.')).toBeInTheDocument()
    await user.keyboard('{Escape}')
    expect(onOpenChange).toHaveBeenCalledWith(false)
  })

  it('keeps the confirm step and the answer when the environments list fails to refresh', async () => {
    let projectsFail = false
    const { user, dialog, client } = setup({
      'GET /api/projects': () => (projectsFail ? { status: 500, body: { error: 'projects down' } } : { body: projects }),
      [GET_PROD]: existing(),
      [PUT_PROD]: applied(),
    })
    await pickProd(user, dialog)
    await user.click(within(dialog).getByRole('button', { name: 'Copy' }))
    await within(dialog).findByText('Replace pipeline "etl" in prod?')
    projectsFail = true
    await act(() => client.refetchQueries({ queryKey: keys.projects() }))
    expect(within(dialog).getByText('Replace pipeline "etl" in prod?')).toBeInTheDocument()
    expect(within(dialog).queryByText('projects down')).not.toBeInTheDocument()
    await user.click(within(dialog).getByRole('button', { name: 'Replace' }))
    expect(await within(dialog).findByText('Copied to prod and applied.')).toBeInTheDocument()
    await act(() => client.refetchQueries({ queryKey: keys.projects() }))
    expect(within(dialog).getByText('Copied to prod and applied.')).toBeInTheDocument()
  })
})
