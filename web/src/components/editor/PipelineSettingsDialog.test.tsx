import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { useState } from 'react'
import { describe, expect, it, vi } from 'vitest'
import type { Doc } from '../../lib/pipelineDoc'
import { PipelineSettingsDialog } from './PipelineSettingsDialog'

// A form that cannot draw a schema with a property "boom", standing in
// for any schema the real form might fail on.
vi.mock('../common/ParamsForm', async (importOriginal) => {
  const mod = await importOriginal<typeof import('../common/ParamsForm')>()
  return {
    ...mod,
    ParamsForm: (p: Parameters<typeof mod.ParamsForm>[0]) => {
      const props = (p.schema as { properties?: Record<string, unknown> } | undefined)?.properties
      if (props && 'boom' in props) throw new Error('cannot draw')
      return <mod.ParamsForm {...p} />
    },
  }
})

const base: Doc = {
  apiVersion: 'runnel.stream/v1alpha1',
  kind: 'Pipeline',
  metadata: { name: 'etl', labels: { team: 'data', 'runnel.stream/owner': 'console' }, annotations: { a: 'b' } },
  spec: {
    params: { type: 'object', properties: { day: { type: 'string', title: 'Day' } } },
    nodes: [{ id: 'a', image: 'reg.test/a:1' }],
    retention: { afterEnd: '1h', future: 'kept' } as Doc['spec']['retention'],
    later: { x: 1 },
  } as Doc['spec'],
}

function setup(doc: Doc = base) {
  const onChange = vi.fn<(d: Doc) => void>()
  function Harness() {
    const [open, setOpen] = useState(true)
    return (
      <>
        <button onClick={() => setOpen(true)}>Open</button>
        <PipelineSettingsDialog doc={doc} open={open} onOpenChange={setOpen} onChange={onChange} />
      </>
    )
  }
  render(<Harness />)
  return { onChange, user: userEvent.setup(), dialog: screen.getByRole('dialog', { name: 'Pipeline settings' }) }
}

// Typing { and [ needs escaping in user-event.
const typed = (s: string) => s.replace(/[{[]/g, (c) => c + c)

describe('PipelineSettingsDialog', () => {
  it('edits the params schema with a live preview; refuses what is not JSON or not an object schema', async () => {
    const { user, dialog, onChange } = setup()
    expect(within(dialog).getByLabelText('Day')).toBeInTheDocument()
    const editor = within(dialog).getByRole('textbox', { name: 'Params schema (JSON)' })
    const apply = within(dialog).getByRole('button', { name: 'Apply' })

    await user.clear(editor)
    await user.type(editor, typed('{"type":"object","properties":{"limit":{"type":"integer","title":"Limit"}'))
    expect(within(dialog).getByText('Not valid JSON.')).toBeInTheDocument()
    expect(apply).toBeDisabled()

    await user.type(editor, '}}')
    expect(within(dialog).queryByText('Not valid JSON.')).not.toBeInTheDocument()
    expect(within(dialog).getByLabelText('Limit')).toBeInTheDocument()
    expect(apply).toBeEnabled()

    await user.clear(editor)
    await user.type(editor, typed('{"type":"array"}'))
    expect(within(dialog).getByText('The params schema must be an object schema.')).toBeInTheDocument()
    expect(apply).toBeDisabled()
    await user.clear(editor)
    await user.type(editor, '42')
    expect(within(dialog).getByText('The params schema must be an object schema.')).toBeInTheDocument()

    await user.clear(editor)
    expect(apply).toBeEnabled()
    await user.click(apply)
    expect(onChange).toHaveBeenCalledTimes(1)
    const next = onChange.mock.calls[0][0]
    expect(next.spec).not.toHaveProperty('params')
    expect(next.spec.nodes).toEqual(base.spec.nodes)
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  })

  it('shows a plain message for a schema the preview cannot draw, and still applies it', async () => {
    const quiet = vi.spyOn(console, 'error').mockImplementation(() => {})
    const { user, dialog, onChange } = setup()
    const editor = within(dialog).getByRole('textbox', { name: 'Params schema (JSON)' })
    await user.clear(editor)
    await user.type(editor, typed('{"type":"object","properties":{"boom":{"type":"string"}}}'))
    expect(within(dialog).getByText('This schema cannot be previewed.')).toBeInTheDocument()
    // The next schema is drawn again.
    await user.clear(editor)
    await user.type(editor, typed('{"type":"object","properties":{"ok":{"type":"string","title":"Fine"}}}'))
    expect(within(dialog).getByLabelText('Fine')).toBeInTheDocument()
    await user.clear(editor)
    await user.type(editor, typed('{"type":"object","properties":{"boom":{"x-sensitive":true}}}'))
    await user.click(within(dialog).getByRole('button', { name: 'Apply' }))
    expect(onChange.mock.calls[0][0].spec.params).toEqual({ type: 'object', properties: { boom: { 'x-sensitive': true } } })
    quiet.mockRestore()
  })

  it('sets retention, keeps its unknown fields, and removes it when all is empty', async () => {
    const { user, dialog, onChange } = setup()
    await user.click(within(dialog).getByRole('tab', { name: 'Retention' }))
    const afterEnd = within(dialog).getByLabelText('Keep after end')
    const recordBytes = within(dialog).getByLabelText('Record bytes')
    const apply = within(dialog).getByRole('button', { name: 'Apply' })
    expect(afterEnd).toHaveValue('1h')

    await user.clear(afterEnd)
    await user.type(afterEnd, '7d')
    expect(within(dialog).getByText('A duration such as 90s, 1h30m or 0; units ns, us, ms, s, m, h (no days).')).toBeInTheDocument()
    expect(apply).toBeDisabled()
    // The CRD's cap, as the queue form has it.
    await user.clear(afterEnd)
    await user.type(afterEnd, '2562048h')
    expect(within(dialog).getByText('At most 2562047h.')).toBeInTheDocument()
    expect(apply).toBeDisabled()
    await user.clear(afterEnd)
    await user.type(afterEnd, '24h')
    await user.type(recordBytes, '256 Mi')
    expect(within(dialog).getByText(/A quantity of bytes such as 256Mi/)).toBeInTheDocument()
    expect(apply).toBeDisabled()
    await user.clear(recordBytes)
    await user.type(recordBytes, '256Mi')
    await user.click(within(dialog).getByRole('switch', { name: 'Trim consumed input' }))
    await user.click(apply)
    expect(onChange.mock.calls[0][0].spec.retention).toEqual({ afterEnd: '24h', trimConsumed: true, recordBytes: '256Mi', future: 'kept' })
  })

  it('removes retention when every field is empty', async () => {
    const doc: Doc = { ...base, spec: { ...base.spec, retention: { afterEnd: '1h', trimConsumed: true } } }
    const { user, dialog, onChange } = setup(doc)
    await user.click(within(dialog).getByRole('tab', { name: 'Retention' }))
    await user.clear(within(dialog).getByLabelText('Keep after end'))
    await user.click(within(dialog).getByRole('switch', { name: 'Trim consumed input' }))
    await user.click(within(dialog).getByRole('button', { name: 'Apply' }))
    expect(onChange.mock.calls[0][0].spec).not.toHaveProperty('retention')
  })

  it('edits labels as checked key/value rows; runnel.stream/ labels are read-only and kept', async () => {
    const { user, dialog, onChange } = setup()
    await user.click(within(dialog).getByRole('tab', { name: 'Labels' }))
    expect(within(dialog).getByText('runnel.stream/owner')).toBeInTheDocument()
    expect(within(dialog).queryByDisplayValue('runnel.stream/owner')).not.toBeInTheDocument()
    expect(within(dialog).getByLabelText('Label key 1')).toHaveValue('team')
    const apply = within(dialog).getByRole('button', { name: 'Apply' })

    await user.click(within(dialog).getByRole('button', { name: 'Add label' }))
    const key = within(dialog).getByLabelText('Label key 2')
    const value = within(dialog).getByLabelText('Label value 2')
    await user.type(key, '-bad')
    expect(within(dialog).getByText(/must start and end with a letter or digit/)).toBeInTheDocument()
    expect(apply).toBeDisabled()
    await user.clear(key)
    await user.type(key, 'runnel.stream/mine')
    expect(within(dialog).getByText(/runnel.stream\/ are kept by Runnel/)).toBeInTheDocument()
    await user.clear(key)
    await user.type(key, 'team')
    expect(within(dialog).getAllByText('This key is used twice.')).toHaveLength(2)
    await user.clear(key)
    await user.type(key, 'example.com/tier')
    await user.type(value, 'x'.repeat(64))
    expect(within(dialog).getByText(/At most 63 characters/)).toBeInTheDocument()
    await user.clear(value)
    await user.type(value, 'gold')
    // An empty value is allowed.
    await user.click(within(dialog).getByRole('button', { name: 'Add label' }))
    await user.type(within(dialog).getByLabelText('Label key 3'), 'flag')
    await user.click(within(dialog).getByRole('button', { name: 'Remove label 1' }))
    expect(apply).toBeEnabled()
    await user.click(apply)
    expect(onChange).toHaveBeenCalledTimes(1)
    const next = onChange.mock.calls[0][0]
    expect(next.metadata).toEqual({ name: 'etl', labels: { 'runnel.stream/owner': 'console', 'example.com/tier': 'gold', flag: '' }, annotations: { a: 'b' } })
  })

  it('applies params, retention and labels as one change, carrying unknown spec fields', async () => {
    const { user, dialog, onChange } = setup()
    const editor = within(dialog).getByRole('textbox', { name: 'Params schema (JSON)' })
    await user.clear(editor)
    await user.type(editor, typed('{"type":"object"}'))
    await user.click(within(dialog).getByRole('tab', { name: 'Retention' }))
    await user.clear(within(dialog).getByLabelText('Keep after end'))
    await user.type(within(dialog).getByLabelText('Keep after end'), '2h')
    await user.click(within(dialog).getByRole('tab', { name: 'Labels' }))
    await user.clear(within(dialog).getByLabelText('Label value 1'))
    await user.type(within(dialog).getByLabelText('Label value 1'), 'ml')
    await user.click(within(dialog).getByRole('button', { name: 'Apply' }))
    expect(onChange).toHaveBeenCalledTimes(1)
    expect(onChange.mock.calls[0][0]).toEqual({
      ...base,
      metadata: { ...base.metadata, labels: { team: 'ml', 'runnel.stream/owner': 'console' } },
      spec: { ...base.spec, params: { type: 'object' }, retention: { afterEnd: '2h', future: 'kept' } },
    })
  })

  it('carries a stored schema without type: object as it is, and lets the other tabs apply', async () => {
    const loose = { properties: { day: { type: 'string' } } }
    const { user, dialog, onChange } = setup({ ...base, spec: { ...base.spec, params: loose } })
    expect(within(dialog).queryByText('The params schema must be an object schema.')).not.toBeInTheDocument()
    await user.click(within(dialog).getByRole('tab', { name: 'Retention' }))
    await user.clear(within(dialog).getByLabelText('Keep after end'))
    await user.type(within(dialog).getByLabelText('Keep after end'), '2h')
    await user.click(within(dialog).getByRole('button', { name: 'Apply' }))
    expect(onChange.mock.calls[0][0].spec.params).toBe(loose)
    expect(onChange.mock.calls[0][0].spec.retention).toEqual({ afterEnd: '2h', future: 'kept' })
  })

  it('checks a stored schema once it is edited', async () => {
    const { user, dialog } = setup({ ...base, spec: { ...base.spec, params: { properties: {} } } })
    await user.type(within(dialog).getByRole('textbox', { name: 'Params schema (JSON)' }), ' ')
    expect(within(dialog).getByText('The params schema must be an object schema.')).toBeInTheDocument()
    expect(within(dialog).getByRole('button', { name: 'Apply' })).toBeDisabled()
  })

  it('changes nothing on Cancel, and starts again from the document when reopened', async () => {
    const { user, dialog, onChange } = setup()
    const editor = within(dialog).getByRole('textbox', { name: 'Params schema (JSON)' })
    await user.clear(editor)
    await user.click(within(dialog).getByRole('button', { name: 'Cancel' }))
    expect(onChange).not.toHaveBeenCalled()
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Open' }))
    const again = await screen.findByRole('dialog', { name: 'Pipeline settings' })
    expect(within(again).getByRole('textbox', { name: 'Params schema (JSON)' })).toHaveValue(JSON.stringify(base.spec.params, null, 2))
  })
})
