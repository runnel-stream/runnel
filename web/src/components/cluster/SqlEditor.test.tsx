import { act, cleanup, render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { createRef, useState } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { SqlEditor, type SqlEditorHandle } from './SqlEditor'

afterEach(cleanup)

function Harness({ initial, onRun, handle }: { initial: string; onRun(): void; handle: React.Ref<SqlEditorHandle> }) {
  const [v, setV] = useState(initial)
  return <SqlEditor ref={handle} label="SQL" value={v} onChange={setV} onRun={onRun} />
}

describe('SqlEditor', () => {
  it('inserts text at the cursor, in place of a selection', () => {
    const handle = createRef<SqlEditorHandle>()
    render(<Harness initial="SELECT * FROM  LIMIT 1" onRun={() => {}} handle={handle} />)
    const box = screen.getByRole('textbox', { name: 'SQL' }) as HTMLTextAreaElement
    box.setSelectionRange(14, 14)
    act(() => handle.current?.insert('runs'))
    expect(box).toHaveValue('SELECT * FROM runs LIMIT 1')
  })

  it('replaces a selection with the text', () => {
    const handle = createRef<SqlEditorHandle>()
    render(<Harness initial="SELECT * FROM runs" onRun={() => {}} handle={handle} />)
    const box = screen.getByRole('textbox', { name: 'SQL' }) as HTMLTextAreaElement
    box.setSelectionRange(14, 18)
    act(() => handle.current?.insert('mints'))
    expect(box).toHaveValue('SELECT * FROM mints')
  })

  it('runs on Ctrl+Enter and Cmd+Enter, not on Enter', async () => {
    const user = userEvent.setup()
    const onRun = vi.fn()
    render(<Harness initial="" onRun={onRun} handle={createRef()} />)
    await user.click(screen.getByRole('textbox', { name: 'SQL' }))
    await user.keyboard('{Enter}')
    expect(onRun).not.toHaveBeenCalled()
    await user.keyboard('{Control>}{Enter}{/Control}')
    await user.keyboard('{Meta>}{Enter}{/Meta}')
    expect(onRun).toHaveBeenCalledTimes(2)
  })
})
