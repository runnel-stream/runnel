import { act, fireEvent, render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { useState } from 'react'
import { describe, expect, it, vi } from 'vitest'
import { ConfirmDialog } from '../common/ConfirmDialog'
import { PhaseBadge } from '../common/PhaseBadge'
import { Resizable } from './resizable'
import { ToastProvider, useToast } from './toast'

describe('Resizable', () => {
  const panel = (storageKey?: string) => (
    <Resizable side="left" defaultSize={200} minSize={150} maxSize={300} storageKey={storageKey}>
      <p>body</p>
    </Resizable>
  )

  it('drags within its limits and keeps the size', () => {
    render(panel('k'))
    const handle = screen.getByRole('separator', { name: 'Resize' })
    expect(handle).toHaveAttribute('aria-valuenow', '200')
    fireEvent.pointerDown(handle, { clientX: 200 })
    fireEvent.pointerMove(window, { clientX: 250 })
    expect(handle).toHaveAttribute('aria-valuenow', '250')
    fireEvent.pointerMove(window, { clientX: 900 })
    expect(handle).toHaveAttribute('aria-valuenow', '300')
    fireEvent.pointerUp(window)
    expect(localStorage.getItem('k')).toBe('300')
  })

  it('starts from the kept size, clamped', () => {
    localStorage.setItem('k', '100')
    render(panel('k'))
    expect(screen.getByRole('separator')).toHaveAttribute('aria-valuenow', '150')
  })

  it('grows from the right edge when it sits on the right', () => {
    render(
      <Resizable side="right" defaultSize={200} minSize={100} maxSize={400}>
        <p>body</p>
      </Resizable>,
    )
    const handle = screen.getByRole('separator')
    fireEvent.pointerDown(handle, { clientX: 500 })
    fireEvent.pointerMove(window, { clientX: 450 })
    fireEvent.pointerUp(window)
    expect(handle).toHaveAttribute('aria-valuenow', '250')
  })

  it('ends a drag on pointercancel', () => {
    render(panel('k'))
    const handle = screen.getByRole('separator')
    fireEvent.pointerDown(handle, { clientX: 200 })
    fireEvent.pointerMove(window, { clientX: 220 })
    fireEvent.pointerCancel(window)
    expect(localStorage.getItem('k')).toBe('220')
    fireEvent.pointerMove(window, { clientX: 280 })
    expect(handle).toHaveAttribute('aria-valuenow', '220')
  })

  it('resizes from the keyboard', () => {
    render(panel())
    const handle = screen.getByRole('separator')
    fireEvent.keyDown(handle, { key: 'ArrowRight' })
    expect(handle).toHaveAttribute('aria-valuenow', '216')
  })
})

describe('toast', () => {
  function Trigger() {
    const { toast } = useToast()
    return (
      <button type="button" onClick={() => toast({ title: 'Saved', description: 'all good' })}>
        go
      </button>
    )
  }

  it('shows a toast and takes it away after a while', () => {
    vi.useFakeTimers()
    try {
      render(
        <ToastProvider>
          <Trigger />
        </ToastProvider>,
      )
      fireEvent.click(screen.getByText('go'))
      expect(screen.getByRole('status')).toHaveTextContent('Savedall good')
      act(() => vi.advanceTimersByTime(4000))
      expect(screen.queryByRole('status')).not.toBeInTheDocument()
    } finally {
      vi.useRealTimers()
    }
  })
})

describe('ConfirmDialog', () => {
  it('keeps the dialog open and shows the error when the action fails', async () => {
    const user = userEvent.setup()
    const onConfirm = vi.fn().mockRejectedValueOnce(new Error('nope')).mockResolvedValueOnce(undefined)
    render(<ConfirmDialog title="Delete p?" body="It cannot be undone." confirmLabel="Delete" destructive onConfirm={onConfirm} trigger={<button type="button">open</button>} />)
    await user.click(screen.getByText('open'))
    await user.click(screen.getByRole('button', { name: 'Delete' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('nope')
    await user.click(screen.getByRole('button', { name: 'Delete' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    expect(onConfirm).toHaveBeenCalledTimes(2)
  })
})

describe('ConfirmDialog, controlled', () => {
  it('forgets its error when closed from outside', async () => {
    const user = userEvent.setup()
    function Host() {
      const [open, setOpen] = useState(true)
      return (
        <>
          <button type="button" onClick={() => setOpen((o) => !o)}>
            flip
          </button>
          <ConfirmDialog title="Stop?" body="b" confirmLabel="Stop" onConfirm={() => Promise.reject(new Error('busy'))} open={open} onOpenChange={setOpen} />
        </>
      )
    }
    render(<Host />)
    await user.click(screen.getByRole('button', { name: 'Stop' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('busy')
    // The dialog is modal: close it with Escape, then open it from outside.
    await user.keyboard('{Escape}')
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    await user.click(screen.getByText('flip'))
    expect(await screen.findByRole('dialog')).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })
})

describe('PhaseBadge', () => {
  it('shows any case of a phase in one form', () => {
    render(
      <>
        <PhaseBadge phase="running" />
        <PhaseBadge phase="Succeeded" />
        <PhaseBadge phase="" />
        <PhaseBadge phase="Creating" />
      </>,
    )
    expect(screen.getByText('Creating')).toBeInTheDocument()
    expect(screen.getByText('Running')).toBeInTheDocument()
    expect(screen.getByText('Succeeded')).toBeInTheDocument()
    expect(screen.getByText('Unknown')).toBeInTheDocument()
  })
})
