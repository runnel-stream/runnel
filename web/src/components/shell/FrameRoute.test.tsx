import { act, render } from '@testing-library/react'
import { HashRouter, useNavigate } from 'react-router-dom'
import { afterEach, expect, it, vi } from 'vitest'
import { FrameRoute } from './FrameRoute'

afterEach(() => {
  vi.restoreAllMocks()
  window.location.hash = ''
})

it('tells the framing page each route the router goes to', () => {
  const parent = { postMessage: vi.fn() }
  vi.spyOn(window, 'parent', 'get').mockReturnValue(parent as unknown as Window)
  let go: (to: string) => void = () => {}
  function Go() {
    go = useNavigate()
    return null
  }
  render(
    <HashRouter>
      <FrameRoute />
      <Go />
    </HashRouter>,
  )
  expect(parent.postMessage).toHaveBeenLastCalledWith({ runnel: 'route', hash: '#/' }, '*')
  act(() => go('/projects/demo/dev?tab=runs'))
  expect(parent.postMessage).toHaveBeenLastCalledWith({ runnel: 'route', hash: '#/projects/demo/dev?tab=runs' }, '*')
})

it('says nothing when the console is not framed', () => {
  const post = vi.spyOn(window, 'postMessage')
  render(
    <HashRouter>
      <FrameRoute />
    </HashRouter>,
  )
  expect(post).not.toHaveBeenCalled()
})
