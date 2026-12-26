import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, useLocation } from 'react-router-dom'
import { describe, expect, it } from 'vitest'
import { Button } from '../ui/button'
import { NewPipelineDialog } from './NewPipelineDialog'

function Where() {
  const { pathname, search } = useLocation()
  return <output data-testid="where">{pathname + search}</output>
}

function setup() {
  render(
    <MemoryRouter initialEntries={['/projects/p/dev?tab=pipelines']}>
      <NewPipelineDialog project="p" env="dev" existing={['etl', 'load']} trigger={<Button>New pipeline</Button>} />
      <Where />
    </MemoryRouter>,
  )
  return userEvent.setup()
}

describe('NewPipelineDialog', () => {
  it('opens the new pipeline’s canvas, marked new', async () => {
    const user = setup()
    await user.click(screen.getByRole('button', { name: 'New pipeline' }))
    const dialog = await screen.findByRole('dialog', { name: 'New pipeline' })
    const create = within(dialog).getByRole('button', { name: 'Create' })
    expect(create).toBeDisabled()
    await user.type(within(dialog).getByLabelText('Name'), 'daily.import')
    await user.click(create)
    expect(screen.getByTestId('where')).toHaveTextContent('/projects/p/dev/pipelines/daily.import?new=1')
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  })

  it('refuses a name that is not a DNS subdomain', async () => {
    const user = setup()
    await user.click(screen.getByRole('button', { name: 'New pipeline' }))
    const dialog = await screen.findByRole('dialog', { name: 'New pipeline' })
    await user.type(within(dialog).getByLabelText('Name'), 'Daily_Import')
    expect(within(dialog).getByText('Only lowercase letters, digits, "-" and ".".')).toBeInTheDocument()
    expect(within(dialog).getByRole('button', { name: 'Create' })).toBeDisabled()
  })

  it('refuses a name the environment already has', async () => {
    const user = setup()
    await user.click(screen.getByRole('button', { name: 'New pipeline' }))
    const dialog = await screen.findByRole('dialog', { name: 'New pipeline' })
    await user.type(within(dialog).getByLabelText('Name'), 'etl')
    expect(within(dialog).getByText('dev already has a pipeline named etl.')).toBeInTheDocument()
    expect(within(dialog).getByRole('button', { name: 'Create' })).toBeDisabled()
    await user.type(within(dialog).getByLabelText('Name'), '{Enter}')
    expect(screen.getByTestId('where')).toHaveTextContent('/projects/p/dev?tab=pipelines')
  })
})
