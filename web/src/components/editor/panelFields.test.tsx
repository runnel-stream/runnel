import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it } from 'vitest'
import { LabelledSelect, type SelectChoice } from './panelFields'

const choices: SelectChoice[] = [
  ['a', 'Alpha'],
  ['b', 'Beta'],
]

describe('LabelledSelect', () => {
  it('stays controlled through an empty value: shows each value it is given, and the placeholder for none', () => {
    const tree = (value: string) => <LabelledSelect label="Pick" value={value} choices={choices} placeholder="Choose one" onChange={() => {}} />
    const { rerender } = render(tree(''))
    const box = () => screen.getByRole('combobox', { name: 'Pick' })
    expect(box()).toHaveTextContent('Choose one')
    rerender(tree('b'))
    expect(box()).toHaveTextContent('Beta')
    rerender(tree(''))
    expect(box()).toHaveTextContent('Choose one')
    rerender(tree('a'))
    expect(box()).toHaveTextContent('Alpha')
  })
  it('shows what its value says, not a choice the owner did not take', async () => {
    const user = userEvent.setup()
    render(<LabelledSelect label="Pick" value="" choices={choices} placeholder="Choose one" onChange={() => {}} />)
    await user.click(screen.getByRole('combobox', { name: 'Pick' }))
    await user.click(await screen.findByRole('option', { name: 'Beta' }))
    expect(screen.getByRole('combobox', { name: 'Pick' })).toHaveTextContent('Choose one')
  })
})
