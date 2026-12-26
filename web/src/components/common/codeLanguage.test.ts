import { describe, expect, it } from 'vitest'
import { codeLanguage } from './codeLanguage'

const nameOf = (lang: Parameters<typeof codeLanguage>[0]) => {
  // A LanguageSupport: its language names the grammar.
  const [ext] = codeLanguage(lang) as { language?: { name?: string } }[]
  return ext?.language?.name
}

describe('codeLanguage', () => {
  it('highlights each code language with its own package', () => {
    expect(nameOf('sql')).toBe('sql')
    expect(nameOf('json')).toBe('json')
    expect(nameOf('javascript')).toBe('javascript')
  })
})
