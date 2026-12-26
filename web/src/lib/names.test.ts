import { describe, expect, it } from 'vitest'
import { dnsLabelProblem, dnsSubdomainProblem, durationProblem, labelKeyProblem, labelValueProblem, portNameProblem, secretKeyProblem } from './names'

describe('dnsLabelProblem', () => {
  it.each(['a', 'dev', 'my-project', '0x9', 'a'.repeat(63), ''])('accepts %j', (n) => {
    expect(dnsLabelProblem(n)).toBe('')
  })

  it.each([
    ['My', /lowercase/],
    ['a_b', /lowercase/],
    ['a.b', /lowercase/],
    ['-a', /start and end/],
    ['a-', /start and end/],
    ['a'.repeat(64), /At most 63/],
  ])('refuses %j', (n, why) => {
    expect(dnsLabelProblem(n)).toMatch(why)
  })
})

describe('dnsSubdomainProblem', () => {
  it.each(['a', 'db-creds', 'a.b-c.d', 'a'.repeat(253), ''])('accepts %j', (n) => {
    expect(dnsSubdomainProblem(n)).toBe('')
  })

  it.each([
    ['Db', /lowercase/],
    ['a_b', /lowercase/],
    ['a..b', /start and end/],
    ['-a', /start and end/],
    ['a.-b', /start and end/],
    ['a'.repeat(254), /At most 253/],
  ])('refuses %j', (n, why) => {
    expect(dnsSubdomainProblem(n)).toMatch(why)
  })
})

describe('secretKeyProblem', () => {
  it.each(['password', 'API_KEY', 'tls.crt', 'a-b', ''])('accepts %j', (k) => {
    expect(secretKeyProblem(k)).toBe('')
  })

  it.each([
    ['a b', /letters, digits/],
    ['a/b', /letters, digits/],
    ['.', /not "\." or "\.\."/],
    ['..', /not "\." or "\.\."/],
    ['k'.repeat(254), /At most 253/],
  ])('refuses %j', (k, why) => {
    expect(secretKeyProblem(k)).toMatch(why)
  })
})

describe('portNameProblem', () => {
  it.each(['output', 'Out_1', 'a-b', '9', 'x'.repeat(63)])('accepts %j', (n) => {
    expect(portNameProblem(n)).toBe('')
  })

  it.each([
    ['', /needs a name/],
    ['-out', /starting with a letter or digit/],
    ['_out', /starting with a letter or digit/],
    ['a.b', /Only letters/],
    ['a b', /Only letters/],
    ['x'.repeat(64), /At most 63/],
  ])('refuses %j', (n, why) => {
    expect(portNameProblem(n)).toMatch(why)
  })
})

describe('labelKeyProblem', () => {
  it.each(['app', 'App_1', 'a.b-c', 'example.com/team', 'a/b', 'x'.repeat(63), `${'p'.repeat(253)}/n`, ''])('accepts %j', (k) => {
    expect(labelKeyProblem(k)).toBe('')
  })

  it.each([
    ['x'.repeat(64), /name part has at most 63/],
    ['-a', /start and end/],
    ['a_', /start and end/],
    ['a b', /start and end/],
    ['a/b/c', /At most one "\/"/],
    ['/b', /prefix before "\/" is empty/],
    ['a/', /name after "\/" is empty/],
    ['Example.com/b', /prefix: .*lowercase/],
    [`${'p'.repeat(254)}/n`, /prefix: At most 253/],
  ])('refuses %j', (k, why) => {
    expect(labelKeyProblem(k)).toMatch(why)
  })
})

describe('labelValueProblem', () => {
  it.each(['', 'v1', 'A.b_c-d', 'x'.repeat(63)])('accepts %j', (v) => {
    expect(labelValueProblem(v)).toBe('')
  })

  it.each([
    ['x'.repeat(64), /At most 63/],
    ['-v', /start and end/],
    ['a/b', /start and end/],
    ['a b', /start and end/],
  ])('refuses %j', (v, why) => {
    expect(labelValueProblem(v)).toMatch(why)
  })
})

describe('durationProblem', () => {
  it('takes what the CRD pattern takes, and refuses the rest', () => {
    for (const d of ['0', '90s', '1h30m', '1.5h', '300ms', '10us', '10µs', '10μs', '5ns']) expect(durationProblem(d)).toBe('')
    for (const d of ['7d', '-1s', '10', 's', '1h 30m', '0s0', '.5s']) expect(durationProblem(d)).not.toBe('')
    expect(durationProblem('2562048h')).toMatch(/2562047h/)
    expect(durationProblem('1'.repeat(64) + 's')).toMatch(/64 characters/)
  })
})
