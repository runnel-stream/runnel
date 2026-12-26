import { describe, expect, it } from 'vitest'
import { materialKeys, sourcesOf, specProblem } from './credentials'
import type { CredentialSpec } from './types'

describe('sourcesOf', () => {
  it.each([
    ['gcp', ['gcp-key', 'gcp-impersonate']],
    ['aws', ['aws-keys', 'aws-assume-role']],
    ['static', ['static']],
  ] as const)('%s', (kind, sources) => {
    expect(sourcesOf(kind)).toEqual(sources)
  })
})

describe('materialKeys', () => {
  it.each([
    ['gcp-key', { keys: ['key.json'], optional: false }],
    ['gcp-impersonate', { keys: ['key.json'], optional: true }],
    ['aws-keys', { keys: ['accessKeyId', 'secretAccessKey'], optional: false }],
    ['aws-assume-role', { keys: ['accessKeyId', 'secretAccessKey'], optional: false }],
    ['static', { keys: 'any', optional: false }],
  ] as const)('%s', (source, want) => {
    expect(materialKeys(source)).toEqual(want)
  })
})

const base: CredentialSpec = { kind: 'gcp', source: { type: 'gcp-key' }, projects: ['a', 'b'], defaultFor: ['a'], description: '' }

describe('specProblem', () => {
  it.each<[string, Partial<CredentialSpec>, string | null]>([
    ['a plain gcp-key', {}, null],
    ['gcp-impersonate without a service account', { source: { type: 'gcp-impersonate' } }, 'A service account is required for gcp-impersonate.'],
    ['gcp-impersonate with one', { source: { type: 'gcp-impersonate', serviceAccount: 'sa@p.iam.gserviceaccount.com' } }, null],
    ['aws-assume-role without a role', { kind: 'aws', source: { type: 'aws-assume-role' } }, 'A role ARN is required for aws-assume-role.'],
    ['aws-assume-role with a role not starting arn:', { kind: 'aws', source: { type: 'aws-assume-role', roleARN: 'role/x' } }, 'A role ARN starts with "arn:".'],
    ['aws-assume-role with a role', { kind: 'aws', source: { type: 'aws-assume-role', roleARN: 'arn:aws:iam::1:role/x' } }, null],
    ['a default for a project not granted', { defaultFor: ['a', 'c'] }, 'Default for may name only granted projects: c is not granted.'],
    ['a description of 1024 characters', { description: 'x'.repeat(1024) }, null],
    ['a description over 1024 characters', { description: 'x'.repeat(1025) }, 'The description has at most 1024 characters (this is 1025).'],
    // Characters, as the server counts them, not UTF-16 units: each emoji is two.
    ['a description of 1024 emoji', { description: '😀'.repeat(1024) }, null],
    ['a description of 1025 emoji', { description: '😀'.repeat(1025) }, 'The description has at most 1024 characters (this is 1025).'],
  ])('%s', (_, over, want) => {
    expect(specProblem({ ...base, ...over })).toBe(want)
  })
})
