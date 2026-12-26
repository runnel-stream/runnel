// What a Credential's kind and source allow, as api/v1alpha1's
// credential_types.go and internal/credential's CheckMaterial say it.
import type { Credential, CredentialSource, CredentialSpec } from './types'

type Kind = Credential['kind']
type SourceType = CredentialSource['type']

export const credentialKinds: Kind[] = ['gcp', 'aws', 'static']

const sources: Record<Kind, SourceType[]> = {
  gcp: ['gcp-key', 'gcp-impersonate'],
  aws: ['aws-keys', 'aws-assume-role'],
  static: ['static'],
}

// sourcesOf is the source types a Credential of kind may have; the first
// is the one a new form starts with.
export function sourcesOf(kind: Kind): SourceType[] {
  return sources[kind]
}

// materialKeys is the keys a source's material takes: exactly these, or
// any valid Secret keys; optional when the material may be empty
// (gcp-impersonate then uses the broker's own identity).
export function materialKeys(source: SourceType): { keys: string[] | 'any'; optional: boolean } {
  switch (source) {
    case 'gcp-key':
      return { keys: ['key.json'], optional: false }
    case 'gcp-impersonate':
      return { keys: ['key.json'], optional: true }
    case 'aws-keys':
    case 'aws-assume-role':
      return { keys: ['accessKeyId', 'secretAccessKey'], optional: false }
    case 'static':
      return { keys: 'any', optional: false }
  }
}

const maxDescription = 1024

// specProblem is why the API server would refuse spec, as far as the
// client can tell; null when it would not.
export function specProblem(spec: CredentialSpec): string | null {
  const s = spec.source
  if (s.type === 'gcp-impersonate' && !s.serviceAccount) return 'A service account is required for gcp-impersonate.'
  if (s.type === 'aws-assume-role') {
    if (!s.roleARN) return 'A role ARN is required for aws-assume-role.'
    if (!s.roleARN.startsWith('arn:')) return 'A role ARN starts with "arn:".'
  }
  const ungranted = spec.defaultFor.filter((p) => !spec.projects.includes(p))
  if (ungranted.length > 0) {
    return `Default for may name only granted projects: ${ungranted.join(', ')} ${ungranted.length === 1 ? 'is' : 'are'} not granted.`
  }
  // Counted in characters (code points), as the server counts them, not
  // in UTF-16 units.
  const length = [...spec.description].length
  if (length > maxDescription) {
    return `The description has at most ${maxDescription} characters (this is ${length}).`
  }
  return null
}
