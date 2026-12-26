import { describe, expect, it } from 'vitest'
import { ANY_MEDIA_TYPE, compatible, feedsParallel, NDJSON_MEDIA_TYPE } from './media'

describe('compatible', () => {
  it('is true when either side is unknown', () => {
    expect(compatible(undefined, 'text/csv')).toBe(true)
    expect(compatible('text/csv', undefined)).toBe(true)
    expect(compatible('', 'text/csv')).toBe(true)
    expect(compatible('text/csv', '')).toBe(true)
    expect(compatible(undefined, undefined)).toBe(true)
  })

  it('is true for equal media types and false for different ones', () => {
    expect(compatible('application/json', 'application/json')).toBe(true)
    expect(compatible('application/json', 'text/csv')).toBe(false)
  })

  it('takes */* on either side as compatible with everything', () => {
    expect(ANY_MEDIA_TYPE).toBe('*/*')
    expect(compatible('*/*', 'text/csv')).toBe(true)
    expect(compatible('text/csv', '*/*')).toBe(true)
  })

  it('does not treat application/* as a wildcard, as the engine does not', () => {
    // pipeline.compatible compares exactly; only */* is a wildcard.
    expect(compatible('application/*', 'application/json')).toBe(false)
    expect(compatible('application/json', 'application/*')).toBe(false)
    expect(compatible('application/*', 'application/*')).toBe(true)
  })
})

describe('feedsParallel', () => {
  it('lets only NDJSON, */* or an unknown media type into a parallel node', () => {
    expect(NDJSON_MEDIA_TYPE).toBe('application/x-ndjson')
    expect(feedsParallel('application/x-ndjson')).toBe(true)
    expect(feedsParallel('*/*')).toBe(true)
    expect(feedsParallel(undefined)).toBe(true)
    expect(feedsParallel('')).toBe(true)
    expect(feedsParallel('application/json')).toBe(false)
    expect(feedsParallel('text/csv')).toBe(false)
    // Only */* is a wildcard, as in recordMedia.
    expect(feedsParallel('application/*')).toBe(false)
  })
})
