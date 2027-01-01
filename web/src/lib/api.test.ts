import { cleanup } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { ApiError, apiUrl, request, requestBytes, requestText } from './api'
import { mockFetch } from '../test/server'

function setBase(href: string) {
  document.head.querySelectorAll('base').forEach((b) => b.remove())
  const b = document.createElement('base')
  b.href = href
  document.head.append(b)
}

afterEach(() => {
  cleanup()
  document.head.querySelectorAll('base').forEach((b) => b.remove())
  vi.unstubAllGlobals()
})

describe('apiUrl', () => {
  it.each([
    ['https://h/', 'https://h/api/projects'],
    ['https://h/#/projects/p/dev', 'https://h/api/projects'],
    ['https://h/index.html', 'https://h/api/projects'],
    ['https://h/c/acme/', 'https://h/c/acme/api/projects'],
    ['https://h/c/acme/#/x', 'https://h/c/acme/api/projects'],
    ['https://h/c/acme/index.html', 'https://h/c/acme/api/projects'],
    // No /next/ any more: it is a directory like any other.
    ['https://h/c/acme/next/', 'https://h/c/acme/next/api/projects'],
  ])('at %s resolves to %s', (base, want) => {
    setBase(base)
    expect(apiUrl('api/projects')).toBe(want)
  })
})

describe('request', () => {
  it('sends same-origin GETs without a content type and parses JSON', async () => {
    setBase('https://h/c/acme/')
    const f = mockFetch({ 'GET /c/acme/api/projects': { body: [{ name: 'p', environments: [] }] } })
    const out = await request<unknown[]>('GET', 'api/projects')
    expect(out).toEqual([{ name: 'p', environments: [] }])
    expect(f.calls[0].headers.get('Content-Type')).toBeNull()
    expect(vi.mocked(fetch).mock.calls[0][1]?.credentials).toBe('same-origin')
  })

  it('sends JSON on POST and PUT', async () => {
    setBase('https://h/')
    const f = mockFetch({ 'POST /api/projects': { status: 201, body: { name: 'p' } }, 'PUT /api/x': { status: 204 } })
    await request('POST', 'api/projects', { name: 'p' })
    await request('PUT', 'api/x', { a: 1 })
    expect(f.calls[0].headers.get('Content-Type')).toBe('application/json')
    expect(f.calls[0].body).toBe('{"name":"p"}')
    expect(f.calls[1].headers.get('Content-Type')).toBe('application/json')
  })

  it('sends a bodyless DELETE without a content type and returns undefined for an empty answer', async () => {
    setBase('https://h/')
    const f = mockFetch({ 'DELETE /api/envs/p/e/secrets/s': { status: 204 } })
    await expect(request('DELETE', 'api/envs/p/e/secrets/s')).resolves.toBeUndefined()
    expect(f.calls[0].headers.get('Content-Type')).toBeNull()
    expect(f.calls[0].body).toBeUndefined()
  })

  it('maps an error answer to ApiError with the server message', async () => {
    setBase('https://h/')
    mockFetch({
      'GET /api/a': { status: 404, body: { error: '  no project x \n' } },
      'GET /api/b': { status: 502, body: '  bad gateway\n' },
      'GET /api/c': { status: 500, body: 'x'.repeat(2000) },
      'GET /api/d': { status: 503 },
    })
    const err = (p: Promise<unknown>) => p.then(() => null, (e: unknown) => e as ApiError)
    const a = await err(request('GET', 'api/a'))
    expect(a).toBeInstanceOf(ApiError)
    expect(a).toMatchObject({ status: 404, message: 'no project x' })
    expect(await err(request('GET', 'api/b'))).toMatchObject({ status: 502, message: 'bad gateway' })
    const c = await err(request('GET', 'api/c'))
    expect(c?.status).toBe(500)
    expect(c?.message).toHaveLength(500)
    expect((await err(request('GET', 'api/d')))?.message).toBe('HTTP 503')
  })

  it('keeps the body of an error answer that is JSON', async () => {
    setBase('https://h/')
    mockFetch({
      'PUT /api/a': { status: 504, body: { revision: 7, message: 'late', error: 'late' } },
      'GET /api/b': { status: 502, body: 'bad gateway' },
    })
    const err = (p: Promise<unknown>) => p.then(() => null, (e: unknown) => e as ApiError)
    expect((await err(request('PUT', 'api/a', {})))?.body).toEqual({ revision: 7, message: 'late', error: 'late' })
    expect((await err(request('GET', 'api/b')))?.body).toBeUndefined()
  })

  it('sends the headers given, keeping its own Accept and Content-Type', async () => {
    setBase('https://h/')
    const f = mockFetch({ 'PUT /api/a': { body: {} }, 'DELETE /api/b': { status: 204 } })
    await request('PUT', 'api/a', {}, { headers: { 'If-None-Match': '*', Accept: 'text/plain' } })
    await request('DELETE', 'api/b', undefined, { headers: { 'If-Match': '"00000000000000ab"' } })
    expect(f.calls[0].headers.get('If-None-Match')).toBe('*')
    expect(f.calls[0].headers.get('Accept')).toBe('application/json')
    expect(f.calls[0].headers.get('Content-Type')).toBe('application/json')
    expect(f.calls[1].headers.get('If-Match')).toBe('"00000000000000ab"')
    expect(f.calls[1].headers.get('Content-Type')).toBeNull()
  })

  it('keeps the object revision of a 412 answer', async () => {
    setBase('https://h/')
    const body = { error: 'Pipeline etl already exists', message: 'Pipeline etl already exists', objectRevision: '00000000000000ab' }
    mockFetch({ 'PUT /api/a': { status: 412, body } })
    const e = await request('PUT', 'api/a', {}).then(() => null, (x: unknown) => x as ApiError)
    expect(e?.status).toBe(412)
    expect(e?.message).toBe('Pipeline etl already exists')
    expect(e?.body).toEqual(body)
  })

  it('passes the abort signal', async () => {
    setBase('https://h/')
    mockFetch({ 'GET /api/a': { body: {} } })
    const ac = new AbortController()
    ac.abort()
    await expect(request('GET', 'api/a', undefined, { signal: ac.signal })).rejects.toMatchObject({ name: 'AbortError' })
  })
})

describe('a body that is not JSON', () => {
  it('rejects with ApiError, quoting none of the body', async () => {
    setBase('https://h/')
    mockFetch({ 'GET /api/a': { body: '<html>secret page</html>' } })
    const e = await request('GET', 'api/a').then(() => null, (x: unknown) => x)
    expect(e).toBeInstanceOf(ApiError)
    expect((e as ApiError).status).toBe(200)
    expect((e as ApiError).message).not.toContain('secret')
  })
})

describe('an error answer that is a page', () => {
  it('shows the status and the page title, never the markup', async () => {
    setBase('https://h/')
    const page = '<!doctype html>\n<html lang="en"><head><title>Console not connected ·\n Runnel</title><style>:root { color: red }</style></head><body>x</body></html>'
    mockFetch({ 'GET /api/a': { status: 503, body: page } })
    const e = await request('GET', 'api/a').then(() => null, (x: unknown) => x as ApiError)
    expect(e?.status).toBe(503)
    expect(e?.message).toBe('HTTP 503: Console not connected · Runnel')
    expect(e?.body).toBeUndefined()
  })

  it('shows the status alone for a page without a title', async () => {
    setBase('https://h/')
    mockFetch({ 'GET /api/a': { status: 502, body: '<html><body><h1>Bad Gateway</h1></body></html>' } })
    const e = await request('GET', 'api/a').then(() => null, (x: unknown) => x as ApiError)
    expect(e?.message).toBe('HTTP 502')
  })

  it('keeps a plain text error as it is', async () => {
    setBase('https://h/')
    mockFetch({ 'GET /api/a': { status: 500, body: 'a < b went wrong' } })
    const e = await request('GET', 'api/a').then(() => null, (x: unknown) => x as ApiError)
    expect(e?.message).toBe('a < b went wrong')
  })
})

describe('requestText', () => {
  it('asks for text and answers the body as it is', async () => {
    setBase('https://h/c/acme/')
    const f = mockFetch({ 'GET /c/acme/api/logs': { body: 'one\n<b>two</b>\n' } })
    expect(await requestText('api/logs')).toBe('one\n<b>two</b>\n')
    expect(f.calls[0].headers.get('Accept')).toBe('text/plain')
    expect(vi.mocked(fetch).mock.calls[0][1]?.credentials).toBe('same-origin')
  })

  it('maps an error answer to ApiError', async () => {
    setBase('https://h/')
    mockFetch({ 'GET /api/logs': { status: 409, body: { error: 'container not started' } } })
    await expect(requestText('api/logs')).rejects.toMatchObject({ name: 'ApiError', status: 409, message: 'container not started' })
  })
})

describe('requestBytes', () => {
  it('asks for bytes and resolves to the body as bytes with the headers', async () => {
    setBase('https://h/')
    const body = new Uint8Array([0x61, 0xc3, 0xa9, 0x0a, 0xff])
    const f = mockFetch({ 'GET /api/x/bytes': { body, headers: { 'Runnel-Released': '5', 'Runnel-Sealed': 'false' } } })
    const out = await requestBytes('api/x/bytes?offset=0&limit=5')
    expect(out.bytes).toBeInstanceOf(Uint8Array)
    expect([...out.bytes]).toEqual([...body])
    expect(out.headers.get('Runnel-Released')).toBe('5')
    expect(out.headers.get('Runnel-Sealed')).toBe('false')
    expect(f.calls[0].headers.get('Accept')).toBe('application/octet-stream')
    expect(f.calls[0].url.search).toBe('?offset=0&limit=5')
  })

  it('resolves an empty answer to no bytes', async () => {
    setBase('https://h/')
    mockFetch({ 'GET /api/x': { headers: { 'Runnel-Released': '0' } } })
    expect((await requestBytes('api/x')).bytes).toHaveLength(0)
  })

  it('rejects an error answer with ApiError carrying its JSON body', async () => {
    setBase('https://h/')
    mockFetch({ 'GET /api/x': { status: 410, body: { error: 'trimmed', trimmed: 4096 } } })
    const e = await requestBytes('api/x').then(() => null, (e: unknown) => e as ApiError)
    expect(e).toBeInstanceOf(ApiError)
    expect(e).toMatchObject({ status: 410, message: 'trimmed', body: { error: 'trimmed', trimmed: 4096 } })
  })

  it('rejects an abort with the AbortError as is', async () => {
    setBase('https://h/')
    mockFetch({ 'GET /api/x': { body: new Uint8Array([1]) } })
    const c = new AbortController()
    c.abort()
    await expect(requestBytes('api/x', { signal: c.signal })).rejects.toMatchObject({ name: 'AbortError' })
  })
})
