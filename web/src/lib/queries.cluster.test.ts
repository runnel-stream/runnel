import { QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, renderHook, waitFor } from '@testing-library/react'
import { createElement, type ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  useCredentialList,
  useCredentials,
  useDeleteCredential,
  useDeleteRegistry,
  useHistoryQuery,
  useInstallRill,
  usePutCredential,
  usePutCredentialMaterial,
  usePutRegistry,
  usePutRegistryCredentials,
  useRegistries,
  useRemoveRillVersion,
  useRills,
} from './queries'
import type { Credential, CredentialSpec } from './types'
import { mockFetch } from '../test/server'
import { testQueryClient } from '../test/render'

function setup() {
  const client = testQueryClient()
  const wrapper = ({ children }: { children: ReactNode }) => createElement(QueryClientProvider, { client }, children)
  return { client, wrapper }
}

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

const cred: Credential = {
  name: 'c',
  kind: 'aws',
  source: { type: 'aws-assume-role', roleARN: 'arn:aws:iam::1:role/r', region: 'eu-west-1' },
  projects: ['p', 'q'],
  defaultFor: ['p'],
  description: 'reads the bucket',
  status: {},
}

const spec: CredentialSpec = { kind: cred.kind, source: cred.source, projects: cred.projects, defaultFor: cred.defaultFor, description: cred.description }

describe('credentials', () => {
  it('useCredentialList reads the full view under the key useCredentials uses', async () => {
    const f = mockFetch({ 'GET /api/credentials': { body: [cred] } })
    const { wrapper } = setup()
    const list = renderHook(() => useCredentialList(), { wrapper })
    const refs = renderHook(() => useCredentials(), { wrapper })
    await waitFor(() => expect(list.result.current.data).toEqual([cred]))
    await waitFor(() => expect(refs.result.current.data?.[0]).toMatchObject({ name: 'c', kind: 'aws', projects: ['p', 'q'] }))
    expect(f.callsTo('GET /api/credentials')).toHaveLength(1)
  })

  it('usePutCredential sends exactly the spec, and a mounted list refetches', async () => {
    let listed: Credential[] = []
    const f = mockFetch({
      'GET /api/credentials': () => ({ body: listed }),
      'PUT /api/credentials/c': (req) => {
        listed = [cred]
        return { status: 201, body: { ...cred, ...JSON.parse(req.body!) } }
      },
    })
    const { wrapper } = setup()
    const list = renderHook(() => useCredentialList(), { wrapper })
    await waitFor(() => expect(list.result.current.data).toEqual([]))
    const put = renderHook(() => usePutCredential(), { wrapper })
    let answer: Credential | undefined
    await act(async () => {
      answer = await put.result.current.mutateAsync({ name: 'c', spec })
    })
    expect(answer).toEqual(cred)
    const [call] = f.callsTo('PUT /api/credentials/c')
    expect(JSON.parse(call.body!)).toEqual(spec)
    expect(call.headers.get('Content-Type')).toBe('application/json')
    await waitFor(() => expect(list.result.current.data).toEqual([cred]))
    expect(f.callsTo('GET /api/credentials')).toHaveLength(2)
  })

  it('escapes a name with a slash', async () => {
    const f = mockFetch({ 'PUT /api/credentials/a%2Fb': { body: cred } })
    const { wrapper } = setup()
    const put = renderHook(() => usePutCredential(), { wrapper })
    await act(async () => {
      await put.result.current.mutateAsync({ name: 'a/b', spec })
    })
    expect(f.callsTo('PUT /api/credentials/a%2Fb')).toHaveLength(1)
  })

  it('usePutCredentialMaterial sends {values} and leaves no mutation behind', async () => {
    const f = mockFetch({ 'PUT /api/credentials/c/material': { status: 204 }, 'GET /api/credentials': { body: [cred] } })
    const { client, wrapper } = setup()
    const put = renderHook(() => usePutCredentialMaterial(), { wrapper })
    await act(async () => {
      await put.result.current.mutateAsync({ name: 'c', values: { accessKeyId: 'AK', secretAccessKey: 'SK' } })
    })
    const [call] = f.callsTo('PUT /api/credentials/c/material')
    expect(JSON.parse(call.body!)).toEqual({ values: { accessKeyId: 'AK', secretAccessKey: 'SK' } })
    put.unmount()
    await waitFor(() => expect(client.getMutationCache().getAll()).toHaveLength(0))
  })

  it('useDeleteCredential sends DELETE with no body', async () => {
    const f = mockFetch({ 'DELETE /api/credentials/c': { status: 204 } })
    const { wrapper } = setup()
    const del = renderHook(() => useDeleteCredential(), { wrapper })
    await act(async () => {
      await del.result.current.mutateAsync({ name: 'c' })
    })
    const [call] = f.callsTo('DELETE /api/credentials/c')
    expect(call.body).toBeUndefined()
  })
})

describe('registries', () => {
  const reg = { name: 'r', url: 'ghcr.io/x', repositories: ['a'], hidden: [], private: false, insecure: false }

  it('useRegistries reads the list', async () => {
    mockFetch({ 'GET /api/registries': { body: [reg] } })
    const { wrapper } = setup()
    const { result } = renderHook(() => useRegistries(), { wrapper })
    await waitFor(() => expect(result.current.data).toEqual([reg]))
  })

  it('usePutRegistry sends every field but the name', async () => {
    const f = mockFetch({ 'PUT /api/registries/r': { body: reg } })
    const { wrapper } = setup()
    const put = renderHook(() => usePutRegistry(), { wrapper })
    await act(async () => {
      await put.result.current.mutateAsync({ name: 'r', url: 'ghcr.io/x', repositories: ['a'], hidden: ['b'], insecure: true })
    })
    const [call] = f.callsTo('PUT /api/registries/r')
    expect(JSON.parse(call.body!)).toEqual({ url: 'ghcr.io/x', repositories: ['a'], hidden: ['b'], insecure: true })
  })

  it('usePutRegistryCredentials sends {dockerconfigjson}', async () => {
    const f = mockFetch({ 'PUT /api/registries/r/credentials': { status: 204 } })
    const { wrapper } = setup()
    const put = renderHook(() => usePutRegistryCredentials(), { wrapper })
    await act(async () => {
      await put.result.current.mutateAsync({ name: 'r', dockerconfigjson: '{"auths":{}}' })
    })
    const [call] = f.callsTo('PUT /api/registries/r/credentials')
    expect(JSON.parse(call.body!)).toEqual({ dockerconfigjson: '{"auths":{}}' })
  })

  it('useDeleteRegistry resolves to the warning of a 200', async () => {
    const warning = 'Secret runnel-registries/r-pull was not made by Runnel for registry r and was left in place'
    mockFetch({ 'DELETE /api/registries/r': { status: 200, body: { warning } } })
    const { wrapper } = setup()
    const del = renderHook(() => useDeleteRegistry(), { wrapper })
    let got: unknown = 'unset'
    await act(async () => {
      got = await del.result.current.mutateAsync({ name: 'r' })
    })
    expect(got).toEqual({ warning })
  })

  it('useDeleteRegistry resolves to undefined on a 204', async () => {
    mockFetch({ 'DELETE /api/registries/r': { status: 204 } })
    const { wrapper } = setup()
    const del = renderHook(() => useDeleteRegistry(), { wrapper })
    let got: unknown = 'unset'
    await act(async () => {
      got = await del.result.current.mutateAsync({ name: 'r' })
    })
    expect(got).toBeUndefined()
  })
})

describe('rills', () => {
  it('useInstallRill posts the candidate and refreshes the rills', async () => {
    let installed = false
    const f = mockFetch({
      'GET /api/rills': () => ({ body: installed ? [{ name: 'n' }] : [] }),
      'POST /api/rills/install': () => {
        installed = true
        return { body: { name: 'n', version: '1.0.0', registry: 'r', image: 'ghcr.io/x/a@sha256:1', rill: 'n@1.0.0' } }
      },
    })
    const { wrapper } = setup()
    const rills = renderHook(() => useRills(), { wrapper })
    await waitFor(() => expect(rills.result.current.data).toEqual([]))
    const install = renderHook(() => useInstallRill(), { wrapper })
    let answer: unknown
    await act(async () => {
      answer = await install.result.current.mutateAsync({ registry: 'r', repository: 'x/a', tag: 'v1.0.0' })
    })
    const [call] = f.callsTo('POST /api/rills/install')
    expect(JSON.parse(call.body!)).toEqual({ registry: 'r', repository: 'x/a', tag: 'v1.0.0' })
    expect(answer).toEqual({ name: 'n', version: '1.0.0', registry: 'r', image: 'ghcr.io/x/a@sha256:1', rill: 'n@1.0.0' })
    await waitFor(() => expect(rills.result.current.data).toEqual([{ name: 'n' }]))
  })

  it('useRemoveRillVersion deletes one version, refreshes the list and drops that version', async () => {
    const f = mockFetch({ 'DELETE /api/rills/n/1.0.0': { status: 204 } })
    const { client, wrapper } = setup()
    const spy = vi.spyOn(client, 'invalidateQueries')
    const removed = vi.spyOn(client, 'removeQueries')
    const del = renderHook(() => useRemoveRillVersion(), { wrapper })
    await act(async () => {
      await del.result.current.mutateAsync({ name: 'n', version: '1.0.0' })
    })
    expect(f.callsTo('DELETE /api/rills/n/1.0.0')).toHaveLength(1)
    expect(spy).toHaveBeenCalledWith({ queryKey: ['rills'] })
    // The deleted version is gone: dropped, not read again.
    expect(removed).toHaveBeenCalledWith({ queryKey: ['rill', 'n', '1.0.0'] })
    expect(spy).not.toHaveBeenCalledWith({ queryKey: ['rill', 'n', '1.0.0'] })
  })
})

describe('useHistoryQuery', () => {
  it('posts {sql} only and answers the result', async () => {
    const result = { columns: [{ name: 'n', type: 'BIGINT' }], rows: [[1]], truncated: false }
    const f = mockFetch({ 'POST /api/history/query': { body: result } })
    const { wrapper } = setup()
    const q = renderHook(() => useHistoryQuery(), { wrapper })
    const ac = new AbortController()
    let got: unknown
    await act(async () => {
      got = await q.result.current.mutateAsync({ sql: 'SELECT 1 AS n', signal: ac.signal })
    })
    expect(got).toEqual(result)
    const [call] = f.callsTo('POST /api/history/query')
    expect(JSON.parse(call.body!)).toEqual({ sql: 'SELECT 1 AS n' })
  })
})
