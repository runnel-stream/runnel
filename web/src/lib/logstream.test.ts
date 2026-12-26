import { cleanup } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { FakeEventSource } from '../test/server'
import { followLogs } from './logstream'

beforeEach(() => FakeEventSource.install())
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

function handlers() {
  return { line: vi.fn(), end: vi.fn(), error: vi.fn() }
}

describe('followLogs', () => {
  it('passes each line as it comes, then end, and closes', () => {
    const on = handlers()
    followLogs('https://h/api/envs/p/e/runs/r/logs?node=a&follow=1', on)
    const es = FakeEventSource.latest()
    expect(es.url).toBe('https://h/api/envs/p/e/runs/r/logs?node=a&follow=1')
    es.send('line', 'first')
    es.send('line', '<img src=x onerror=alert(1)>')
    expect(on.line.mock.calls).toEqual([['first'], ['<img src=x onerror=alert(1)>']])
    es.send('end', '{}')
    expect(on.end).toHaveBeenCalledOnce()
    expect(es.readyState).toBe(FakeEventSource.CLOSED)
    es.send('line', 'late')
    expect(on.line).toHaveBeenCalledTimes(2)
  })

  it('closes on a broken connection rather than reconnecting, and reports it', () => {
    const on = handlers()
    followLogs('https://h/x', on)
    const es = FakeEventSource.latest()
    es.fail()
    expect(es.readyState).toBe(FakeEventSource.CLOSED)
    expect(on.error).toHaveBeenCalledOnce()
    expect(FakeEventSource.instances).toHaveLength(1)
  })

  it('reports the server’s error event with its text', () => {
    const on = handlers()
    followLogs('https://h/x', on)
    FakeEventSource.latest().send('error', 'a log line is longer than 1048576 bytes')
    expect((on.error.mock.calls[0][0] as Error).message).toBe('a log line is longer than 1048576 bytes')
  })

  it('returns a close that stops every handler', () => {
    const on = handlers()
    const close = followLogs('https://h/x', on)
    close()
    const es = FakeEventSource.latest()
    expect(es.readyState).toBe(FakeEventSource.CLOSED)
    es.send('line', 'x')
    es.fail()
    expect(on.line).not.toHaveBeenCalled()
    expect(on.error).not.toHaveBeenCalled()
  })
})
