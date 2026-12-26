import { describe, expect, it } from 'vitest'
import { cellText, groupSchema, pageSize, schemaSQL } from './sqlResult'

describe('schemaSQL', () => {
  it('is the query the sidecar test pins', () => {
    expect(schemaSQL).toBe(
      "SELECT table_name, column_name, data_type FROM information_schema.columns WHERE table_name IN ('runs','run_records','mints','cost') ORDER BY table_name, ordinal_position",
    )
    expect(pageSize).toBe(500)
  })
})

describe('groupSchema', () => {
  const columns = [
    { name: 'table_name', type: 'VARCHAR' },
    { name: 'column_name', type: 'VARCHAR' },
    { name: 'data_type', type: 'VARCHAR' },
  ]

  it('groups the columns by view, runs, run_records and mints first, columns in order', () => {
    const got = groupSchema({
      columns,
      truncated: false,
      rows: [
        ['mints', 'ts', 'TIMESTAMP_NS'],
        ['mints', 'credential', 'VARCHAR'],
        ['run_records', 'uid', 'VARCHAR'],
        ['runs', 'v', 'BIGINT'],
        ['runs', 'uid', 'VARCHAR'],
      ],
    })
    expect(got).toEqual([
      { view: 'runs', columns: [{ name: 'v', type: 'BIGINT' }, { name: 'uid', type: 'VARCHAR' }] },
      { view: 'run_records', columns: [{ name: 'uid', type: 'VARCHAR' }] },
      { view: 'mints', columns: [{ name: 'ts', type: 'TIMESTAMP_NS' }, { name: 'credential', type: 'VARCHAR' }] },
    ])
  })

  it('lists the cost view after mints', () => {
    const got = groupSchema({ columns, truncated: false, rows: [['cost', 'ts', 'TIMESTAMP_NS'], ['mints', 'ts', 'TIMESTAMP_NS'], ['runs', 'uid', 'VARCHAR']] })
    expect(got.map((v) => v.view)).toEqual(['runs', 'mints', 'cost'])
  })

  it('keeps a view it does not know, after the known ones', () => {
    const got = groupSchema({ columns, truncated: false, rows: [['other', 'a', 'INTEGER'], ['runs', 'uid', 'VARCHAR']] })
    expect(got.map((g) => g.view)).toEqual(['runs', 'other'])
  })

  it('is empty for no rows', () => {
    expect(groupSchema({ columns, truncated: false, rows: [] })).toEqual([])
  })
})

describe('cellText', () => {
  it.each([
    ['null', null, { text: 'null', kind: 'null' }],
    ['undefined', undefined, { text: 'null', kind: 'null' }],
    ['an empty string', '', { text: '', kind: 'text' }],
    ['the string "null"', 'null', { text: 'null', kind: 'text' }],
    ['a string', 'succeeded', { text: 'succeeded', kind: 'text' }],
    ['a big number given as a string', '170141183460469231731687303715884105727', { text: '170141183460469231731687303715884105727', kind: 'text' }],
    ['a number', 42, { text: '42', kind: 'number' }],
    ['a fraction', 0.5, { text: '0.5', kind: 'number' }],
    ['true', true, { text: 'true', kind: 'bool' }],
    ['false', false, { text: 'false', kind: 'bool' }],
    ['nested JSON', { a: [1, { b: null }], c: 'x' }, { text: '{"a":[1,{"b":null}],"c":"x"}', kind: 'json' }],
    ['a list', [1, 'two'], { text: '[1,"two"]', kind: 'json' }],
  ])('%s', (_, v, want) => {
    expect(cellText(v)).toEqual(want)
  })
})
