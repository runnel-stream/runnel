// Helpers of the History tab: the query that lists the views and their
// columns, and how a result's cells are shown.
import type { QueryResult } from './types'

// schemaSQL lists the history views' columns. The sidecar's tests pin it
// (query/server_test.go TestQuerySchemaListing).
export const schemaSQL =
  "SELECT table_name, column_name, data_type FROM information_schema.columns WHERE table_name IN ('runs','run_records','mints','cost') ORDER BY table_name, ordinal_position"

// pageSize is how many rows of a result are rendered at once.
export const pageSize = 500

// The order the views are listed in; any other comes after them.
const viewOrder = ['runs', 'run_records', 'mints', 'cost']

export interface SchemaView {
  view: string
  columns: { name: string; type: string }[]
}

// groupSchema reads schemaSQL's result (rows of table_name, column_name,
// data_type) into one entry per view, its columns in the order given.
export function groupSchema(r: QueryResult): SchemaView[] {
  const byView = new Map<string, SchemaView>()
  for (const [view, name, type] of r.rows) {
    const key = String(view)
    let v = byView.get(key)
    if (!v) {
      v = { view: key, columns: [] }
      byView.set(key, v)
    }
    v.columns.push({ name: String(name), type: String(type) })
  }
  const rank = (v: string) => {
    const i = viewOrder.indexOf(v)
    return i < 0 ? viewOrder.length : i
  }
  return [...byView.values()].sort((a, b) => rank(a.view) - rank(b.view))
}

export type CellKind = 'null' | 'text' | 'number' | 'bool' | 'json'

// cellText is how a result's value is shown: null as "null" (kind null,
// shown apart from the text "null"), a string as it is, also when empty
// (big numbers and times come as strings), objects and lists as compact
// JSON.
export function cellText(v: unknown): { text: string; kind: CellKind } {
  if (v === null || v === undefined) return { text: 'null', kind: 'null' }
  if (typeof v === 'string') return { text: v, kind: 'text' }
  if (typeof v === 'number') return { text: String(v), kind: 'number' }
  if (typeof v === 'boolean') return { text: String(v), kind: 'bool' }
  if (typeof v === 'object') return { text: JSON.stringify(v), kind: 'json' }
  return { text: String(v), kind: 'text' }
}
