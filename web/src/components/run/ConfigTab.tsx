import { useQuery } from '@tanstack/react-query'
import { FileQuestion } from 'lucide-react'
import { useState } from 'react'
import { parseRillRef, rillQuery } from '../../lib/queries'
import { runNode } from '../../lib/runNode'
import { isRecord } from '../../lib/schema'
import type { RunDetail } from '../../lib/types'
import { EmptyState } from '../common/EmptyState'
import { JsonView } from '../common/JsonView'
import { Loading } from '../common/Loading'
import { ModeSwitch } from '../form/ModeSwitch'
import { SchemaForm } from '../form/SchemaForm'

const modes = [
  ['form', 'Form'],
  ['json', 'JSON'],
] as const

// A run's config is never edited: its form writes nothing.
const writeNothing = () => {}

// ConfigTab shows how the run set up the node. Its config, as the run
// recorded it, is drawn through the form of its rill's config schema,
// read-only in every phase (a Run's spec is frozen), or as JSON when
// there is no form to draw: a custom image, a rill version that cannot
// be read any more, a rill without a schema, a config that is not an
// object. Under it, the resolved entry (image pinned, argv, mode, ports,
// parallel settings) with the config and resources of the recorded spec.
// Sensitive values arrive masked by the server and are shown as they
// arrive.
export function ConfigTab({ record, nodeId }: { record: RunDetail; nodeId: string }) {
  const { resolved, spec } = runNode(record, nodeId)
  const ref = resolved?.rill ?? spec?.rill
  const parsed = ref ? parseRillRef(ref) : null
  const rill = useQuery(rillQuery(parsed?.name ?? '', parsed?.version ?? ''))
  const [mode, setMode] = useState<'form' | 'json'>('form')

  if (!resolved && !spec) {
    return <EmptyState icon={FileQuestion} title="The run’s record holds no configuration for this node" className="m-3" />
  }
  const config: unknown = spec?.config
  const schema = rill.data?.descriptor.configSchema
  const hasSchema = schema !== undefined && schema !== null
  const formable = hasSchema && (config === undefined || isRecord(config))
  const loading = parsed !== null && rill.isPending
  // The rill the run names cannot be read: removed since, or an error.
  const unread = !!ref && (parsed === null || rill.isError)
  const configLabel = `Config of ${nodeId}`
  // A record without the resolved entry falls back to the spec's node.
  const whole = { ...(resolved ?? spec), config, resources: spec?.resources }

  return (
    <div className="grid h-full content-start gap-4 overflow-y-auto p-3">
      <section aria-label="Config" className="grid gap-3">
        <div className="flex min-h-7 items-center justify-between gap-2">
          <h3 className="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">Config</h3>
          {formable && <ModeSwitch modes={modes} value={mode} onChange={setMode} />}
        </div>
        {loading ? (
          <Loading label="Loading rill…" className="py-6" />
        ) : formable && mode === 'form' ? (
          // Disabled fields are dimmed for a form that waits; this one is
          // for reading, so its values keep their full contrast, and the
          // buttons that would change it (add, move, remove; not the
          // selects and switches, which have a role) are left out.
          <div className="[&_:disabled]:!cursor-default [&_:disabled]:!opacity-100 [&_button:disabled:not([role])]:!hidden">
            <SchemaForm schema={schema} value={(config as Record<string, unknown> | undefined) ?? {}} onChange={writeNothing} disabled />
          </div>
        ) : (
          <>
            {unread && (
              <p className="text-[11px] text-muted-foreground">
                Rill {ref} is not installed, or cannot be read: its config is shown as JSON.
              </p>
            )}
            {config === undefined ? <p className="text-xs text-muted-foreground">No config</p> : <JsonView value={config} label={configLabel} minHeight="6rem" />}
          </>
        )}
      </section>
      <details className="group">
        <summary className="cursor-pointer select-none text-[11px] font-medium uppercase tracking-wide text-muted-foreground">Resolved</summary>
        <div className="pt-3">
          <JsonView value={whole} label={`Configuration of ${nodeId}`} minHeight="16rem" />
        </div>
      </details>
    </div>
  )
}
