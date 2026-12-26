// RillDialog shows one installed rill, a version at a time: its pinned
// image, ports, needs, network, config schema, the Pipelines that use it
// and its docs, with a delete of the version. Titles, descriptions and
// docs come from image labels, so from whoever built the image: they are
// text, never HTML, and docs are not rendered as Markdown.
import { keepPreviousData, useQuery } from '@tanstack/react-query'
import { Trash2 } from 'lucide-react'
import { useId, useState, type ReactNode } from 'react'
import { formatTime } from '../../lib/format'
import { rillQuery, useRemoveRillVersion, useRills } from '../../lib/queries'
import type { Descriptor, Need, Output, RillSummary } from '../../lib/types'
import { Badge } from '../common/Badge'
import { ConfirmDialog } from '../common/ConfirmDialog'
import { ErrorState } from '../common/ErrorState'
import { JsonView } from '../common/JsonView'
import { Loading } from '../common/Loading'
import { ModeSwitch } from '../form/ModeSwitch'
import { SchemaForm } from '../form/SchemaForm'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from '../ui/dialog'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select'
import { useToast } from '../ui/toast'

// RillDialog is open while name is set. The rill last shown is kept while
// it closes, so that its content does not blank out during the close
// animation.
export function RillDialog({ name, onClose }: { name: string | null; onClose(): void }) {
  const rills = useRills()
  const found = name === null ? undefined : rills.data?.find((r) => r.name === name)
  const [summary, setSummary] = useState<RillSummary>()
  if (found && found !== summary) setSummary(found)

  return (
    <Dialog open={name !== null} onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="max-h-[90vh] max-w-4xl overflow-y-auto">
        {summary ? (
          // Keyed by the rill, so that another rill starts at its newest
          // version.
          <RillBody key={summary.name} summary={summary} onClose={onClose} />
        ) : (
          <DialogHeader>
            <DialogTitle>{name}</DialogTitle>
            <DialogDescription className="sr-only">An installed rill.</DialogDescription>
          </DialogHeader>
        )}
      </DialogContent>
    </Dialog>
  )
}

function Section({ title, action, children }: { title: string; action?: ReactNode; children: ReactNode }) {
  const id = useId()
  return (
    <section aria-labelledby={id} className="space-y-1.5">
      <div className="flex min-h-7 items-center justify-between gap-2">
        <h3 id={id} className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
          {title}
        </h3>
        {action}
      </div>
      <div className="text-sm">{children}</div>
    </section>
  )
}

const schemaModes = [
  ['form', 'Form'],
  ['schema', 'Schema'],
] as const

// SchemaPreview shows a rill's config schema as the form it draws in the
// editor, or as it is written. The form is a preview: what is typed into
// it is kept here only, and saved nowhere.
function SchemaPreview({ schema }: { schema: unknown }) {
  const [mode, setMode] = useState<'form' | 'schema'>('form')
  const [value, setValue] = useState<Record<string, unknown>>({})
  return (
    <Section title="Config schema" action={<ModeSwitch modes={schemaModes} value={mode} onChange={setMode} />}>
      {mode === 'form' ? (
        <div className="grid gap-3">
          <SchemaForm schema={schema} value={value} onChange={setValue} />
          <p className="text-xs text-muted-foreground">A preview of the form this schema draws. Nothing typed here is saved.</p>
        </div>
      ) : (
        <JsonView value={schema} label="Config schema" minHeight="8rem" />
      )}
    </Section>
  )
}

const none = (text: string) => <p className="text-muted-foreground">{text}</p>

function RillBody({ summary, onClose }: { summary: RillSummary; onClose(): void }) {
  const del = useRemoveRillVersion()
  const { toast } = useToast()
  // The version picked; null for the newest. Versions deleted here are
  // left out until the list is read again without them.
  const [picked, setPicked] = useState<string | null>(null)
  const [removed, setRemoved] = useState<string[]>([])
  const [confirming, setConfirming] = useState(false)
  // Set once the last version is deleted: the dialog closes, and the
  // version, gone, is not read again while it does.
  const [closing, setClosing] = useState(false)
  const versions = summary.versions.filter((v) => !removed.includes(v))
  const version = picked !== null && versions.includes(picked) ? picked : versions[versions.length - 1]
  const detail = useQuery({ ...rillQuery(summary.name, version), enabled: !closing, placeholderData: closing ? keepPreviousData : undefined })

  const remove = async () => {
    await del.mutateAsync({ name: summary.name, version })
    toast({ title: `${summary.name}@${version} deleted.` })
    const rest = versions.filter((v) => v !== version)
    if (rest.length === 0) {
      setClosing(true)
      onClose()
      return
    }
    setRemoved((r) => [...r, version])
    setPicked(null)
  }

  return (
    <div className="grid min-w-0 gap-5">
      <DialogHeader>
        <DialogTitle className="break-words">{summary.title || summary.name}</DialogTitle>
        <DialogDescription asChild>
          <div className="flex min-w-0 flex-wrap items-center gap-2">
            <span className="min-w-0 break-all font-mono text-foreground">{summary.name}</span>
            <Badge>{summary.category}</Badge>
            <span className="min-w-0 break-all">from {summary.registry}</span>
          </div>
        </DialogDescription>
        {summary.description && <p className="break-words text-sm">{summary.description}</p>}
      </DialogHeader>

      <div className="flex items-center justify-between gap-4">
        <Select value={version} onValueChange={setPicked}>
          <SelectTrigger aria-label="Version" className="h-8 w-48 font-mono text-xs">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {[...versions].reverse().map((v) => (
              <SelectItem key={v} value={v} className="font-mono text-xs">
                {v}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        <Button variant="outline" size="sm" className="text-destructive hover:text-destructive" onClick={() => setConfirming(true)}>
          <Trash2 />
          Delete this version
        </Button>
      </div>

      {detail.isPending ? (
        <Loading label="Loading version…" />
      ) : detail.isError ? (
        <ErrorState title="This version cannot be read" error={detail.error} onRetry={() => void detail.refetch()} />
      ) : (
        <div className="grid min-w-0 gap-5">
          <Section title="Image">
            <p className="break-all font-mono text-xs">{detail.data.image}</p>
            <p className="text-xs text-muted-foreground">Installed {formatTime(detail.data.installed)}</p>
          </Section>
          <Ports descriptor={detail.data.descriptor} />
          <Section title="Needs">
            {detail.data.descriptor.needs?.length ? (
              <ul className="space-y-2">
                {detail.data.descriptor.needs.map((n, i) => (
                  <NeedLines key={i} need={n} />
                ))}
              </ul>
            ) : (
              none('None')
            )}
          </Section>
          <Section title="Network">
            <p>{detail.data.descriptor.network ? 'May reach the network' : 'No network'}</p>
          </Section>
          {detail.data.descriptor.configSchema !== undefined && detail.data.descriptor.configSchema !== null ? (
            // Keyed by the version, so that what was typed into one
            // version's preview is not carried to another's.
            <SchemaPreview key={detail.data.version} schema={detail.data.descriptor.configSchema} />
          ) : (
            <Section title="Config schema">{none('No config')}</Section>
          )}
          <Section title="Used by">
            {detail.data.usedBy.length > 0 ? (
              <ul className="space-y-0.5 font-mono text-xs">
                {detail.data.usedBy.map((u) => (
                  <li key={u}>{u}</li>
                ))}
              </ul>
            ) : (
              none('Not used by any pipeline')
            )}
          </Section>
          {detail.data.descriptor.docs && (
            <Section title="Documentation">
              <pre className="max-h-96 overflow-y-auto whitespace-pre-wrap break-words rounded-md border bg-muted/30 p-3 font-sans text-sm">{detail.data.descriptor.docs}</pre>
            </Section>
          )}
        </div>
      )}

      {/* Inside the dialog's content, so that clicks in it do not count as
          outside the rill dialog. */}
      <ConfirmDialog
        open={confirming}
        onOpenChange={setConfirming}
        title={`Delete ${summary.name}@${version}?`}
        body="Pipelines cannot use a version that is not installed."
        confirmLabel="Delete"
        destructive
        onConfirm={remove}
      />
    </div>
  )
}

const outputName = (o: Output) => (typeof o === 'string' ? o : o.name)
const outputMedia = (o: Output) => (typeof o === 'string' ? undefined : o.mediaType)

function Ports({ descriptor: d }: { descriptor: Descriptor }) {
  const outputs = d.outputs ?? []
  return (
    <Section title="Ports">
      <dl className="grid grid-cols-[6rem_1fr] gap-x-3 gap-y-1">
        <dt className="text-muted-foreground">Input</dt>
        {/* An empty media type takes any. */}
        <dd className="min-w-0 break-all font-mono text-xs leading-5">{d.input ? d.input.mediaType || '*/*' : <span className="font-sans text-sm">none (a source)</span>}</dd>
        <dt className="text-muted-foreground">Outputs</dt>
        <dd className="min-w-0">
          {outputs.length > 0 && (
            <ul className="space-y-0.5">
              {outputs.map((o, i) => (
                <li key={i} className="flex min-w-0 gap-2 font-mono text-xs leading-5">
                  <span className="min-w-0 break-all">{outputName(o)}</span>
                  {outputMedia(o) && <span className="min-w-0 break-all text-muted-foreground">{outputMedia(o)}</span>}
                </li>
              ))}
            </ul>
          )}
          {d.dynamicOutputs && <p className="text-sm">dynamic outputs</p>}
          {outputs.length === 0 && !d.dynamicOutputs && <p className="text-sm text-muted-foreground">none</p>}
        </dd>
      </dl>
    </Section>
  )
}

function NeedLines({ need: n }: { need: Need }) {
  const lines: string[] = []
  if (n.scopes?.length) lines.push(`scopes: ${n.scopes.join(', ')}`)
  if (n.permissions?.actions?.length) lines.push(`actions: ${n.permissions.actions.join(', ')}`)
  if (n.permissions?.resources?.length) lines.push(`resources: ${n.permissions.resources.join(', ')}`)
  return (
    <li>
      <p className="break-words">
        <span className="font-medium">{n.kind}</span>
        {n.name && <span className="break-all font-mono text-xs"> {n.name}</span>}
        {n.optional && <span className="text-muted-foreground"> (optional)</span>}
      </p>
      {lines.map((l) => (
        <p key={l} className="break-words font-mono text-xs text-muted-foreground">
          {l}
        </p>
      ))}
    </li>
  )
}
