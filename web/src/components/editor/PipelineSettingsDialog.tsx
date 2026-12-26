import { Plus, Trash2 } from 'lucide-react'
import { Component, useId, useState, type ReactNode } from 'react'
import { parseTyped } from '../../lib/json'
import { durationProblem, labelKeyProblem, labelValueProblem } from '../../lib/names'
import { setLabels, setSpecField, type Doc } from '../../lib/pipelineDoc'
import type { Retention } from '../../lib/types'
import { JsonEditor } from '../common/JsonEditor'
import { draftOf, ParamsForm, type ParamsDraft } from '../common/ParamsForm'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog'
import { Input } from '../ui/input'
import { Label } from '../ui/label'
import { Switch } from '../ui/switch'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../ui/tabs'
import { Muted } from './panelFields'

interface PipelineSettingsDialogProps {
  doc: Doc
  open: boolean
  onOpenChange: (open: boolean) => void
  // Called once on Apply with the document holding all three settings.
  onChange: (next: Doc) => void
}

// The label prefix that is Runnel's own: such labels are shown, not edited,
// and kept as they are.
const RESERVED_PREFIX = 'runnel.stream/'

// A Kubernetes quantity, not negative. Whether it is a whole number of
// bytes is the engine's to judge (checkRetention).
const quantityPattern = /^([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+|[KMGTPE]i|[kMGTPE]|m)?$/

const isRecord = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v)

const OBJECT_SCHEMA = 'The params schema must be an object schema.'

// PipelineSettingsDialog edits what belongs to the whole pipeline: the
// params schema (spec.params), retention (spec.retention) and the labels.
// It edits a draft; Apply makes one change of the document.
export function PipelineSettingsDialog({ doc, open, onOpenChange, onChange }: PipelineSettingsDialogProps) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-h-[90vh] max-w-2xl grid-rows-[auto_minmax(0,1fr)_auto] overflow-hidden">
        <DialogHeader>
          <DialogTitle>Pipeline settings</DialogTitle>
          <DialogDescription>
            Run parameters, retention and labels of {doc.metadata.name}. Applied changes are saved like any other edit.
          </DialogDescription>
        </DialogHeader>
        {/* Mounted per opening: the draft starts from the document. */}
        {open && (
          <SettingsBody
            doc={doc}
            onCancel={() => onOpenChange(false)}
            onApply={(next) => {
              onChange(next)
              onOpenChange(false)
            }}
          />
        )}
      </DialogContent>
    </Dialog>
  )
}

interface LabelRow {
  key: string
  value: string
}

interface RetentionDraft {
  afterEnd: string
  trimConsumed: boolean
  recordBytes: string
}

const textOf = (v: unknown): string => (v === undefined || v === null ? '' : String(v))

function SettingsBody({ doc, onCancel, onApply }: { doc: Doc; onCancel: () => void; onApply: (next: Doc) => void }) {
  const stored = doc.spec.params
  const [storedText] = useState(stored === undefined ? '' : JSON.stringify(stored, null, 2))
  const [paramsText, setParamsText] = useState(storedText)
  const oldRetention: Retention & Record<string, unknown> = isRecord(doc.spec.retention) ? doc.spec.retention : {}
  const [retention, setRetention] = useState<RetentionDraft>({
    afterEnd: textOf(oldRetention.afterEnd),
    trimConsumed: oldRetention.trimConsumed === true,
    recordBytes: textOf(oldRetention.recordBytes),
  })
  const allLabels = doc.metadata.labels ?? {}
  const reserved = Object.entries(allLabels).filter(([k]) => k.startsWith(RESERVED_PREFIX))
  const [rows, setRows] = useState<LabelRow[]>(() => Object.entries(allLabels).flatMap(([key, value]) => (key.startsWith(RESERVED_PREFIX) ? [] : [{ key, value }])))

  // The stored schema, untouched, is carried as it is: the object-schema
  // rule is the console's, not the engine's (which takes any schema), and
  // must not block Apply of the other tabs.
  const params: ParsedParams = paramsText === storedText ? { value: stored } : paramsOf(paramsText)
  const afterEndProblem = durationProblem(retention.afterEnd.trim())
  const recordBytesProblem = quantityProblem(retention.recordBytes.trim())
  const rowProblems = labelProblems(rows, reserved.map(([k]) => k))
  const problems = {
    params: 'error' in params,
    retention: !!afterEndProblem || !!recordBytesProblem,
    labels: rowProblems.some((p) => p !== ''),
  }
  const blocked = problems.params || problems.retention || problems.labels

  const apply = () => {
    if (blocked || 'error' in params) return
    // A field left as it was keeps its stored value as it is (a number
    // written outside the console stays a number).
    const keep = (text: string, old: unknown) => (text === '' ? undefined : text === textOf(old) ? old : text)
    const r: Record<string, unknown> = { ...oldRetention }
    const set = (k: string, v: unknown) => {
      if (v === undefined) delete r[k]
      else r[k] = v
    }
    set('afterEnd', keep(retention.afterEnd.trim(), oldRetention.afterEnd))
    set('trimConsumed', retention.trimConsumed ? true : undefined)
    set('recordBytes', keep(retention.recordBytes.trim(), oldRetention.recordBytes))
    const labels: Record<string, string> = Object.fromEntries(reserved)
    for (const row of rows) if (row.key !== '' || row.value !== '') labels[row.key] = row.value
    let next = setSpecField(doc, 'params', params.value)
    next = setSpecField(next, 'retention', Object.keys(r).length > 0 ? (r as Retention) : undefined)
    next = setLabels(next, labels)
    onApply(next)
  }

  return (
    <>
      <Tabs defaultValue="params" className="flex min-h-0 flex-col">
        <TabsList>
          <TabsTrigger value="params">
            Params
            {problems.params && <ProblemDot />}
          </TabsTrigger>
          <TabsTrigger value="retention">
            Retention
            {problems.retention && <ProblemDot />}
          </TabsTrigger>
          <TabsTrigger value="labels">
            Labels
            {problems.labels && <ProblemDot />}
          </TabsTrigger>
        </TabsList>
        <div className="min-h-0 overflow-y-auto pr-1">
          <TabsContent value="params" forceMount className="data-[state=inactive]:hidden">
            <ParamsTab text={paramsText} onText={setParamsText} parsed={params} />
          </TabsContent>
          <TabsContent value="retention" forceMount className="data-[state=inactive]:hidden">
            <RetentionTab draft={retention} onChange={setRetention} afterEndProblem={afterEndProblem} recordBytesProblem={recordBytesProblem} />
          </TabsContent>
          <TabsContent value="labels" forceMount className="data-[state=inactive]:hidden">
            <LabelsTab rows={rows} onRows={setRows} problems={rowProblems} reserved={reserved} />
          </TabsContent>
        </div>
      </Tabs>
      <DialogFooter className="items-center">
        {blocked && <p className="mr-auto text-xs text-destructive">Fix the marked fields to apply.</p>}
        <Button variant="outline" onClick={onCancel}>
          Cancel
        </Button>
        <Button disabled={blocked} onClick={apply}>
          Apply
        </Button>
      </DialogFooter>
    </>
  )
}

function ProblemDot() {
  return <span aria-hidden className="h-1.5 w-1.5 rounded-full bg-destructive" />
}

type ParsedParams = { value: Record<string, unknown> | undefined } | { error: string }

// paramsOf reads params schema text typed in the dialog: empty is no
// schema; otherwise JSON whose root is an object schema.
function paramsOf(text: string): ParsedParams {
  if (text.trim() === '') return { value: undefined }
  const v = parseTyped(text)
  if (!v.ok) return { error: v.error }
  if (!isRecord(v.value) || v.value.type !== 'object') return { error: OBJECT_SCHEMA }
  return { value: v.value }
}

function quantityProblem(t: string): string {
  if (t === '' || quantityPattern.test(t)) return ''
  return 'A quantity of bytes such as 256Mi or 1G.'
}

// labelProblems is the problem of each row ("" for none). A row with
// neither key nor value is skipped on Apply.
function labelProblems(rows: LabelRow[], reserved: string[]): string[] {
  const counts = new Map<string, number>()
  for (const k of [...reserved, ...rows.map((r) => r.key)]) if (k !== '') counts.set(k, (counts.get(k) ?? 0) + 1)
  return rows.map(({ key, value }) => {
    if (key === '' && value === '') return ''
    if (key === '') return 'A label needs a key.'
    if (key.startsWith(RESERVED_PREFIX)) return `Labels under ${RESERVED_PREFIX} are kept by Runnel.`
    const k = labelKeyProblem(key)
    if (k) return k
    if ((counts.get(key) ?? 0) > 1) return 'This key is used twice.'
    return labelValueProblem(value)
  })
}

function ParamsTab({ text, onText, parsed }: { text: string; onText: (t: string) => void; parsed: ParsedParams }) {
  const errorId = useId()
  const error = 'error' in parsed ? parsed.error : ''
  return (
    <div className="grid gap-4 md:grid-cols-2">
      <div className="grid content-start gap-1.5">
        <JsonEditor label="Params schema (JSON)" value={text} onChange={onText} minHeight="16rem" invalid={!!error} describedBy={error ? errorId : undefined} />
        {error ? (
          <p id={errorId} className="text-[11px] text-destructive">
            {error}
          </p>
        ) : (
          <Muted>A JSON Schema with type object; each property is a param of a run. Empty: the pipeline declares no params.</Muted>
        )}
      </div>
      <section aria-label="Preview" className="grid content-start gap-3 rounded-md border bg-muted/20 p-3">
        <h3 className="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">Preview of the run form</h3>
        {'error' in parsed ? (
          <Muted>Fix the schema to see the form.</Muted>
        ) : parsed.value === undefined ? (
          <Muted>Without a schema, a run takes any JSON object as its params.</Muted>
        ) : (
          // A new boundary and form per schema text: a schema the form
          // cannot draw shows a message, and the next one is drawn again.
          <PreviewBoundary key={text}>
            <Preview schema={parsed.value} />
          </PreviewBoundary>
        )}
      </section>
    </div>
  )
}

// Preview is the run form for schema; what is typed here goes nowhere.
function Preview({ schema }: { schema: Record<string, unknown> }) {
  const [draft, setDraft] = useState<ParamsDraft>(() => draftOf(schema))
  return <ParamsForm schema={schema} value={draft} onChange={setDraft} />
}

class PreviewBoundary extends Component<{ children: ReactNode }, { failed: boolean }> {
  state = { failed: false }

  static getDerivedStateFromError() {
    return { failed: true }
  }

  render() {
    return this.state.failed ? <Muted>This schema cannot be previewed.</Muted> : this.props.children
  }
}

interface RetentionTabProps {
  draft: RetentionDraft
  onChange: (d: RetentionDraft) => void
  afterEndProblem: string
  recordBytesProblem: string
}

function RetentionTab({ draft, onChange, afterEndProblem, recordBytesProblem }: RetentionTabProps) {
  const id = useId()
  return (
    <div className="grid gap-5">
      <TextSetting
        id={`${id}-after`}
        label="Keep after end"
        field="afterEnd"
        value={draft.afterEnd}
        placeholder="24h"
        problem={afterEndProblem}
        hint="How long a run's data is kept after the run ends: 90s, 24h, 1h30m; 0 deletes it at the next sweep. Empty keeps it."
        onChange={(afterEnd) => onChange({ ...draft, afterEnd })}
      />
      <div className="grid gap-1.5">
        <div className="flex items-center justify-between gap-3">
          <Label htmlFor={`${id}-trim`} className="text-xs">
            Trim consumed input <span className="font-mono font-normal text-muted-foreground">trimConsumed</span>
          </Label>
          <Switch id={`${id}-trim`} aria-label="Trim consumed input" checked={draft.trimConsumed} onCheckedChange={(trimConsumed) => onChange({ ...draft, trimConsumed })} />
        </div>
        <Muted>Deletes input every consumer has read while the run is in progress.</Muted>
      </div>
      <TextSetting
        id={`${id}-bytes`}
        label="Record bytes"
        field="recordBytes"
        value={draft.recordBytes}
        placeholder="256Mi"
        problem={recordBytesProblem}
        hint="With trimming, how much of the start of every output port is kept readable: a whole number of bytes such as 256Mi; 0 keeps nothing. Empty: 256Mi."
        onChange={(recordBytes) => onChange({ ...draft, recordBytes })}
      />
    </div>
  )
}

interface TextSettingProps {
  id: string
  label: string
  field: string
  value: string
  placeholder: string
  problem: string
  hint: string
  onChange: (v: string) => void
}

function TextSetting({ id, label, field, value, placeholder, problem, hint, onChange }: TextSettingProps) {
  return (
    <div className="grid gap-1.5">
      <Label htmlFor={id} className="text-xs">
        <span>{label}</span> <span className="font-mono font-normal text-muted-foreground">{field}</span>
      </Label>
      <Input
        id={id}
        aria-label={label}
        className="h-8 font-mono text-xs"
        value={value}
        placeholder={placeholder}
        aria-invalid={problem ? true : undefined}
        aria-describedby={`${id}-note`}
        onChange={(e) => onChange(e.target.value)}
      />
      <p id={`${id}-note`} className={problem ? 'text-[11px] text-destructive' : 'text-[11px] text-muted-foreground'}>
        {problem || hint}
      </p>
    </div>
  )
}

interface LabelsTabProps {
  rows: LabelRow[]
  onRows: (rows: LabelRow[]) => void
  problems: string[]
  reserved: [string, string][]
}

function LabelsTab({ rows, onRows, problems, reserved }: LabelsTabProps) {
  const id = useId()
  const set = (i: number, patch: Partial<LabelRow>) => onRows(rows.map((r, j) => (j === i ? { ...r, ...patch } : r)))
  return (
    <div className="grid gap-3">
      {rows.length === 0 && <Muted>No labels.</Muted>}
      <ul className="grid gap-2">
        {rows.map((r, i) => (
          <li key={i} className="grid gap-1">
            <div className="flex items-center gap-2">
              <Input
                aria-label={`Label key ${i + 1}`}
                className="h-8 flex-1 font-mono text-xs"
                placeholder="key"
                value={r.key}
                aria-invalid={problems[i] ? true : undefined}
                aria-describedby={problems[i] ? `${id}-${i}` : undefined}
                onChange={(e) => set(i, { key: e.target.value })}
              />
              <Input
                aria-label={`Label value ${i + 1}`}
                className="h-8 flex-1 font-mono text-xs"
                placeholder="value"
                value={r.value}
                aria-describedby={problems[i] ? `${id}-${i}` : undefined}
                onChange={(e) => set(i, { value: e.target.value })}
              />
              <Button variant="ghost" size="icon" aria-label={`Remove label ${i + 1}`} onClick={() => onRows(rows.filter((_, j) => j !== i))}>
                <Trash2 />
              </Button>
            </div>
            {problems[i] && (
              <p id={`${id}-${i}`} className="break-words text-[11px] text-destructive">
                {problems[i]}
              </p>
            )}
          </li>
        ))}
      </ul>
      <div>
        <Button variant="outline" size="sm" onClick={() => onRows([...rows, { key: '', value: '' }])}>
          <Plus />
          Add label
        </Button>
      </div>
      {reserved.length > 0 && (
        <section aria-label="Runnel's labels" className="grid gap-1.5">
          <Muted>Runnel's own labels, kept as they are:</Muted>
          <ul className="grid gap-1">
            {reserved.map(([k, v]) => (
              <li key={k} className="flex gap-2 rounded-md border bg-muted/30 px-2.5 py-1.5 font-mono text-xs">
                <span className="break-all">{k}</span>
                <span className="text-muted-foreground">=</span>
                <span className="break-all">{v}</span>
              </li>
            ))}
          </ul>
        </section>
      )}
      <Muted>Keys are Kubernetes label keys (an optional prefix such as example.com/, then a name); values have at most 63 characters and may be empty.</Muted>
    </div>
  )
}
