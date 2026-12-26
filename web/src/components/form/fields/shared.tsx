import { createContext, useContext, useId, type ReactNode } from 'react'
import { hintOf, type ConfigError, type FieldModel } from '../../../lib/schema'
import { cn } from '../../ui/cn'
import { Label } from '../../ui/label'

// FieldProps are what every field control gets: its model, the JSON
// Pointer of its value in the config, the value (undefined when absent)
// and how to change it (undefined removes it).
export interface FieldProps {
  field: FieldModel
  path: string
  value: unknown
  onChange: (value: unknown) => void
  // inArray: the field is an array's item, which clearing never removes.
  inArray?: boolean
}

// FormContext carries what every field needs from the form: the server's
// errors at a path, whether the form is disabled, where to report what a
// field holds back, and how to draw a nested field (passed down so that group fields need not import the
// dispatcher).
export interface FormContextValue {
  errorsAt: (path: string) => string[]
  disabled: boolean
  Field: (props: FieldProps) => ReactNode
  // report lists, under a field's own id, what it holds back from the
  // value (a map row with an empty or repeated key); [] withdraws them.
  // The form lists them with the config's problems.
  report: (id: string, problems: ConfigError[]) => void
}

export const FormContext = createContext<FormContextValue>({ errorsAt: () => [], disabled: false, Field: () => null, report: () => {} })

export const useForm = () => useContext(FormContext)

// What a sensitive config field's note says: the Pipeline keeps the value
// as written; run records and views mask it.
export const sensitiveNote = 'Stored in the pipeline as written; masked in run history. For a secret, use a sensitive parameter ({{$.name}}) or a Secret.'

// The problem of an array item whose text was cleared.
export const emptyItem = 'Enter a value or remove the item.'

// helpText is a field's muted help line: its description, then the hint
// its schema gives before the server has checked anything (a range, a
// default).
export function helpText(field: FieldModel): string | undefined {
  const hint = hintOf(field)
  const desc = field.description
  if (!desc) return hint
  if (!hint) return desc
  return `${desc}${/[.!?:]\s*$/.test(desc) ? ' ' : '. '}${hint}`
}

// placeholderOf is a text input's placeholder: the schema's default, when
// it is text or a number.
export function placeholderOf(field: FieldModel): string | undefined {
  const d = field.default
  return typeof d === 'string' || (typeof d === 'number' && Number.isFinite(d)) ? String(d) : undefined
}

// FieldIds are the ids of a field's control and of what describes it.
export interface FieldIds {
  id: string
  descId: string
  noteId: string
  errorId: string
  describedBy: string | undefined
  errors: string[]
  invalid: boolean
}

// useFieldIds names a field's parts and gathers its errors: the server's
// at path, then a problem the control found itself (local).
export function useFieldIds(field: FieldModel, path: string, local?: string): FieldIds {
  const base = useId()
  const { errorsAt } = useForm()
  const errors = [...(local ? [local] : []), ...errorsAt(path)]
  const ids = { id: `${base}-c`, descId: `${base}-d`, noteId: `${base}-n`, errorId: `${base}-e` }
  const describedBy = [helpText(field) && ids.descId, field.sensitive && ids.noteId, errors.length > 0 && ids.errorId].filter(Boolean).join(' ') || undefined
  return { ...ids, describedBy, errors, invalid: errors.length > 0 }
}

// FieldFrame lays out one field: its label (for the control when
// labelFor), the control, the description, the sensitive note and the
// errors. inline puts the label and control on one row (a switch).
export function FieldFrame({ field, ids, labelFor = true, inline = false, aside, children }: { field: FieldModel; ids: FieldIds; labelFor?: boolean; inline?: boolean; aside?: ReactNode; children: ReactNode }) {
  const label = (
    <Label htmlFor={labelFor ? ids.id : undefined} className="text-xs">
      {field.title}
      {field.required && (
        <span aria-hidden className="ml-0.5 text-destructive">
          *
        </span>
      )}
    </Label>
  )
  return (
    <div className="grid min-w-0 grid-cols-[minmax(0,1fr)] gap-1.5">
      {inline ? (
        <div className="flex items-center justify-between gap-3">
          {label}
          <div className="flex items-center gap-2">
            {aside}
            {children}
          </div>
        </div>
      ) : (
        <>
          <div className="flex items-center justify-between gap-2">
            {label}
            {aside}
          </div>
          {children}
        </>
      )}
      <Help field={field} ids={ids} />
    </div>
  )
}

// Help is a field's help line (description and hint), sensitive note and
// errors.
export function Help({ field, ids }: { field: FieldModel; ids: FieldIds }) {
  const help = helpText(field)
  return (
    <>
      {help && (
        <p id={ids.descId} className="whitespace-pre-wrap break-words text-[11px] text-muted-foreground">
          {help}
        </p>
      )}
      {field.sensitive && (
        <p id={ids.noteId} className="text-[11px] text-muted-foreground">
          {sensitiveNote}
        </p>
      )}
      <Problems id={ids.errorId} errors={ids.errors} />
    </>
  )
}

export function Problems({ id, errors, className }: { id?: string; errors: string[]; className?: string }) {
  if (errors.length === 0) return null
  return (
    <div id={id} className={cn('grid gap-0.5', className)}>
      {errors.map((e, i) => (
        <p key={i} className="whitespace-pre-wrap break-words text-[11px] text-destructive">
          {e}
        </p>
      ))}
    </div>
  )
}

// Group is the frame of an object or array field: a fieldset named by its
// title, with the errors at the group's own path at its top. An array's
// item (inArray) is named by its header, never marked required: the
// marks are on its own fields.
export function Group({ field, ids, inArray = false, children, actions }: { field: FieldModel; ids: FieldIds; inArray?: boolean; children: ReactNode; actions?: ReactNode }) {
  return (
    <fieldset aria-describedby={ids.describedBy} aria-invalid={ids.invalid || undefined} className="grid min-w-0 grid-cols-[minmax(0,1fr)] gap-3 rounded-md border border-border p-3">
      <legend className="px-1 text-xs font-medium">
        {field.title}
        {field.required && !inArray && (
          <span aria-hidden className="ml-0.5 text-destructive">
            *
          </span>
        )}
      </legend>
      <Problems id={ids.errorId} errors={ids.errors} />
      {field.description && (
        <p id={ids.descId} className="-mt-1 whitespace-pre-wrap break-words text-[11px] text-muted-foreground">
          {field.description}
        </p>
      )}
      {children}
      {actions}
    </fieldset>
  )
}
