// The pipeline editor: the document the canvas edits, its undo history,
// and its saves to the Bundle. Every change is kept at once and saved
// SAVE_DEBOUNCE_MS after the last one; one save is in flight at a time,
// and the newest document replaces any older one waiting. A change made
// elsewhere (another tab, an agent) is heard through the project's event
// stream as a newer Bundle revision than this session's own saves got,
// and the pipeline is read again: with no unsaved edits the read replaces
// the document; with unsaved edits it never does, the local document wins
// on its next save, and a toast says so only when the stored pipeline
// really is another than the one last saved (the revision is the whole
// environment's: a write to another object moves it too). A new
// pipeline (create) is read first too: a pipeline already stored under
// the name is opened as it is (existed), never written over.
//
// Every save is conditional on the object revision this session last
// adopted from a read or had acknowledged by a save (If-Match), and a
// first save of a new pipeline on nothing being stored (If-None-Match:
// *). A save refused (412) because the pipeline changed elsewhere reads
// it and saves again over it, saying so once; after MAX_CONFLICTS refusals
// in a row it stops. A save that ended without an acknowledged revision
// (its answer was lost) makes the next save read first.
import { useQueryClient } from '@tanstack/react-query'
import { useEffect, useMemo, useRef, useSyncExternalStore } from 'react'
import { useToast } from '../components/ui/toast'
import { ApiError, refusal } from './api'
import { onBundleRevision, useProjectEvents } from './events'
import { createHistory } from './history'
import { emptyDoc, LAYOUT_KEY, LAYOUT_REMOVE, sameDoc, type Doc } from './pipelineDoc'
import { pipelineQuery, usePutPipeline } from './queries'
import type { BundleWriteResult, PipelineGet } from './types'

export const SAVE_DEBOUNCE_MS = 800

// How many states the undo history keeps.
const UNDO_LIMIT = 200

const CHANGED_ELSEWHERE = 'This pipeline was changed elsewhere; your version was saved over it.'
const CHANGED_ELSEWHERE_NO_NODES = 'This pipeline was changed elsewhere. Your version has no nodes and is not saved.'
const DELETED_ELSEWHERE = 'This pipeline was deleted elsewhere. Saving will create it again.'

// How many saves in a row a change elsewhere may refuse (412) before the
// editor stops and asks for a retry.
const MAX_CONFLICTS = 3

// Why a save was not sent: the console gave no object revision for the
// stored pipeline, and a save never goes without a precondition. A copy
// over a pipeline of the same name says the same.
export const UNKNOWN_REVISION = 'The console did not say which version of the pipeline is stored, so nothing was saved.'

export type SaveState =
  | { kind: 'idle' }
  | { kind: 'pending' }
  | { kind: 'saving' }
  // The document has no nodes and differs from the stored one: the CRD
  // requires a node, so nothing is sent until one exists.
  | { kind: 'empty' }
  | { kind: 'applied'; revision: number }
  // The operator judged the pipeline invalid; node is the node its message
  // names (`node "id"`), if any.
  | { kind: 'invalid'; message: string; node?: string }
  // An HTTP error, a timeout, or a write the applier did not apply.
  | { kind: 'error'; message: string }
  // MAX_CONFLICTS saves in a row were refused because the pipeline was
  // changed elsewhere each time; a retry starts over.
  | { kind: 'conflict'; message: string }

export type HistoryMode = 'push' | 'merge' | 'skip'

export type EditorStatus = 'loading' | 'missing' | 'error' | 'ready'

export interface EditorSnapshot {
  status: EditorStatus
  error?: unknown
  doc: Doc | undefined
  canUndo: boolean
  canRedo: boolean
  save: SaveState
  // A change not yet acknowledged by the server.
  dirty: boolean
  // Opened as new (create), but a pipeline of that name was stored and
  // was opened instead.
  existed: boolean
  // The pipeline is in the Bundle as far as this session knows: it was
  // read, or a write of it landed (applied or not, or a timeout that
  // carried a revision).
  exists: boolean
}

interface EditorDeps {
  // The pipeline this editor reads and writes.
  target: { project: string; env: string; name: string }
  load(): Promise<PipelineGet>
  // put writes object only if the stored one still has the object
  // revision given, or, with null, only if none is stored.
  put(object: Doc, precondition: string | null): Promise<BundleWriteResult>
  // The stored pipeline was changed or deleted elsewhere while this
  // session had unsaved edits; message says which, and what happens.
  changedElsewhere(message: string): void
  // A left editor's last changes are lost: its final save failed, or its
  // document has no nodes and could not be sent.
  notSaved(): void
}

// nodeOf is the node a validity message names: `node "b": …` gives b.
export function nodeOf(message: string): string | undefined {
  return /node "([^"]+)"/.exec(message)?.[1]
}

function verdict(valid: boolean | null, message: string, revision: number): SaveState {
  if (valid === false) {
    const node = nodeOf(message)
    return node === undefined ? { kind: 'invalid', message } : { kind: 'invalid', message, node }
  }
  return { kind: 'applied', revision }
}

function hasNodes(d: Doc | undefined): boolean {
  return (d?.spec.nodes?.length ?? 0) > 0
}

function hasLayout(d: Doc): boolean {
  return d.metadata.annotations?.[LAYOUT_KEY] !== undefined
}

// putBody is the object a save sends: the document without status, its
// metadata only name, labels and annotations; with removeLayout, the
// annotation that makes the server drop a stored layout.
export function putBody(d: Doc, removeLayout: boolean): Doc {
  const { metadata, status: _status, ...rest } = d as Doc & { status?: unknown }
  void _status
  const md: Doc['metadata'] = { name: metadata.name }
  if (metadata.labels) md.labels = metadata.labels
  let annotations = metadata.annotations
  if (removeLayout && annotations?.[LAYOUT_KEY] === undefined) annotations = { ...annotations, [LAYOUT_KEY]: LAYOUT_REMOVE }
  if (annotations) md.annotations = annotations
  return { ...rest, metadata: md }
}

function errorMessage(e: unknown): string {
  return e instanceof Error ? e.message : String(e)
}

// revisionOf is the Bundle revision an error answer carries (a 504 of a
// write that stays).
function revisionOf(e: unknown): number | undefined {
  const b = e instanceof ApiError ? e.body : undefined
  const r = b && typeof b === 'object' ? (b as { revision?: unknown }).revision : undefined
  return typeof r === 'number' ? r : undefined
}

// objectRevisionIn is the object revision an answer (a read, a write's
// answer, or an error's body) carries, if any.
function objectRevisionIn(v: unknown): string | undefined {
  const r = v && typeof v === 'object' ? (v as { objectRevision?: unknown }).objectRevision : undefined
  return typeof r === 'string' && r !== '' ? r : undefined
}

function failed(e: unknown): SaveState {
  return { kind: 'error', message: errorMessage(e) }
}

// Editor holds the state of one open pipeline. It is a store for
// useSyncExternalStore; the hook below wires it to React, the API and the
// event stream.
export class Editor {
  private snap: EditorSnapshot
  private listeners = new Set<() => void>()

  private status: EditorStatus
  private error: unknown
  private doc: Doc | undefined
  // The document the server last acknowledged (or gave).
  private acked: Doc | undefined
  // Whether a document the server may hold has a layout: then a document
  // without one sends LAYOUT_REMOVE, as a write without the annotation
  // keeps the stored layout.
  private layoutStored = false
  // Whether the pipeline exists in the Bundle as far as this session
  // knows.
  private exists = false
  private result: SaveState = { kind: 'idle' }
  private readonly history = createHistory<Doc>(UNDO_LIMIT)
  // When the last change of a merge burst was made.
  private mergeAt: number | undefined

  private timer: ReturnType<typeof setTimeout> | undefined
  private inflight: Promise<void> | undefined
  // A save was asked for while one was in flight.
  private again = false
  // The newest document sent, kept after its answer: a save whose answer
  // was lost may have landed, and a read that finds it stored is its
  // acknowledgement.
  private sent: Doc | undefined
  private loadStarted = false
  private fetching = false
  // The newest Bundle revision this session knows of: the one it read, or
  // its own saves got. Undefined until one is known.
  private known: number | undefined
  // The newest revision heard while a read or a save was in flight,
  // compared once it answers.
  private heard: number | undefined
  // The toast about a change elsewhere shown for the unsaved edits, if
  // any; another message (deleted after changed) is still shown.
  private told: string | undefined
  // Unmounted: the editor still finishes its saves to its own pipeline,
  // but tells no one and reads nothing again; the one toast it may show
  // is that its final save failed (once).
  private disposed = false
  private toldNotSaved = false
  private existed = false
  // Discarded (the pipeline is being deleted): nothing is written again,
  // not by the debounce, a flush, a retry or unmount, and nothing is read
  // again.
  private discarded = false
  // A read answered while discarded was ignored: resume reads again.
  private readOnResume = false
  // Bumped on every local change and every acknowledged save: a read that
  // started before either is not judged against the present.
  private changes = 0
  // The newest revision this editor's own acknowledged saves got: no read
  // older than it is adopted.
  private ownRevision = 0
  // The last save answered that the applier did not apply it: a read that
  // finds the document stored does not hide that.
  private notApplied = false
  // The object revision of the stored pipeline as this session last
  // adopted it from a read or had it acknowledged by a save; saves send it
  // in If-Match. Null when nothing is stored under the name as far as this
  // session knows: a save then sends If-None-Match: *. The editor never
  // computes one itself.
  private rev: string | null = null
  // A save ended without an acknowledged revision (its answer was lost, or
  // an answer carried none): rev may be out of date, and the next save
  // reads first. A save still unsure after that read is not sent: no save
  // goes without a precondition.
  private unsure = false

  constructor(
    private readonly name: string,
    private readonly create: boolean,
    private readonly deps: EditorDeps,
  ) {
    this.status = 'loading'
    this.snap = this.compute()
  }

  // --- store ---

  subscribe = (l: () => void) => {
    this.listeners.add(l)
    return () => {
      this.listeners.delete(l)
    }
  }

  getSnapshot = () => this.snap

  get target() {
    return this.deps.target
  }

  // objectRevision is the revision a delete of the open pipeline is made
  // conditional on: undefined when none is known (nothing stored, or a
  // save's answer was lost).
  objectRevision(): string | undefined {
    return this.unsure || this.rev === null ? undefined : this.rev
  }

  // The toast of a save refused because the pipeline changed elsewhere.
  private get replaced(): string {
    return `${this.name} was changed elsewhere; your version replaced it`
  }

  private get dirty(): boolean {
    return this.status === 'ready' && !!this.doc && !!this.acked && !sameDoc(this.doc, this.acked)
  }

  private compute(): EditorSnapshot {
    const dirty = this.dirty
    let save: SaveState
    if (this.inflight) save = { kind: 'saving' }
    else if (this.timer !== undefined || this.again) save = { kind: 'pending' }
    else if (dirty && !hasNodes(this.doc)) save = { kind: 'empty' }
    else save = this.result
    return {
      status: this.status,
      ...(this.error !== undefined ? { error: this.error } : {}),
      doc: this.doc,
      canUndo: this.history.canUndo,
      canRedo: this.history.canRedo,
      save,
      dirty,
      existed: this.existed,
      exists: this.exists,
    }
  }

  private emit() {
    this.snap = this.compute()
    if (this.disposed) return
    for (const l of this.listeners) l()
  }

  // --- lifetime ---

  // mount reads the pipeline the first time it is called.
  mount() {
    this.disposed = false
    if (this.loadStarted) return
    this.loadStarted = true
    this.load()
  }

  // unmount sends a document not yet saved at once, to this editor's own
  // pipeline; from then on the editor tells no one. Unsaved edits of a
  // stored pipeline that cannot be sent (no nodes) are lost: said once.
  unmount() {
    if (this.needsSave()) this.kick()
    else if (!this.discarded && this.exists && this.dirty && !hasNodes(this.doc) && !this.toldNotSaved) {
      this.toldNotSaved = true
      this.deps.notSaved()
    }
    this.disposed = true
  }

  // forgetUnsaved: the person chose to leave the unsaved changes (they
  // were told in a dialog), so no toast follows when the editor leaves.
  forgetUnsaved() {
    this.toldNotSaved = true
  }

  // load reads the pipeline: at the start, and again after it was missing.
  private load() {
    this.fetching = true
    this.deps
      .load()
      .then(
        (g) => {
          if (this.create && !this.exists) this.existed = true
          this.adopt(g)
          this.history.clear()
        },
        (e: unknown) => {
          if (e instanceof ApiError && e.status === 404) this.noneStored()
          if (e instanceof ApiError && e.status === 404 && this.create && !this.exists) {
            // A new pipeline: nothing is stored under the name yet.
            this.doc = this.acked = emptyDoc(this.name)
            this.status = 'ready'
            this.error = undefined
          } else if (e instanceof ApiError && e.status === 404) this.status = 'missing'
          else {
            this.status = 'error'
            this.error = e
          }
        },
      )
      .finally(() => {
        this.fetching = false
        this.checkHeard()
        this.emit()
      })
  }

  // takeRevision takes the object revision of a read or a write's answer;
  // one that carries none leaves the editor unsure.
  private takeRevision(v: unknown) {
    const r = objectRevisionIn(v)
    if (r === undefined) this.unsure = true
    else {
      this.rev = r
      this.unsure = false
    }
  }

  // noneStored: a read found no pipeline stored under the name.
  private noneStored() {
    this.rev = null
    this.unsure = false
  }


  // adopt takes the pipeline as read.
  private adopt(g: PipelineGet) {
    this.takeRevision(g)
    this.doc = this.acked = g.object
    this.told = undefined
    this.layoutStored = hasLayout(g.object)
    this.exists = true
    this.status = 'ready'
    this.error = undefined
    this.known = Math.max(this.known ?? 0, g.revision)
    this.result = g.valid === false ? verdict(false, g.message, g.revision) : { kind: 'idle' }
  }

  // --- edits ---

  change(next: Doc | ((d: Doc) => Doc), o?: { history?: HistoryMode }) {
    const cur = this.doc
    if (this.status !== 'ready' || !cur) return
    const n = typeof next === 'function' ? next(cur) : next
    if (n === cur || sameDoc(n, cur)) return
    const mode = o?.history ?? 'push'
    const now = Date.now()
    if (mode === 'merge') {
      if (this.mergeAt === undefined || now - this.mergeAt >= SAVE_DEBOUNCE_MS) this.history.push(cur)
      this.mergeAt = now
    } else {
      if (mode === 'push') this.history.push(cur)
      this.mergeAt = undefined
    }
    this.doc = n
    this.changes++
    this.schedule()
  }

  undo() {
    if (this.status !== 'ready' || !this.doc) return
    const prev = this.history.undo(this.doc)
    if (!prev) return
    this.doc = prev
    this.changes++
    this.mergeAt = undefined
    this.schedule()
  }

  redo() {
    if (this.status !== 'ready' || !this.doc) return
    const next = this.history.redo(this.doc)
    if (!next) return
    this.doc = next
    this.changes++
    this.mergeAt = undefined
    this.schedule()
  }

  // --- saves ---

  private needsSave(): boolean {
    return !this.discarded && this.dirty && hasNodes(this.doc)
  }

  private clearTimer() {
    clearTimeout(this.timer)
    this.timer = undefined
  }

  // schedule starts the debounce after a change; a document without nodes,
  // or one the server already holds, waits for nothing.
  private schedule() {
    this.clearTimer()
    if (!this.dirty && (this.result.kind === 'error' || this.result.kind === 'conflict')) this.result = { kind: 'idle' }
    if (this.needsSave()) {
      this.timer = setTimeout(() => {
        this.timer = undefined
        this.kick()
      }, SAVE_DEBOUNCE_MS)
    }
    this.emit()
  }

  // kick saves now, or right after the save in flight.
  private kick() {
    this.clearTimer()
    if (this.inflight) this.again = true
    else if (this.needsSave()) void this.send()
    this.emit()
  }

  // send saves the newest document: it reads first when unsure what is
  // stored, and on a refusal because the pipeline changed elsewhere reads
  // and sends the newest document again, at most MAX_CONFLICTS times. One
  // send is in flight at a time, reads and retries included; nothing more
  // is read or sent once the editor is discarded, nor after a refusal once
  // it has left.
  private send(): Promise<void> {
    const p = (async () => {
      try {
        if (this.unsure && !(await this.settle())) return
        for (let conflicts = 0; this.needsSave(); ) {
          const refused = await this.attempt()
          if (!refused) return
          if (++conflicts >= MAX_CONFLICTS) {
            this.stop({ kind: 'conflict', message: `${this.name} keeps changing elsewhere` })
            return
          }
          if (this.disposed || this.discarded) {
            this.stop(failed(refused))
            return
          }
          let g: PipelineGet | undefined
          try {
            g = await this.deps.load()
          } catch (e) {
            if (!(e instanceof ApiError && e.status === 404)) {
              this.result = failed(e)
              this.lost()
              return
            }
          }
          if (this.disposed || this.discarded) {
            this.stop(failed(refused))
            return
          }
          this.judge(g, true)
          this.emit()
        }
      } finally {
        this.inflight = undefined
        // Revisions heard while in flight are judged against this save's
        // own before anything else is sent.
        this.checkHeard()
        // A document still to be saved goes now: one asked for during the
        // flight, or one the edits made then left waiting with no timer
        // (an undo back to the document acknowledged before). Not after an
        // error or a conflict: that waits for a retry or the next change.
        if (this.again || (this.timer === undefined && this.result.kind !== 'error' && this.result.kind !== 'conflict' && this.needsSave())) {
          this.again = false
          this.kick()
        }
        this.emit()
      }
    })()
    this.inflight = p
    this.emit()
    return p
  }

  // attempt sends the newest document once. It resolves to the refusal
  // when the pipeline changed elsewhere (412) and the save may go again;
  // to undefined when the save is over, acknowledged or not.
  private async attempt(): Promise<ApiError | undefined> {
    const d = this.doc!
    const removeLayout = this.layoutStored && !hasLayout(d)
    // A write that fails may still have landed.
    if (hasLayout(d)) this.layoutStored = true
    if (this.unsure) {
      // Every send reads first when unsure: still unsure, the read gave no
      // revision, and nothing is written blind.
      this.stop({ kind: 'error', message: UNKNOWN_REVISION })
      return undefined
    }
    this.sent = d
    this.notApplied = false
    try {
      const res = await this.deps.put(putBody(d, removeLayout), this.rev)
      // The revision is the written object's, acknowledged or not applied.
      this.takeRevision(res)
      this.known = Math.max(this.known ?? 0, res.revision)
      this.exists = true
      if (!res.applied) {
        this.notApplied = true
        this.result = { kind: 'error', message: res.message || 'The applier did not apply the pipeline.' }
        this.lost()
      } else {
        this.acked = d
        this.changes++
        this.ownRevision = Math.max(this.ownRevision, res.revision)
        this.told = undefined
        this.layoutStored = hasLayout(d)
        this.result = verdict(res.valid, res.validMessage, res.revision)
      }
    } catch (e) {
      if (e instanceof ApiError && e.status === 412) {
        if (!(this.create && !this.exists)) return e
        // A new pipeline whose name another has taken: nothing is written
        // over it, nor tried again.
        this.stop({ kind: 'error', message: `A pipeline named ${this.name} already exists` })
        return undefined
      }
      const rev = revisionOf(e)
      if (rev !== undefined) {
        this.known = Math.max(this.known ?? 0, rev)
        this.exists = true
      }
      // A write that stays but was not reported on in time carries the
      // object revision it got; a refusal wrote nothing; anything else may
      // have landed, or not.
      const objRev = objectRevisionIn(e instanceof ApiError ? e.body : undefined)
      if (objRev !== undefined) this.takeRevision({ objectRevision: objRev })
      else if (!refusal(e)) this.unsure = true
      this.result = failed(e)
      this.lost()
    }
    return undefined
  }

  // stop ends a save that a refusal leaves nothing more to try for: no
  // newer document asked for meanwhile goes after it (it would be refused
  // too); a retry or the next change starts over.
  private stop(result: SaveState) {
    this.again = false
    this.result = result
    this.lost()
  }

  // settle reads the stored pipeline before a save when the last one
  // ended without an acknowledged revision. It resolves false when the
  // read failed: the save stops with its error.
  private async settle(): Promise<boolean> {
    let g: PipelineGet | undefined
    try {
      g = await this.deps.load()
    } catch (e) {
      if (!(e instanceof ApiError && e.status === 404)) {
        this.result = failed(e)
        this.lost()
        return false
      }
    }
    this.judge(g, false)
    return true
  }

  // judge takes the stored pipeline g, read before a save is sent (after a
  // refusal when conflict, else because the editor was unsure); undefined
  // when none is stored. The local document or the one last sent found
  // stored is acknowledged, its revision adopted silently. Another
  // document's revision is adopted, so that the save goes over it, and
  // that is said once; not when it is the document acknowledged before and
  // the read is not after a refusal (a lost save did not land). A new
  // pipeline whose name another has taken finds a document not its own:
  // nothing of its own is stored, its save asks that nothing is (If-None-
  // Match: *), and is refused.
  private judge(g: PipelineGet | undefined, conflict: boolean) {
    if (!g) {
      if (this.exists) {
        this.exists = false
        this.layoutStored = false
        this.tell(DELETED_ELSEWHERE)
      }
      this.noneStored()
      return
    }
    this.known = Math.max(this.known ?? 0, g.revision)
    if (hasLayout(g.object)) this.layoutStored = true
    const cur = this.doc
    if (cur && sameDoc(g.object, cur)) this.ackStored(g, cur)
    else if (this.sent && sameDoc(g.object, this.sent)) this.ackStored(g, this.sent)
    else if (this.create && !this.exists) this.noneStored()
    else {
      this.takeRevision(g)
      this.exists = true
      if (conflict || !this.acked || !sameDoc(g.object, this.acked)) this.tellReplaced()
    }
  }

  // tellReplaced says that the save goes over a change made elsewhere,
  // unless a read while editing already said so.
  private tellReplaced() {
    if (this.told !== CHANGED_ELSEWHERE) this.tell(this.replaced)
  }

  // lost is called when a save failed: a left editor says once that its
  // changes were not saved, unless a newer document is still to be sent.
  private lost() {
    if (!this.disposed || this.toldNotSaved || this.again) return
    this.toldNotSaved = true
    this.deps.notSaved()
  }

  // flush saves now and waits for the answer. It resolves true when the
  // server has acknowledged the current document (or there was nothing to
  // save), false when it is still unsaved: the save failed, or the
  // document has no nodes and cannot be sent.
  async flush(): Promise<boolean> {
    this.clearTimer()
    this.emit()
    while (this.inflight) await this.inflight
    if (this.needsSave()) await this.send()
    return !this.dirty
  }

  retry() {
    this.kick()
  }

  // discard drops every save not yet sent, and the editor writes the
  // pipeline never again; it resolves once the save in flight, if any,
  // has answered, so that a delete sent then is not overtaken by it.
  async discard(): Promise<void> {
    this.discarded = true
    this.again = false
    this.clearTimer()
    this.emit()
    while (this.inflight) await this.inflight
  }

  // resume undoes discard (the delete was refused, the pipeline stays):
  // the editor saves again, starting with any edit not yet saved. With
  // read (the delete was refused because the pipeline changed elsewhere),
  // it reads the pipeline again.
  resume(o?: { read?: boolean }) {
    if (!this.discarded) return
    this.discarded = false
    if (o?.read) this.readOnResume = true
    this.schedule()
    // A change elsewhere heard meanwhile is looked at now.
    if (this.readOnResume) {
      this.readOnResume = false
      if (!this.fetching && this.status === 'ready') this.reload()
    }
    this.checkHeard()
  }

  // --- changes elsewhere ---

  // revision is a Bundle revision heard from the environment's events.
  revision(r: number) {
    if (this.disposed) return
    if (this.discarded || this.fetching || this.inflight) {
      this.heard = Math.max(this.heard ?? 0, r)
      return
    }
    if (this.status === 'missing') {
      // The first revision heard after a 404 is where it starts; a later
      // one may have made the pipeline (again).
      if (this.known !== undefined && r > this.known) {
        this.known = r
        this.load()
      } else this.known = Math.max(this.known ?? 0, r)
      return
    }
    if (this.status !== 'ready') return
    if (this.known === undefined) {
      // A new pipeline: the first revision heard is where it starts.
      this.known = r
      return
    }
    if (r <= this.known) return
    this.known = r
    this.reload()
  }

  // tell shows a toast about a change elsewhere, each message once until
  // the local document is saved.
  private tell(message: string) {
    if (this.told === message || this.disposed) return
    this.told = message
    this.deps.changedElsewhere(message)
  }

  // ackStored takes d, found stored by a read, as acknowledged, with the
  // read's revision. A result saying the applier did not apply it, or
  // that it is not valid, stays.
  private ackStored(g: PipelineGet, d: Doc) {
    this.takeRevision(g)
    this.acked = d
    this.changes++
    this.told = undefined
    this.layoutStored = hasLayout(g.object)
    this.exists = true
    if (g.valid === false) this.result = verdict(false, g.message, g.revision)
    else if (!this.notApplied && this.result.kind !== 'invalid') this.result = { kind: 'idle' }
    if (!this.dirty) this.clearTimer()
    else if (this.timer === undefined && !this.inflight && this.needsSave()) this.kick()
  }

  private checkHeard() {
    if (this.heard === undefined) return
    const r = this.heard
    this.heard = undefined
    this.revision(r)
  }

  // reload reads the pipeline again after a newer revision. With no
  // unsaved edits the read replaces the document. Unsaved edits are never
  // replaced: the stored pipeline is the local document or the one last
  // sent (a save whose answer was lost landed): acknowledged, nothing to
  // say; another than the one acknowledged: changed elsewhere, said once;
  // the same: the revision was another object's, nothing to say. Whatever
  // stored document a read is judged against, its object revision is the
  // one the next save is conditional on. A failed
  // read changes nothing. A read that started before a local change or an
  // acknowledged save is never adopted nor taken for a deletion: clean and
  // older than a revision known, it is dropped; otherwise the pipeline is
  // read once more. A read answered while discarded is ignored.
  private reload() {
    this.fetching = true
    const startDoc = this.doc
    const startChanges = this.changes
    const stale = () => this.doc !== startDoc || this.changes !== startChanges
    let again = false
    this.deps
      .load()
      .then(
        (g) => {
          if (this.disposed) return
          if (this.discarded) {
            this.readOnResume = true
            return
          }
          if (stale()) {
            if (this.dirty || g.revision >= (this.known ?? 0)) again = true
            this.known = Math.max(this.known ?? 0, g.revision)
            return
          }
          this.known = Math.max(this.known ?? 0, g.revision)
          if (g.revision < this.ownRevision) return
          const cur = this.doc
          if (!this.dirty || !cur || !this.acked) {
            const changed = !cur || !sameDoc(g.object, cur)
            this.adopt(g)
            if (changed) this.history.clear()
            return
          }
          if (hasLayout(g.object)) this.layoutStored = true
          if (sameDoc(g.object, cur)) this.ackStored(g, cur)
          else if (this.sent && sameDoc(g.object, this.sent)) this.ackStored(g, this.sent)
          else if (this.create && !this.exists) {
            // Another took the name of this new pipeline: not its own, so
            // its save asks that nothing is stored, and is refused.
            this.noneStored()
          } else {
            // The next save goes over what was read.
            this.takeRevision(g)
            if (!sameDoc(g.object, this.acked) && this.told !== this.replaced) this.tell(hasNodes(cur) ? CHANGED_ELSEWHERE : CHANGED_ELSEWHERE_NO_NODES)
          }
        },
        (e: unknown) => {
          if (this.disposed || !(e instanceof ApiError) || e.status !== 404) return
          if (this.discarded) {
            this.readOnResume = true
            return
          }
          if (stale()) {
            again = true
            return
          }
          this.noneStored()
          if (this.dirty) {
            // Removed elsewhere under unsaved edits: they stay, and their
            // save makes the pipeline again. Not stored yet: nothing to say.
            if (this.exists) {
              this.exists = false
              this.layoutStored = false
              this.tell(DELETED_ELSEWHERE)
            }
          } else if (this.exists) {
            // Removed elsewhere: say so, unless this session has not yet
            // created it.
            this.status = 'missing'
            this.doc = this.acked = undefined
          }
        },
      )
      .finally(() => {
        this.fetching = false
        if (again && !this.disposed && !this.discarded) this.reload()
        else this.checkHeard()
        this.emit()
      })
  }
}

export interface PipelineEditor extends EditorSnapshot {
  change(next: Doc | ((d: Doc) => Doc), o?: { history?: HistoryMode }): void
  undo(): void
  redo(): void
  flush(): Promise<boolean>
  retry(): void
  discard(): Promise<void>
  resume(o?: { read?: boolean }): void
  forgetUnsaved(): void
  objectRevision(): string | undefined
}

// usePipelineEditor opens pipeline name of environment env of project for
// editing; with create, as a new pipeline that its first save (with a
// node) creates.
export function usePipelineEditor(project: string, env: string, name: string, opts?: { create?: boolean }): PipelineEditor {
  const client = useQueryClient()
  const { toast } = useToast()
  const put = usePutPipeline()
  useProjectEvents(project)
  const create = !!opts?.create

  // What does not depend on the pipeline, current at each render.
  const shared = useRef({ client, mutate: put.mutateAsync, toast })
  shared.current = { client, mutate: put.mutateAsync, toast }

  // A new editor per pipeline, its target fixed in its own functions: an
  // editor left on a route change finishes its saves to its own pipeline.
  const ed = useMemo(() => {
    const target = { project, env, name }
    return new Editor(name, create, {
      target,
      load: () => shared.current.client.fetchQuery({ ...pipelineQuery(target.project, target.env, target.name), staleTime: 0 }),
      put: (object, precondition) => shared.current.mutate({ ...target, object, precondition }),
      changedElsewhere: (message) => shared.current.toast({ title: message }),
      notSaved: () => shared.current.toast({ title: `Pipeline "${target.name}" in ${target.env}: the last changes were not saved.`, variant: 'destructive' }),
    })
  }, [project, env, name, create])

  useEffect(() => {
    ed.mount()
    const { project: p, env: e } = ed.target
    const off = onBundleRevision(p, e, (r) => ed.revision(r))
    return () => {
      off()
      ed.unmount()
    }
  }, [ed])

  const snap = useSyncExternalStore(ed.subscribe, ed.getSnapshot)

  useEffect(() => {
    if (!snap.dirty) return
    const ask = (e: BeforeUnloadEvent) => {
      e.preventDefault()
      // Older Safari and Chromium ask only when returnValue is set.
      e.returnValue = ''
    }
    window.addEventListener('beforeunload', ask)
    return () => window.removeEventListener('beforeunload', ask)
  }, [snap.dirty])

  return useMemo(
    () => ({
      ...snap,
      change: (next, o) => ed.change(next, o),
      undo: () => ed.undo(),
      redo: () => ed.redo(),
      flush: () => ed.flush(),
      retry: () => ed.retry(),
      discard: () => ed.discard(),
      resume: (o) => ed.resume(o),
      forgetUnsaved: () => ed.forgetUnsaved(),
      objectRevision: () => ed.objectRevision(),
    }),
    [snap, ed],
  )
}
