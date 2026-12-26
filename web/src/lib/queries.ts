// Query keys and the TanStack Query hooks of every read and write of the
// console API. Later code takes keys from `keys`, never writes them.
import {
  keepPreviousData,
  queryOptions,
  useInfiniteQuery,
  useMutation,
  useQueries,
  useQuery,
  useQueryClient,
  type Query,
  type QueryClient,
  type QueryKey,
  type UseQueryResult,
} from '@tanstack/react-query'
import { useEffect, useRef, useState } from 'react'
import { ApiError, request, requestText } from './api'
import { LAYOUT_KEY, LAYOUT_REMOVE } from './layout'
import { isFinal } from './phase'
import type { ConfigError } from './schema'
import type {
  BundleSpecView,
  BundleWriteResult,
  Credential,
  CredentialRef,
  CredentialSpec,
  CostAnswer,
  EnvView,
  GraphView,
  InstallAnswer,
  LogsPage,
  MachinePrice,
  MachinesAnswer,
  NodeClassList,
  PipelineGet,
  PipelineObject,
  PriceList,
  ProjectSummary,
  PushAnswer,
  QueryResult,
  QueueCostAnswer,
  QueueObject,
  Registry,
  RillDetail,
  RillSummary,
  RunDetail,
  RunsPage,
  RunStats,
  Sample,
  NotifierObject,
  NotifierTestAnswer,
  ScheduleObject,
  SchedulePreview,
  SamplesPage,
  SecretList,
  SpansBody,
  StartRunAnswer,
  StopRunAnswer,
} from './types'

// The phases the runs list filters by: those parseRunFilter accepts
// (runs.go); it answers 400 to any other, cascaded among them.
export const runFilterPhases = ['pending', 'running', 'succeeded', 'failed', 'cancelled'] as const
export type RunFilterPhase = (typeof runFilterPhases)[number]

// RunFilters narrow the runs list (GET /api/runs); each maps to the
// parameter of its name. phase and label may repeat.
export interface RunFilters {
  project?: string
  env?: string
  pipeline?: string
  phase?: RunFilterPhase[]
  startedBy?: string
  label?: string[]
  q?: string
  from?: string
  to?: string
  limit?: number
}

// RunStatsScope narrows GET /api/run-stats.
export interface RunStatsScope {
  project?: string
  from?: string
  to?: string
}

// keys are the query keys. An environment's runs (runsOf) prefix each of
// its runs' keys, so that one call reaches them all.
export const keys = {
  projects: () => ['projects'] as const,
  env: (project: string, env: string) => ['env', project, env] as const,
  runsLists: () => ['runs'] as const,
  runs: (filters: RunFilters) => ['runs', filters] as const,
  runsOf: (project: string, env: string) => ['run', project, env] as const,
  run: (project: string, env: string, run: string) => ['run', project, env, run] as const,
  runStatsAll: () => ['run-stats'] as const,
  runStats: (scope: RunStatsScope) => ['run-stats', scope] as const,
  pipeline: (project: string, env: string, name: string) => ['pipeline', project, env, name] as const,
  bundle: (project: string, env: string) => ['bundle', project, env] as const,
  schedulePreview: (cron: string, timeZone: string) => ['schedule-preview', cron, timeZone] as const,
  secrets: (project: string, env: string) => ['secrets', project, env] as const,
  nodeClasses: () => ['nodeclasses'] as const,
  credentials: () => ['credentials'] as const,
  registries: () => ['registries'] as const,
  graph: (project: string) => ['graph', project] as const,
  rills: () => ['rills'] as const,
  rill: (name: string, version: string) => ['rill', name, version] as const,
  // A node's reads under its run's key: log pages, its pod's log tail and
  // resource samples.
  historyLogs: (project: string, env: string, run: string, n: NodeRead) => ['run', project, env, run, 'logs', n] as const,
  logTail: (project: string, env: string, run: string, n: NodeRead) => ['run', project, env, run, 'tail', n] as const,
  samples: (project: string, env: string, run: string, n: NodeRead) => ['run', project, env, run, 'samples', n] as const,
  spans: (project: string, env: string, run: string) => ['run', project, env, run, 'spans'] as const,
  // Cost reads, under one prefix.
  cost: (r: CostRequest) => ['cost', 'series', r] as const,
  costQueues: (project: string, environment?: string) => ['cost', 'queues', project, environment ?? ''] as const,
  costMachines: (r: MachinesRequest) => ['cost', 'machines', r.sinceMs ?? 0, r.project ?? '', r.environment ?? ''] as const,
  priceList: () => ['pricelist'] as const,
}

// CostRequest is what GET /api/cost is asked: the grouping, the step,
// the filters, and the range as a length back from now (the API's to is
// then now). Its from is taken when it is sent, so that the key stays the
// same from one read to the next.
export interface CostRequest {
  groupBy: string
  step?: string
  // How far back from now the range starts, in milliseconds; none for
  // the API's default, the last 24 hours.
  sinceMs?: number
  project?: string
  environment?: string
}

// NodeRead names what a read of a node's log or samples covers: its
// attempt (1-based; undefined for the server's default, the newest) and
// its slot (a parallel node's replica, "0", "1", …; undefined otherwise).
export interface NodeRead {
  node: string
  attempt?: number
  slot?: string
}

// runsListOf reports whether a runs list query (keys.runs) may hold runs
// of environment env of project: its filters name that project and
// environment, or leave them open.
export function runsListOf(query: Query, project: string, env: string): boolean {
  const [head, f] = query.queryKey as [unknown, RunFilters | undefined]
  if (head !== keys.runsLists()[0]) return false
  return (!f?.project || f.project === project) && (!f?.env || f.env === env)
}

// runStatsOf reports whether a run stats query (keys.runStats) counts runs
// of project.
export function runStatsOf(query: Query, project: string): boolean {
  const [head, s] = query.queryKey as [unknown, RunStatsScope | undefined]
  return head === keys.runStatsAll()[0] && (!s?.project || s.project === project)
}

// A live run query is one of useRun({live: true}) whose run has not
// ended. The event stream refetches these, throttled, rather than
// invalidating them.
interface RunQueryMeta extends Record<string, unknown> {
  live?: boolean
}

// isRunQuery reports whether query is a run's own read (keys.run), not
// one of its node's reads (stream, logs, tail, samples), which share its
// key's prefix. A run's changes (an event, a start or a stop) reach the
// run, not what its nodes wrote: a held log stays as it is, and is not
// read again page by page.
export function isRunQuery(query: Query): boolean {
  return query.queryKey[0] === keys.runsOf('', '')[0] && query.queryKey.length === keys.run('', '', '').length
}

export function isLiveRunQuery(query: Query): boolean {
  return (query.meta as RunQueryMeta | undefined)?.live === true && !ended(query.state.data as RunDetail | undefined)
}

// seg encodes one path segment.
export const seg = encodeURIComponent

function envPath(project: string, env: string): string {
  return `api/envs/${seg(project)}/${seg(env)}`
}

// query builds a query string of the given parameters, leaving out empty
// ones; arrays repeat the parameter.
function query(params: Record<string, string | number | string[] | undefined>): string {
  const q = new URLSearchParams()
  for (const [k, v] of Object.entries(params)) {
    if (Array.isArray(v)) v.filter(Boolean).forEach((x) => q.append(k, x))
    else if (v !== undefined && v !== '') q.set(k, String(v))
  }
  const s = q.toString()
  return s ? `?${s}` : ''
}

// --- reads ---

export function useProjects() {
  return useQuery({
    queryKey: keys.projects(),
    queryFn: ({ signal }) => request<ProjectSummary[]>('GET', 'api/projects', undefined, { signal }),
  })
}

// useEnv reads an environment's view; it waits while project or env is
// not known.
export function useEnv(project: string | undefined, env: string | undefined) {
  return useQuery({
    queryKey: keys.env(project ?? '', env ?? ''),
    queryFn: ({ signal }) => request<EnvView>('GET', envPath(project!, env!), undefined, { signal }),
    enabled: !!project && !!env,
  })
}

// A list read again on a timer: refetchInterval in milliseconds; none by
// default.
export interface PollOptions {
  refetchInterval?: number
}

// useRuns reads the runs list a page at a time; fetchNextPage reads the
// page after the last (its cursor the API's next).
export function useRuns(filters: RunFilters, opts: PollOptions = {}) {
  return useInfiniteQuery({
    refetchInterval: opts.refetchInterval ?? false,
    queryKey: keys.runs(filters),
    queryFn: ({ pageParam, signal }) =>
      request<RunsPage>(
        'GET',
        'api/runs' +
          query({
            project: filters.project,
            env: filters.env,
            pipeline: filters.pipeline,
            phase: filters.phase,
            startedBy: filters.startedBy,
            label: filters.label,
            q: filters.q,
            from: filters.from,
            to: filters.to,
            limit: filters.limit,
            cursor: pageParam,
          }),
        undefined,
        { signal },
      ),
    initialPageParam: '',
    getNextPageParam: (last) => last.next || undefined,
  })
}

// How often a live run is read when no event says it changed.
const livePollMs = 3000

// useRun reads one run. With live it is read again every 3 s, and on the
// environment's events (by the event stream, at most once a second),
// until its phase is final.
export function useRun(project: string | undefined, env: string | undefined, run: string | undefined, opts: { live?: boolean } = {}) {
  const meta: RunQueryMeta = { live: !!opts.live }
  return useQuery({
    queryKey: keys.run(project ?? '', env ?? '', run ?? ''),
    queryFn: ({ signal }) => request<RunDetail>('GET', `${envPath(project!, env!)}/runs/${seg(run!)}`, undefined, { signal }),
    enabled: !!project && !!env && !!run,
    meta,
    refetchInterval: (query) => (opts.live && !ended(query.state.data) ? livePollMs : false),
  })
}

function ended(d: RunDetail | undefined): boolean {
  return d !== undefined && isFinal(d.phase)
}

export function useRunStats(scope: RunStatsScope, opts: PollOptions = {}) {
  return useQuery({
    refetchInterval: opts.refetchInterval ?? false,
    queryKey: keys.runStats(scope),
    queryFn: ({ signal }) =>
      request<RunStats>('GET', 'api/run-stats' + query({ project: scope.project, from: scope.from, to: scope.to }), undefined, {
        signal,
      }),
  })
}

// sinceNow is the time ms before now, as the API reads it; undefined for
// none.
function sinceNow(ms: number | undefined): string | undefined {
  return ms === undefined ? undefined : new Date(Date.now() - ms).toISOString()
}

// useCost reads GET /api/cost: the series, the unrecorded periods and the
// summary of the range up to now.
export function useCost(r: CostRequest, opts: PollOptions = {}) {
  return useQuery({
    refetchInterval: opts.refetchInterval ?? false,
    queryKey: keys.cost(r),
    // A change of range or filter keeps the last answer shown until the new one comes.
    placeholderData: keepPreviousData,
    queryFn: ({ signal }) =>
      request<CostAnswer>(
        'GET',
        'api/cost' + query({ from: sinceNow(r.sinceMs), step: r.step, groupBy: r.groupBy, project: r.project, environment: r.environment }),
        undefined,
        { signal },
      ),
  })
}

// useCostQueues reads the cost of a project's queues (of one environment
// when given): spent, the mean per run and the projection.
export function useCostQueues(project: string, environment?: string, opts: PollOptions = {}) {
  return useQuery({
    refetchInterval: opts.refetchInterval ?? false,
    queryKey: keys.costQueues(project, environment),
    placeholderData: keepPreviousData,
    queryFn: ({ signal }) => request<QueueCostAnswer>('GET', 'api/cost/queues' + query({ project, environment }), undefined, { signal }),
  })
}

// MachinesRequest is what GET /api/cost/machines is asked: the range up
// to now (the last 24 hours without sinceMs) and, to count only a
// project's pods (of one environment), the project and environment.
export interface MachinesRequest {
  sinceMs?: number
  project?: string
  environment?: string
}

// useCostMachines reads the machine groups seen in the range up to now,
// each with the price entry that priced it: the whole cluster's, or with
// a project the share of the project's pods.
export function useCostMachines(r: MachinesRequest = {}, opts: PollOptions = {}) {
  return useQuery({
    refetchInterval: opts.refetchInterval ?? false,
    queryKey: keys.costMachines(r),
    placeholderData: keepPreviousData,
    queryFn: ({ signal }) =>
      request<MachinesAnswer>('GET', 'api/cost/machines' + query({ from: sinceNow(r.sinceMs), project: r.project, environment: r.environment }), undefined, {
        signal,
      }),
  })
}

// usePriceList reads the cluster's price list and the revision a write
// must name.
export function usePriceList() {
  return useQuery({
    queryKey: keys.priceList(),
    queryFn: ({ signal }) => request<PriceList>('GET', 'api/pricelist', undefined, { signal }),
  })
}

// usePutPriceList writes the whole price list. revision is the one it was
// read at: sent as If-Match once the list exists ("" while it does not, to
// create it), so a write over someone else's change is refused with 412.
// The answer is the list as stored, with its new revision: it replaces
// the read, so the next write names that revision.
export function usePutPriceList() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: { currency: string; machines: MachinePrice[]; revision: string }) =>
      request<PriceList>('PUT', 'api/pricelist', { currency: v.currency, machines: v.machines }, { headers: v.revision ? { 'If-Match': `"${v.revision}"` } : undefined }),
    onSuccess: (answer) => client.setQueryData(keys.priceList(), answer),
  })
}

// pipelineQuery reads one Pipeline of the Bundle and the operator's
// verdict.
export function pipelineQuery(project: string | undefined, env: string | undefined, name: string | undefined) {
  return queryOptions({
    queryKey: keys.pipeline(project ?? '', env ?? '', name ?? ''),
    queryFn: ({ signal }) => request<PipelineGet>('GET', `${envPath(project!, env!)}/pipelines/${seg(name!)}`, undefined, { signal }),
    enabled: !!project && !!env && !!name,
  })
}

export function usePipeline(project: string | undefined, env: string | undefined, name: string | undefined) {
  return useQuery(pipelineQuery(project, env, name))
}

export function useSecrets(project: string | undefined, env: string | undefined) {
  return useQuery({
    queryKey: keys.secrets(project ?? '', env ?? ''),
    queryFn: ({ signal }) => request<SecretList>('GET', `${envPath(project!, env!)}/secrets`, undefined, { signal }),
    enabled: !!project && !!env,
  })
}

export function useNodeClasses() {
  return useQuery({
    queryKey: keys.nodeClasses(),
    queryFn: ({ signal }) => request<NodeClassList>('GET', 'api/nodeclasses', undefined, { signal }),
  })
}

// credentialsQuery reads the cluster's Credentials (GET /api/credentials)
// in full. useCredentials and useCredentialList share it: one key, one
// fetch, one answer, of which a CredentialRef is a part.
const credentialsQuery = queryOptions({
  queryKey: keys.credentials(),
  queryFn: ({ signal }) => request<Credential[]>('GET', 'api/credentials', undefined, { signal }),
})

// useCredentials reads the cluster's Credentials; a node's credential
// picker needs only their names and kinds.
export function useCredentials(): UseQueryResult<CredentialRef[]> {
  return useQuery(credentialsQuery)
}

// useCredentialList reads the cluster's Credentials in full, for the
// Credentials screen.
export function useCredentialList() {
  return useQuery(credentialsQuery)
}

// useRegistries reads the RillRegistries, sorted by name.
export function useRegistries() {
  return useQuery({
    queryKey: keys.registries(),
    queryFn: ({ signal }) => request<Registry[]>('GET', 'api/registries', undefined, { signal }),
  })
}

export function useGraph(project: string | undefined) {
  return useQuery({
    queryKey: keys.graph(project ?? ''),
    queryFn: ({ signal }) => request<GraphView>('GET', `api/projects/${seg(project!)}/graph`, undefined, { signal }),
    enabled: !!project,
  })
}

// useRills reads the installed rills, each with its versions (oldest
// first) and the ports of each version.
export function useRills() {
  return useQuery({
    queryKey: keys.rills(),
    queryFn: ({ signal }) => request<RillSummary[]>('GET', 'api/rills', undefined, { signal }),
  })
}

// rillQuery reads one installed version of a rill. An installed version
// does not change, so it stays fresh for a minute.
export function rillQuery(name: string, version: string) {
  return queryOptions({
    queryKey: keys.rill(name, version),
    queryFn: ({ signal }) => request<RillDetail>('GET', `api/rills/${seg(name)}/${seg(version)}`, undefined, { signal }),
    enabled: !!name && !!version,
    staleTime: 60_000,
  })
}

// parseRillRef splits a node's rill reference, <name>@<version>; null
// when it is not one.
export function parseRillRef(ref: string): { name: string; version: string } | null {
  const at = ref.indexOf('@')
  if (at <= 0 || at === ref.length - 1) return null
  return { name: ref.slice(0, at), version: ref.slice(at + 1) }
}

// useRillsOf reads the installed version of each distinct reference in
// refs (each by rillQuery), one query per reference; a reference that
// does not parse gets a query that never runs. The answer is in the order
// of the distinct refs.
export function useRillsOf(refs: string[]) {
  const distinct = [...new Set(refs)]
  const results = useQueries({
    queries: distinct.map((r) => {
      const p = parseRillRef(r)
      return rillQuery(p?.name ?? '', p?.version ?? '')
    }),
  })
  return distinct.map((ref, i) => ({ ref, query: results[i] }))
}

// nodeParams are the query parameters of a NodeRead; an attempt below 1
// is left out (attempts start at 1, and the API refuses 0).
function nodeParams(n: NodeRead) {
  return { node: n.node, attempt: n.attempt !== undefined && n.attempt >= 1 ? n.attempt : undefined, slot: n.slot }
}

// runPath is the API path of a run.
export function runPath(project: string, env: string, run: string): string {
  return `${envPath(project, env)}/runs/${seg(run)}`
}

// A page of a node's log read from the history.
export const logPageLines = 500

// useHistoryLogs reads a node's log from the run history a page at a
// time, in order of line: the first page from the log's start, each next
// page after the last line held (the API's next). Pages past maxLogPages
// are dropped from the front; fetchPreviousPage then reads back towards
// the start. With open (the node may still write) a next page is always
// offered; else only after a full page.
export const maxLogPages = 40

export function useHistoryLogs(project: string, env: string, run: string, n: NodeRead, opts: { enabled?: boolean; open?: boolean } = {}) {
  return useInfiniteQuery({
    queryKey: keys.historyLogs(project, env, run, n),
    queryFn: ({ pageParam, signal }) =>
      request<LogsPage>('GET', `${runPath(project, env, run)}/logs` + query({ ...nodeParams(n), after: pageParam, limit: logPageLines }), undefined, {
        signal,
      }),
    initialPageParam: 0,
    getNextPageParam: (last, _all, lastParam) => (last.lines.length >= logPageLines || opts.open ? Math.max(last.next, lastParam) : undefined),
    getPreviousPageParam: (first, _all, firstParam) =>
      firstParam > 0 && first.lines.length > 0 ? Math.max(0, first.lines[0].seq - 1 - logPageLines) : undefined,
    maxPages: maxLogPages,
    enabled: opts.enabled ?? true,
    // Read again only when asked (next page, a remount after an event).
    staleTime: Infinity,
    refetchOnWindowFocus: false,
  })
}

// How many lines a log tail asks for: the API's largest.
export const logTailLines = 500

// useLogTail reads the last lines of a node's log as text: from its pod
// while it has one, else from the history.
export function useLogTail(project: string, env: string, run: string, n: NodeRead, opts: { enabled?: boolean } = {}) {
  return useQuery({
    queryKey: keys.logTail(project, env, run, n),
    queryFn: ({ signal }) => requestText(`${runPath(project, env, run)}/logs` + query({ ...nodeParams(n), tail: logTailLines }), { signal }),
    enabled: opts.enabled ?? true,
    refetchOnWindowFocus: false,
  })
}

// The most samples one read takes: pages of the API's largest, at most
// maxSamplePages of them.
const samplePage = 1000
const maxSamplePages = 20

// useSamples reads a node's resource samples, every page (up to
// maxSamplePages), oldest first; with live it reads them again every 10 s.
export function useSamples(project: string, env: string, run: string, n: NodeRead, opts: { live?: boolean } = {}) {
  return useQuery({
    queryKey: keys.samples(project, env, run, n),
    queryFn: async ({ signal }) => {
      const out: Sample[] = []
      let after = 0
      for (let i = 0; i < maxSamplePages; i++) {
        const p = await request<SamplesPage>('GET', `${runPath(project, env, run)}/samples` + query({ ...nodeParams(n), after, limit: samplePage }), undefined, {
          signal,
        })
        out.push(...p.samples)
        if (p.samples.length < samplePage || p.next <= after) break
        after = p.next
      }
      return out
    },
    refetchInterval: opts.live ? 10_000 : false,
  })
}

// hasRunSpan reports whether a spans answer holds the run's own span:
// the operator writes it last, when the run has ended.
export function hasRunSpan(body: SpansBody | undefined): boolean {
  return !!body?.spans.some((s) => s.name === 'run')
}

// How often a run's spans are read again: while it is live, and after it
// ended until its run span is read (at most spansAfterEndReads times).
const spansLiveMs = 10_000
const spansAfterEndMs = 5_000
const spansAfterEndReads = 6

// useSpans reads a run's spans. While the run is live it reads them again
// every 10 s; after it ended, every 5 s, at most 6 times, until its answer
// holds the run span; then not again. spent says the 6 reads after the end
// are done (the trace will not be read again).
export function useSpans(project: string, env: string, run: string, opts: { live: boolean }): UseQueryResult<SpansBody> & { spent: boolean } {
  // For the run of key: the reads (answers and failures) its query had
  // made when it was first seen ended, at least 1 (the first read is not
  // a read again), and whether the reads after the end are done. Kept
  // with its key: the run may change under the hook.
  const ended = useRef<{ key: string; reads: number; spent: boolean } | undefined>(undefined)
  const key = keys.spans(project, env, run)
  const q = useQuery({
    queryKey: key,
    queryFn: ({ signal }) => request<SpansBody>('GET', `${runPath(project, env, run)}/spans`, undefined, { signal }),
    refetchOnWindowFocus: false,
    refetchInterval: (query) => {
      const id = JSON.stringify(query.queryKey)
      const reads = query.state.dataUpdateCount + query.state.errorUpdateCount
      if (ended.current?.key !== id) ended.current = undefined
      if (opts.live) {
        ended.current = undefined
        return spansLiveMs
      }
      if (hasRunSpan(query.state.data)) return false
      ended.current ??= { key: id, reads: Math.max(reads, 1), spent: false }
      ended.current.spent = reads - ended.current.reads >= spansAfterEndReads
      return ended.current.spent ? false : spansAfterEndMs
    },
  })
  // The query observer runs refetchInterval on each answer before it
  // tells the component; reading the update times here has the component
  // render again on every answer, the last one too (an answer equal to the
  // one before leaves data as it was).
  void q.dataUpdatedAt
  void q.errorUpdatedAt
  const spent = !opts.live && ended.current?.key === JSON.stringify(key) && ended.current.spent
  return Object.assign(q, { spent })
}

// --- writes ---

// invalidateEnvRuns marks stale everything that lists or shows the runs
// of environment env of project; not their nodes' reads (isRunQuery).
function invalidateEnvRuns(client: QueryClient, project: string, env: string) {
  void client.invalidateQueries({ predicate: (q) => runsListOf(q, project, env) || runStatsOf(q, project) })
  void client.invalidateQueries({ queryKey: keys.runsOf(project, env), predicate: isRunQuery })
}

function invalidate(client: QueryClient, ...ks: QueryKey[]) {
  for (const queryKey of ks) void client.invalidateQueries({ queryKey })
}

interface EnvRef {
  project: string
  env: string
}

// useStartRun starts a run. Its params may hold sensitive values, so the
// mutation leaves the mutation cache as soon as no component observes it.
export function useStartRun() {
  const client = useQueryClient()
  return useMutation({
    gcTime: 0,
    mutationFn: (v: EnvRef & { pipeline: string; params?: Record<string, unknown> }) =>
      request<StartRunAnswer>('POST', `${envPath(v.project, v.env)}/runs`, { pipeline: v.pipeline, params: v.params }),
    onSuccess: (_, v) => {
      invalidate(client, keys.env(v.project, v.env), keys.graph(v.project))
      invalidateEnvRuns(client, v.project, v.env)
    },
  })
}

export function useStopRun() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: EnvRef & { run: string }) =>
      request<StopRunAnswer>('POST', `${envPath(v.project, v.env)}/runs/${seg(v.run)}/stop`, {}),
    onSuccess: (_, v) => {
      invalidate(client, keys.env(v.project, v.env), keys.graph(v.project))
      invalidateEnvRuns(client, v.project, v.env)
    },
  })
}

export function useCreateProject() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: { name: string; environments: { name: string; nodeClass?: string }[] }) =>
      request<ProjectSummary>('POST', 'api/projects', v),
    onSuccess: () => invalidate(client, keys.projects()),
  })
}

export function useDeleteProject() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: { name: string }) => request<void>('DELETE', `api/projects/${seg(v.name)}`),
    onSuccess: (_, v) => invalidate(client, keys.projects(), keys.graph(v.name)),
  })
}

export function useAddEnvironment() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: { project: string; name: string; nodeClass?: string }) =>
      request<void>('POST', `api/projects/${seg(v.project)}/environments`, { name: v.name, nodeClass: v.nodeClass }),
    onSuccess: (_, v) => invalidate(client, keys.projects(), keys.graph(v.project)),
  })
}

export function useRemoveEnvironment() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: EnvRef) => request<void>('DELETE', `api/projects/${seg(v.project)}/environments/${seg(v.env)}`),
    onSuccess: (_, v) => invalidate(client, keys.projects(), keys.graph(v.project), keys.env(v.project, v.env)),
  })
}

// usePutSecret creates or replaces a Secret; data is never kept in the
// cache. The mutation (whose variables hold the values) leaves the
// mutation cache as soon as no component observes it.
export function usePutSecret() {
  const client = useQueryClient()
  return useMutation({
    gcTime: 0,
    mutationFn: (v: EnvRef & { name: string; data: Record<string, string> }) =>
      request<void>('PUT', `${envPath(v.project, v.env)}/secrets/${seg(v.name)}`, { data: v.data }),
    onSuccess: (_, v) => invalidate(client, keys.secrets(v.project, v.env)),
  })
}

export function useDeleteSecret() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: EnvRef & { name: string }) => request<void>('DELETE', `${envPath(v.project, v.env)}/secrets/${seg(v.name)}`),
    onSuccess: (_, v) => invalidate(client, keys.secrets(v.project, v.env)),
  })
}

// --- cluster settings: credentials, registries, rills, history ---

// usePutCredential creates or replaces a Credential: spec replaces every
// field it lists, so an edit sends them all.
export function usePutCredential() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: { name: string; spec: CredentialSpec }) => request<Credential>('PUT', `api/credentials/${seg(v.name)}`, v.spec),
    onSuccess: () => invalidate(client, keys.credentials()),
  })
}

// usePutCredentialMaterial writes a Credential's material, replacing what
// was written. values are never kept: the mutation leaves the mutation
// cache as soon as no component observes it.
export function usePutCredentialMaterial() {
  const client = useQueryClient()
  return useMutation({
    gcTime: 0,
    mutationFn: (v: { name: string; values: Record<string, string> }) =>
      request<void>('PUT', `api/credentials/${seg(v.name)}/material`, { values: v.values }),
    onSuccess: () => invalidate(client, keys.credentials()),
  })
}

// useDeleteCredential deletes a Credential and its material. One in use
// by live Runs is refused with a 409 whose body names them (runs).
export function useDeleteCredential() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: { name: string }) => request<void>('DELETE', `api/credentials/${seg(v.name)}`),
    onSuccess: () => invalidate(client, keys.credentials()),
  })
}

// usePutRegistry creates or replaces a RillRegistry; url and insecure
// cannot change, and repositories and hidden are replaced whole.
export function usePutRegistry() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: { name: string; url: string; repositories: string[]; hidden: string[]; insecure: boolean }) =>
      request<Registry>('PUT', `api/registries/${seg(v.name)}`, { url: v.url, repositories: v.repositories, hidden: v.hidden, insecure: v.insecure }),
    onSuccess: () => invalidate(client, keys.registries()),
  })
}

// usePutRegistryCredentials writes a registry's pull credentials (the
// text of a docker config.json). They are never kept: the mutation leaves
// the mutation cache as soon as no component observes it.
export function usePutRegistryCredentials() {
  const client = useQueryClient()
  return useMutation({
    gcTime: 0,
    mutationFn: (v: { name: string; dockerconfigjson: string }) =>
      request<void>('PUT', `api/registries/${seg(v.name)}/credentials`, { dockerconfigjson: v.dockerconfigjson }),
    onSuccess: () => invalidate(client, keys.registries()),
  })
}

// useDeleteRegistry deletes a RillRegistry and its pull secret. It
// resolves to {warning} when the pull secret was not Runnel's and was
// left in place (a 200), and to undefined otherwise (a 204).
export function useDeleteRegistry() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: { name: string }) => request<{ warning?: string } | undefined>('DELETE', `api/registries/${seg(v.name)}`),
    onSuccess: () => invalidate(client, keys.registries()),
  })
}

// useInstallRill installs a registry's repository at a tag (a scan
// candidate's); when it resolves, the version is installed.
export function useInstallRill() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: { registry: string; repository: string; tag: string }) =>
      request<InstallAnswer>('POST', 'api/rills/install', { registry: v.registry, repository: v.repository, tag: v.tag }),
    onSuccess: () => invalidate(client, keys.rills()),
  })
}

// useRemoveRillVersion removes one installed version of a rill (the last
// one removes the rill). One in use is refused with a 409 whose body
// names the Pipelines (users). The deleted version's detail is dropped,
// not read again: it is gone.
export function useRemoveRillVersion() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: { name: string; version: string }) => request<void>('DELETE', `api/rills/${seg(v.name)}/${seg(v.version)}`),
    onSuccess: (_, v) => {
      client.removeQueries({ queryKey: keys.rill(v.name, v.version) })
      invalidate(client, keys.rills())
    },
  })
}

// useHistoryQuery runs a SQL query over the run history. It is a
// mutation: it runs when asked, and its result is not cached by its SQL.
export function useHistoryQuery() {
  return useMutation({
    mutationFn: (v: { sql: string; signal?: AbortSignal }) =>
      request<QueryResult>('POST', 'api/history/query', { sql: v.sql }, { signal: v.signal }),
  })
}

export function usePushItems() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: EnvRef & { queue: string; items: { key?: string; data: unknown }[] }) =>
      request<PushAnswer>('POST', `${envPath(v.project, v.env)}/queues/${seg(v.queue)}/items`, { items: v.items }),
    onSuccess: (_, v) => invalidate(client, keys.env(v.project, v.env)),
  })
}

// Precondition of a Bundle object write: the object revision the stored
// object must still have (If-Match), or null when no object of that name
// may be stored (If-None-Match: *). Undefined writes unconditionally.
export type Precondition = string | null | undefined

function preconditionHeaders(p: Precondition): Record<string, string> | undefined {
  if (p === undefined) return undefined
  return p === null ? { 'If-None-Match': '*' } : { 'If-Match': `"${p}"` }
}

// usePutPipeline writes a whole Pipeline object into the Bundle and waits
// up to 10 s for the applier's outcome and the operator's verdict; with a
// precondition, only if it holds (else 412, nothing written). Its config
// may hold sensitive values, so the mutation leaves the mutation cache as
// soon as no component observes it. A write that answers puts the object,
// as the Bundle now holds it, into the pipeline's read.
export function usePutPipeline() {
  const client = useQueryClient()
  return useMutation({
    gcTime: 0,
    mutationFn: (v: EnvRef & { name: string; object: PipelineObject; precondition?: Precondition }) =>
      request<BundleWriteResult>('PUT', `${envPath(v.project, v.env)}/bundle/pipeline/${seg(v.name)}?wait=10`, v.object, { headers: preconditionHeaders(v.precondition) }),
    onSuccess: (res, v) => {
      client.setQueryData<PipelineGet>(keys.pipeline(v.project, v.env, v.name), (old) => ({
        object: storedForm(v.object),
        valid: res.valid,
        message: res.validMessage || res.message,
        revision: res.revision,
        appliedRevision: res.applied ? res.revision : (old?.appliedRevision ?? 0),
        ...(res.objectRevision ? { objectRevision: res.objectRevision } : {}),
      }))
      invalidate(client, keys.env(v.project, v.env), keys.graph(v.project))
    },
  })
}

// storedForm is a written Pipeline as the Bundle keeps it: a layout
// annotation of "{}" removes the stored layout and is not kept itself.
function storedForm(o: PipelineObject): PipelineObject {
  if (o.metadata.annotations?.[LAYOUT_KEY] !== LAYOUT_REMOVE) return o
  const annotations = { ...o.metadata.annotations }
  delete annotations[LAYOUT_KEY]
  const metadata = { ...o.metadata, annotations }
  if (Object.keys(annotations).length === 0) delete (metadata as { annotations?: unknown }).annotations
  return { ...o, metadata }
}

// useDeletePipeline removes a Pipeline from the Bundle and waits up to
// 60 s for the applier's outcome; with ifMatch, only if the stored object
// still has that object revision (else 412, nothing deleted).
export function useDeletePipeline() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: EnvRef & { name: string; ifMatch?: string }) =>
      request<BundleWriteResult>('DELETE', `${envPath(v.project, v.env)}/bundle/pipeline/${seg(v.name)}?wait=60`, undefined, {
        headers: preconditionHeaders(v.ifMatch),
      }),
    onSuccess: (_, v) =>
      invalidate(client, keys.env(v.project, v.env), keys.pipeline(v.project, v.env, v.name), keys.graph(v.project)),
  })
}

// How long useValidateConfig waits after the last change of a config
// before it asks the server.
export const VALIDATE_DEBOUNCE_MS = 500

export type { ConfigError }

// ConfigCheck is what useValidateConfig knows: the server's errors (at
// most 100; truncated when it dropped more), whether a check is waiting or
// in flight, and whether the last check could not be made (then errors is
// empty and nothing blocks a save).
export interface ConfigCheck {
  errors: ConfigError[]
  truncated: boolean
  pending: boolean
  failed: boolean
}

const unchecked: ConfigCheck = { errors: [], truncated: false, pending: false, failed: false }

interface ValidateAnswer {
  valid?: boolean
  errors?: unknown
  truncated?: unknown
}

// checkOf reads a validate answer: null when it is not well formed (no
// body, errors not an array, or invalid with no errors), else the
// well-formed errors in it.
function checkOf(res: ValidateAnswer | undefined): ConfigCheck | null {
  if (!res || typeof res !== 'object' || Array.isArray(res) || !Array.isArray(res.errors)) return null
  const errors = res.errors
    .filter((e): e is ConfigError => !!e && typeof e === 'object' && typeof e.path === 'string' && typeof e.message === 'string')
    .map((e) => ({ path: e.path, message: e.message }))
  if (res.valid === false && errors.length === 0) return null
  return { errors, truncated: res.truncated === true, pending: false, failed: false }
}

// useValidateConfig asks the server to check config against the config
// schema of rill (a node's rill, <name>@<version>), VALIDATE_DEBOUNCE_MS
// after the last change, and again only when the config changes. No
// request is made for an undefined rill or one without a version (the
// caller passes undefined for a rill with no config schema). An answer
// that is not well formed counts as a failed check. The config may hold
// sensitive values: it travels in the request body and is in no query
// key and nothing in the query cache; the mutation that carries it has no
// key and gcTime 0 and is reset when it settles, so it leaves the
// mutation cache. The hook itself holds the config (and its JSON text,
// to see changes) only while mounted. An answer to an older config is
// dropped; a newer change aborts the older request.
export function useValidateConfig(rill: string | undefined, config: unknown): ConfigCheck {
  const ref = rill ? parseRillRef(rill) : null
  const target = ref ? `api/rills/${seg(ref.name)}/${seg(ref.version)}/validate` : null
  // The config's text decides when it changed: an effect dependency, held
  // by this component while mounted, put nowhere else.
  const text = target ? (JSON.stringify(config) ?? 'null') : ''
  const latest = useRef(config)
  latest.current = config
  const seq = useRef(0)
  const [check, setCheck] = useState<ConfigCheck>(() => (target ? { ...unchecked, pending: true } : unchecked))
  const { mutateAsync, reset } = useMutation({
    gcTime: 0,
    mutationFn: (v: { target: string; config: unknown; signal: AbortSignal }) =>
      request<ValidateAnswer>('POST', v.target, { config: v.config }, { signal: v.signal }),
  })

  useEffect(() => {
    const mine = ++seq.current
    if (!target) {
      setCheck(unchecked)
      return
    }
    setCheck((c) => (c.pending ? c : { ...c, pending: true }))
    const ctrl = new AbortController()
    const timer = setTimeout(() => {
      mutateAsync({ target, config: latest.current, signal: ctrl.signal }).then(
        (res) => {
          if (seq.current !== mine) return
          setCheck(checkOf(res) ?? { ...unchecked, failed: true })
          reset()
        },
        () => {
          if (seq.current !== mine) return
          setCheck({ ...unchecked, failed: true })
          reset()
        },
      )
    }, VALIDATE_DEBOUNCE_MS)
    return () => {
      clearTimeout(timer)
      ctrl.abort()
    }
  }, [target, text, mutateAsync, reset])

  return check
}

// --- queues in the Bundle ---

// bundleQuery reads an environment's Bundle: its objects as written.
export function bundleQuery(project: string | undefined, env: string | undefined) {
  return queryOptions({
    queryKey: keys.bundle(project ?? '', env ?? ''),
    queryFn: ({ signal }) => request<BundleSpecView>('GET', `${envPath(project!, env!)}/bundle`, undefined, { signal }),
    enabled: !!project && !!env,
  })
}

export function useBundle(project: string | undefined, env: string | undefined) {
  return useQuery(bundleQuery(project, env))
}

// queueObjectOf is the Queue named name as the Bundle holds it; undefined
// when it holds none (a queue made outside the Bundle, or none at all).
export function queueObjectOf(bundle: BundleSpecView | undefined, name: string): QueueObject | undefined {
  return bundle?.objects.find((o): o is QueueObject => {
    if (!o || typeof o !== 'object') return false
    const { kind, metadata } = o as { kind?: unknown; metadata?: { name?: unknown } }
    return kind === 'Queue' && typeof metadata === 'object' && metadata !== null && metadata.name === name
  })
}

// invalidateBundled marks stale the environment's queues, schedules and
// notifiers (its view) and its Bundle.
function invalidateBundled(client: QueryClient, project: string, env: string) {
  invalidate(client, keys.env(project, env), keys.bundle(project, env))
}

// usePutQueue writes a whole Queue object into the Bundle and waits up to
// 10 s for the applier's outcome (valid is null for a Queue). Whatever
// the answer, even a timeout (the write stays), the environment's queues
// and Bundle are read again.
export function usePutQueue() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: EnvRef & { object: QueueObject }) =>
      request<BundleWriteResult>('PUT', `${envPath(v.project, v.env)}/bundle/queue/${seg(v.object.metadata.name)}?wait=10`, v.object),
    onSettled: (_res, _err, v) => invalidateBundled(client, v.project, v.env),
  })
}

// useDeleteQueue removes a Queue from the Bundle and waits up to 60 s for
// the applier's outcome; applied then says whether the prune succeeded.
export function useDeleteQueue() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: EnvRef & { name: string }) =>
      request<BundleWriteResult>('DELETE', `${envPath(v.project, v.env)}/bundle/queue/${seg(v.name)}?wait=60`),
    onSettled: (_res, _err, v) => invalidateBundled(client, v.project, v.env),
  })
}

// --- schedules in the Bundle ---

// scheduleObjectOf is the Schedule named name as the Bundle holds it;
// undefined when it holds none.
export function scheduleObjectOf(bundle: BundleSpecView | undefined, name: string): ScheduleObject | undefined {
  return bundle?.objects.find((o): o is ScheduleObject => {
    if (!o || typeof o !== 'object') return false
    const { kind, metadata } = o as { kind?: unknown; metadata?: { name?: unknown } }
    return kind === 'Schedule' && typeof metadata === 'object' && metadata !== null && metadata.name === name
  })
}

// scheduleRevisionOf is the object revision of the Schedule named name
// as the Bundle holds it; undefined when it holds none or gave none.
export function scheduleRevisionOf(bundle: BundleSpecView | undefined, name: string): string | undefined {
  const o = scheduleObjectOf(bundle, name)
  if (!bundle || !o) return undefined
  return bundle.objectRevisions?.[bundle.objects.indexOf(o)] || undefined
}

// usePutSchedule writes a whole Schedule object into the Bundle and waits
// up to 10 s for the applier's outcome; with a precondition, only if it
// holds (else 412, nothing written): an object revision for an edit, null
// for a new schedule (no object of its name may be stored). Its
// params may hold sensitive values, so the mutation leaves the mutation
// cache as soon as no component observes it. Whatever the answer, the
// environment's view and Bundle are read again.
export function usePutSchedule() {
  const client = useQueryClient()
  return useMutation({
    gcTime: 0,
    mutationFn: (v: EnvRef & { object: ScheduleObject; precondition?: Precondition }) =>
      request<BundleWriteResult>('PUT', `${envPath(v.project, v.env)}/bundle/schedule/${seg(v.object.metadata.name)}?wait=10`, v.object, {
        headers: preconditionHeaders(v.precondition),
      }),
    onSettled: (_res, _err, v) => invalidateBundled(client, v.project, v.env),
  })
}

// useDeleteSchedule removes a Schedule from the Bundle and waits up to
// 60 s for the applier's outcome. Its Runs are kept.
export function useDeleteSchedule() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: EnvRef & { name: string }) =>
      request<BundleWriteResult>('DELETE', `${envPath(v.project, v.env)}/bundle/schedule/${seg(v.name)}?wait=60`),
    onSettled: (_res, _err, v) => invalidateBundled(client, v.project, v.env),
  })
}

// --- notifiers in the Bundle ---

// notifierObjectOf is the Notifier named name as the Bundle holds it;
// undefined when it holds none.
export function notifierObjectOf(bundle: BundleSpecView | undefined, name: string): NotifierObject | undefined {
  return bundle?.objects.find((o): o is NotifierObject => {
    if (!o || typeof o !== 'object') return false
    const { kind, metadata } = o as { kind?: unknown; metadata?: { name?: unknown } }
    return kind === 'Notifier' && typeof metadata === 'object' && metadata !== null && metadata.name === name
  })
}

// notifierRevisionOf is the object revision of the Notifier named name
// as the Bundle holds it; undefined when it holds none or gave none.
export function notifierRevisionOf(bundle: BundleSpecView | undefined, name: string): string | undefined {
  const o = notifierObjectOf(bundle, name)
  if (!bundle || !o) return undefined
  return bundle.objectRevisions?.[bundle.objects.indexOf(o)] || undefined
}

// usePutNotifier writes a whole Notifier object into the Bundle and waits
// up to 10 s for the applier's outcome; with a precondition, only if it
// holds (else 412, nothing written): an object revision for an edit, null
// for a new notifier. Whatever the answer, the environment's view and
// Bundle are read again.
export function usePutNotifier() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: EnvRef & { object: NotifierObject; precondition?: Precondition }) =>
      request<BundleWriteResult>('PUT', `${envPath(v.project, v.env)}/bundle/notifier/${seg(v.object.metadata.name)}?wait=10`, v.object, {
        headers: preconditionHeaders(v.precondition),
      }),
    onSettled: (_res, _err, v) => invalidateBundled(client, v.project, v.env),
  })
}

// useDeleteNotifier removes a Notifier from the Bundle and waits up to
// 60 s for the applier's outcome. Its Secret is kept.
export function useDeleteNotifier() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: EnvRef & { name: string }) =>
      request<BundleWriteResult>('DELETE', `${envPath(v.project, v.env)}/bundle/notifier/${seg(v.name)}?wait=60`),
    onSettled: (_res, _err, v) => invalidateBundled(client, v.project, v.env),
  })
}

// useTestNotifier asks the operator, through the console, for one test
// delivery of a Notifier and waits up to 15 s for its outcome (200), or
// answers {pending: true} (202). The view is read again either way: the
// test shows in its lastDelivery.
export function useTestNotifier() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (v: EnvRef & { name: string }) =>
      request<NotifierTestAnswer>('POST', `${envPath(v.project, v.env)}/notifiers/${seg(v.name)}/test`),
    onSettled: (_res, _err, v) => invalidate(client, keys.env(v.project, v.env)),
  })
}

// useSchedulePreview asks the console for the next fire times of cron in
// timeZone (empty: UTC). A cron or zone the operator refuses (400) is an
// answer, {error}, not a failure. Nothing is asked for an empty cron. The
// caller debounces what it passes.
export function useSchedulePreview(cron: string, timeZone: string) {
  return useQuery({
    queryKey: keys.schedulePreview(cron, timeZone),
    queryFn: async ({ signal }): Promise<SchedulePreview> => {
      try {
        return await request<SchedulePreview>('POST', 'api/schedules/preview', { cron, timeZone }, { signal })
      } catch (e) {
        if (e instanceof ApiError && e.status === 400) return { error: e.message }
        throw e
      }
    },
    enabled: cron.trim() !== '',
    staleTime: 60_000,
    retry: false,
  })
}
