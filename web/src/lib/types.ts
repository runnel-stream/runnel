// Types of the console API's JSON answers. Each mirrors a Go struct, named
// in its comment; a field the Go side writes with omitempty is optional
// here. Times are RFC 3339 strings.

// --- projects (internal/console/api/api.go) ---

// envSummary
export interface EnvSummary {
  name: string
  namespace: string
  // Creating, Ready, Failed, Removing; "" before the controller wrote one.
  phase: string
  message: string
  appliedRevision: number
  nodeClass?: string
  liveRuns?: LiveRun[]
}

// liveRun
export interface LiveRun {
  name: string
  pipeline: string
  phase: string
}

// projectSummary: GET /api/projects answers ProjectSummary[]; POST
// /api/projects answers one.
export interface ProjectSummary {
  name: string
  environments: EnvSummary[]
}

// --- environment view (api.go) ---

// condition
export interface Condition {
  type: string
  status: string
  reason: string
  message: string
  lastTransitionTime?: string
}

// bundleObject
export interface BundleObject {
  kind: string
  name: string
  applied: boolean
  message: string
}

// bundleView
export interface BundleView {
  revision: number
  appliedRevision: number
  objects: BundleObject[]
  conditions: Condition[]
}

// pipelineNode
export interface PipelineViewNode {
  id: string
  image: string
  rill?: string
}

// pipelineEdge
export interface PipelineViewEdge {
  from: string
  port?: string
  to: string
}

// pipelineView
export interface PipelineView {
  name: string
  valid: boolean
  message: string
  nodes: PipelineViewNode[]
  edges: PipelineViewEdge[]
}

// queueStatus
export interface QueueStatus {
  ready: boolean
  message: string
  waiting: number
  retrying: number
  running: number
  done: number
  failed: number
  oldestWaitingSeconds: number
}

// queueView
export interface QueueView {
  name: string
  pipeline: string
  status: QueueStatus
}

// scheduleRun (internal/console/api/schedules.go): the last Run a
// Schedule started; phase is empty until the Run controller sets one.
export interface ScheduleRun {
  name: string
  phase: string
}

// scheduleSkip: the last fire a Schedule skipped. reason is
// MissedDeadline or PreviousRunning.
export interface ScheduleSkip {
  time: string
  reason: string
  message: string
}

// scheduleView: a Schedule of the environment view, its spec as the API
// server holds it (defaults filled) and the operator's status. Times are
// RFC 3339.
export interface ScheduleView {
  name: string
  pipeline: string
  cron: string
  timeZone: string
  suspend: boolean
  overlap: string
  ready: boolean
  message: string
  lastScheduleTime?: string
  nextScheduleTime?: string
  lastRun?: ScheduleRun
  lastSkipped?: ScheduleSkip
}

// notifierDelivery (internal/console/api/notifiers.go): a Notifier's last
// final outcome. run is "" for a test; httpStatus is 0 when no answer
// came; message is the operator's host-only text, never the URL.
export interface NotifierDelivery {
  time: string
  run: string
  event: string
  delivered: boolean
  httpStatus: number
  message: string
}

// notifierView: a Notifier of the environment view, its spec as the API
// server holds it (defaults filled) and the operator's status. message
// is the Ready condition's, never empty once the operator has reported,
// also when ready. delivered and failed count Runs, not tests.
export interface NotifierView {
  name: string
  events: string[]
  pipelines: string[]
  format: string
  secret: string
  urlKey: string
  signingKey?: string
  suspend: boolean
  ready: boolean
  message: string
  lastDelivery?: NotifierDelivery
  delivered: number
  failed: number
}

// nodeFailure (of the environment view's runs)
export interface EnvNodeFailure {
  attempt: number
  exitCode: number
  reason: string
  message: string
  time: string
}

// runNode
export interface RunNode {
  id: string
  phase: string
  attempt: number
  lastFailure: EnvNodeFailure | null
}

// runView
export interface RunView {
  uid: string
  name: string
  pipeline: string
  phase: string
  start: string
  completion: string
  message: string
  nodes: RunNode[]
  live: boolean
}

// envView: GET /api/envs/{project}/{env}
export interface EnvView {
  namespace: string
  phase: string
  bundle: BundleView
  pipelines: PipelineView[]
  queues: QueueView[]
  // Always sent by this console; optional so that a view without it (an
  // older console) reads as no schedules.
  schedules?: ScheduleView[]
  // As schedules: a view without it reads as no notifiers.
  notifiers?: NotifierView[]
  runs: RunView[]
  runsDegraded?: boolean
}

// --- events (internal/console/api/events.go) ---

// envEvent: the data of an env event and of each environment of a
// snapshot; view is null while the environment is not Ready or is gone.
export interface EnvEvent {
  project: string
  env: string
  view: EnvView | null
}

// snapshot: the data of the first event of a stream.
export interface Snapshot {
  projects: ProjectSummary[]
  project: string
  environments: EnvEvent[]
}

// --- pipeline spec (api/v1alpha1/pipeline_types.go) ---

// Kubernetes quantities ("512Mi", "2") and durations ("90s") are strings.
export type Quantity = string

// corev1.ResourceRequirements
export interface ResourceRequirements {
  limits?: Record<string, Quantity>
  requests?: Record<string, Quantity>
  claims?: { name: string; request?: string }[]
}

// Parallel. batchTimeout is a Go duration.
export interface Parallel {
  maxReplicas: number
  batchBytes?: Quantity
  scaleAtBacklog?: Quantity
  process?: 'batch' | 'worker' | string
  batchTimeout?: string
  drainSeconds?: number
  announcesReady?: boolean
}

// PortSpec
export interface PortSpec {
  mediaType?: string
}

// Output: a port name, or an object {name, mediaType}.
export type Output = string | { name: string; mediaType?: string }

// AWSPermissions
export interface AWSPermissions {
  actions?: string[]
  resources?: string[]
}

// NodeNeed (credential_types.go)
export interface NodeNeed {
  kind: 'gcp' | 'aws' | 'static' | string
  name?: string
  optional?: boolean
  scopes?: string[]
  permissions?: AWSPermissions
}

// Node: exactly one of image and rill; id is a DNS label of at most 32
// characters (the CRD's). env, envFrom, tolerations and imagePullSecrets
// are Kubernetes types the console only shows; they are left loosely
// typed.
export interface PipelineNode {
  id: string
  image?: string
  rill?: string
  command?: string[]
  args?: string[]
  config?: unknown
  recovery?: 'replay' | 'checkpoint' | 'atomic' | string
  parallel?: Parallel
  input?: PortSpec
  outputs?: Output[]
  env?: Record<string, unknown>[]
  envFrom?: Record<string, unknown>[]
  nodeClass?: string
  resources?: ResourceRequirements
  nodeSelector?: Record<string, string>
  tolerations?: Record<string, unknown>[]
  serviceAccountName?: string
  imagePullSecrets?: { name?: string }[]
  needs?: NodeNeed[]
  credentials?: Record<string, string>
  // Node.StartAfterInput: the program starts when the node's input has
  // ended and gets none of it.
  startAfterInput?: boolean
}

// The phase 1 name of PipelineNode.
export type PipelineSpecNode = PipelineNode

// Edge. An absent port is "output" (pipeline.DefaultPort). lagLimit absent
// is the coordinator's default, "0" unlimited.
export interface Edge {
  from: string
  port?: string
  to: string
  lagLimit?: Quantity
}

// The phase 1 name of Edge.
export type PipelineSpecEdge = Edge

// Retention. afterEnd is a Go duration; recordBytes a quantity.
export interface Retention {
  afterEnd?: string
  trimConsumed?: boolean
  recordBytes?: Quantity
}

// PipelineSpec. params is the JSON Schema of the run parameters. The CRD
// wants at least one node and at most 1000.
export interface PipelineSpec {
  params?: Record<string, unknown>
  nodes: PipelineNode[]
  edges?: Edge[]
  retention?: Retention
}

// --- run history (internal/history/record.go) ---

// StartedBy. via is one of console, mcp, cli, queue, run, kubectl, cron.
export interface StartedBy {
  via: string
  queue?: string
  item?: string
  parentRun?: string
  // the Schedule that started a cron run
  schedule?: string
}

// v1alpha1.NodeFailure
export interface NodeFailure {
  attempt: number
  exitCode?: number
  reason?: string
  message?: string
  counted?: boolean
  progress?: number
  time: string
}

// v1alpha1.BatchCounts
export interface BatchCounts {
  committed: number
  running: number
  oldestRunningSeconds?: number
}

// v1alpha1.ResolvedNode
export interface ResolvedNode {
  id: string
  image: string
  rill?: string
  pullSecret?: string
  argv?: string[]
  imageArgc?: number
  // replay, checkpoint or atomic; empty for a parallel node.
  mode?: string
  outputs?: { name: string; mediaType?: string }[]
  input?: { node: string; port: string; lagLimit?: number }
  // Set for a parallel node, sizes in bytes.
  parallel?: ResolvedParallel
}

// v1alpha1.ResolvedParallel
export interface ResolvedParallel {
  maxReplicas: number
  batchBytes: number
  scaleAtBacklog: number
  process: string
  batchTimeoutSeconds?: number
  drainSeconds: number
  announcesReady?: boolean
}

// PortRecord
export interface PortRecord {
  name: string
  bytes: number
  sealed?: boolean
}

// NodeRecord
export interface NodeRecord {
  id: string
  phase: string
  attempt: number
  restarts: number
  lastFailure?: NodeFailure
  inputBytes?: number
  lagBytes?: number
  ports?: PortRecord[]
  batches?: BatchCounts
  replicas?: number
  metrics?: Record<string, number>
  startedAt?: string
  endedAt?: string
}

// Record: a run's history record.
export interface RunRecord {
  v: number
  uid: string
  name: string
  namespace: string
  project?: string
  environment?: string
  pipeline: string
  pipelineGeneration?: number
  phase: string
  message?: string
  summary?: string
  params?: Record<string, unknown>
  labels?: Record<string, string>
  pipelineSpec?: PipelineSpec
  resolved?: ResolvedNode[]
  startedBy: StartedBy
  rerunOf?: string
  startNode?: string
  createdAt?: string
  startedAt?: string
  endedAt?: string
  recordedAt: string
  // oom, timeout, error, cascade, start
  failureClass?: string
  failedNode?: string
  nodes?: NodeRecord[]
  final: boolean
  full: boolean
}

// runDetail (internal/console/api/runs.go): GET .../runs/{run}
export interface RunDetail extends RunRecord {
  bytes: number
  live: boolean
  degraded?: boolean
  // The run's cost from its points; absent when the history has none or
  // cannot be read.
  cost?: RunCost
}

// --- a run's spans (internal/console/api/runs.go) ---

// Span: one span of a run's trace as the history keeps it (run, node
// attempt, session). Times are RFC 3339; attrs and events are written by
// the engine and by pipelines.
export interface Span {
  v: number
  traceId: string
  spanId: string
  parentSpanId?: string
  name: string
  start: string
  end: string
  status: { code: 'unset' | 'ok' | 'error'; message?: string }
  attrs?: Record<string, unknown>
  events?: { ts: string; name: string; attrs?: Record<string, unknown> }[]
  from: string
}

// spansBody: GET .../runs/{run}/spans; truncated when the run has more
// than the API answers (5,000).
export interface SpansBody {
  spans: Span[]
  truncated: boolean
}

// --- runs list (runs.go) ---

// runRow
export interface RunRow {
  uid: string
  name: string
  project: string
  environment: string
  pipeline: string
  phase: string
  message: string
  summary: string
  startedBy: StartedBy
  createdAt: string | null
  startedAt: string | null
  endedAt: string | null
  nodes: number
  nodesDone: number
  bytes: number
  live: boolean
}

// runsBody: GET /api/runs. next is the cursor of the next page, "" for
// none.
export interface RunsPage {
  runs: RunRow[]
  next: string
  degraded?: boolean
}

// --- run stats (internal/console/api/history.go) ---

// dayOutcomes
export interface DayOutcomes {
  day: string
  succeeded: number
  failed: number
  cancelled: number
}

// runStats: GET /api/run-stats
export interface RunStats {
  running: number
  pending: number
  succeeded: number
  failed: number
  cancelled: number
  last24h: number
  last7d: number
  perDay: DayOutcomes[]
  degraded?: boolean
}

// --- logs and samples (history.go, runs.go, internal/history/rec) ---

// rec.LogLine
export interface LogLine {
  seq: number
  ts: string
  node: string
  attempt: number
  slot: string
  level?: string
  msg: string
}

// rec.Sample
export interface Sample {
  seq: number
  ts: string
  memCurrent: number
  memPeak: number
  memLimit: number
  cpuSeconds: number
  oom?: boolean
  // Left out when there is no reading of a GPU.
  gpus?: GPUSample[]
}

// rec.GPU: one whole GPU; what it does not report is left out.
export interface GPUSample {
  index: number
  utilPercent?: number
  memUsed?: number
  memTotal?: number
}

// GET .../runs/{run}/logs answered from the history (JSON); next is the
// after of the next page.
export interface LogsPage {
  source: 'history'
  node: string
  attempt: number
  slot: string
  lines: LogLine[]
  next: number
}

// GET .../runs/{run}/samples
export interface SamplesPage {
  node: string
  attempt: number
  slot: string
  samples: Sample[]
  next: number
}

// --- graph (internal/console/api/graph.go) ---

// graphNode: kind "node" (id "<pipeline>/<node>") or "queue" (id
// "queue/<name>").
export interface GraphNode {
  id: string
  kind: 'node' | 'queue' | string
  pipeline: string
  label: string
  phase: string
  rill?: string
  image?: string
}

// graphEdge
export interface GraphEdge {
  from: string
  to: string
}

// graphEnv
export interface GraphEnv {
  name: string
  nodes: GraphNode[]
  edges: GraphEdge[]
}

// graphView: GET /api/projects/{name}/graph
export interface GraphView {
  environments: GraphEnv[]
}

// --- rills (internal/console/api/rills.go, internal/pipeline/descriptor.go) ---

// pipeline.Need: a credential a rill asks for. scopes are OAuth scopes
// (gcp only); permissions IAM actions and resources (aws only).
export interface Need {
  // gcp, aws or static
  kind: string
  name?: string
  optional?: boolean
  scopes?: string[]
  permissions?: { actions?: string[]; resources?: string[] }
}

// pipeline.Descriptor: what a rill image says about itself. Title,
// description, docs and icon come from an image label: untrusted text.
export interface Descriptor {
  name: string
  version: string
  // source, transform or sink
  category: string
  title?: string
  description?: string
  docs?: string
  icon?: string
  needs?: Need[]
  network?: boolean
  // Absent for sources.
  input?: PortSpec | null
  outputs?: Output[]
  dynamicOutputs?: boolean
  recovery?: string
  parallel?: Parallel
  configSchema?: unknown
}

// rillSummary: GET /api/rills answers RillSummary[]; title, category and
// icon are those of the newest version (versions are oldest first).
export interface RillSummary {
  name: string
  registry: string
  title: string
  description: string
  category: string
  icon?: string
  versions: string[]
  needs: Need[]
  network: boolean
  // One entry per installed version, in the order of versions.
  ports: RillPorts[]
}

// rillPorts: what the list says of one version's ports. Unlike a
// descriptor's outputs, each output here is always an object, and
// mediaType may be "".
export interface RillPorts {
  version: string
  // null for a source.
  input: { mediaType: string } | null
  outputs: { name: string; mediaType: string }[]
  dynamicOutputs: boolean
  hasConfigSchema: boolean
}

// GET /api/rills/{name}/{version}: one installed version.
export interface RillDetail {
  name: string
  registry: string
  version: string
  image: string
  entrypoint?: string[] | null
  cmd?: string[] | null
  installed: string
  descriptor: Descriptor
  usedBy: string[]
}

// --- node classes (internal/console/api/nodeclasses.go) ---

// nodeClassSummary, with its nodeCounts: absent when the nodes cannot be
// read; busyNodes null when only the pods cannot, idleSince null while a
// node is busy, when there is none and when it is not known.
export interface NodeClassSummary {
  name: string
  description: string
  resources: ResourceRequirements
  nodes?: number
  ready?: number
  gpus?: number
  extendedResources?: Record<string, number>
  oldestNodeCreatedAt?: string | null
  busyNodes?: number | null
  idleSince?: string | null
  hourlyCost?: number
  currency?: string
}

// GET /api/nodeclasses. otherNodes counts the nodes of no class.
export interface NodeClassList {
  nodeClasses: NodeClassSummary[]
  otherNodes?: number
  nodesAsOf?: string
  nodesMessage?: string
}

// --- credentials (internal/console/api/credentials.go) ---

// credentialView: GET /api/credentials answers a list of these, sorted by
// name. Only what a node's credential picker reads is typed here; the full
// view is Credential.
export interface CredentialRef {
  name: string
  // gcp, aws or static
  kind: string
  // The projects it is granted to; the operator refuses a node of any
  // other project that names it.
  projects: string[]
}

// v1alpha1.CredentialSource: where a Credential's identity comes from.
// serviceAccount is for gcp-impersonate; roleARN and externalID for
// aws-assume-role; region for both aws sources.
export interface CredentialSource {
  type: 'gcp-key' | 'gcp-impersonate' | 'aws-keys' | 'aws-assume-role' | 'static'
  serviceAccount?: string
  roleARN?: string
  externalID?: string
  region?: string
}

// credentialView in full: what the Credentials screen reads, and what a
// PUT answers. A CredentialRef is a part of it, so both read one cache
// entry. warning is set for aws-keys; note only in a PUT's answer, when
// the source type changed while material was written. Nothing here says
// whether material was written.
export interface Credential {
  name: string
  kind: 'gcp' | 'aws' | 'static'
  source: CredentialSource
  projects: string[]
  defaultFor: string[]
  description: string
  // Timestamps are RFC 3339, or absent.
  status: { lastMint?: string; lastFailure?: string; lastFailureTime?: string }
  warning?: string
  note?: string
}

// The body of PUT /api/credentials/{name}: it replaces every field whole.
export type CredentialSpec = Pick<Credential, 'kind' | 'source' | 'projects' | 'defaultFor' | 'description'>

// --- registries and scans (internal/console/api/rills.go) ---

// registryView: GET /api/registries answers a list of these, sorted by
// name. private says pull credentials are set; they are never returned.
export interface Registry {
  name: string
  url: string
  repositories: string[]
  hidden: string[]
  private: boolean
  insecure: boolean
}

// scanProgress: a scan's "progress" event, once per repository read;
// error is "" when it was read.
export interface ScanProgress {
  repository: string
  tags: number
  ms: number
  error: string
}

// scanCandidate: a repository's tag a scan found. One with problem set is
// not a rill (and has no name, title or description). size is the
// image's compressed bytes. Title and description are untrusted text.
export interface ScanCandidate {
  repository: string
  tag: string
  version: string
  image: string
  name?: string
  title?: string
  description?: string
  category?: string
  network: boolean
  size: number
  problem?: string
  installed: boolean
}

// A scan's "result" event.
export interface ScanResult {
  registry: string
  candidates: ScanCandidate[]
}

// POST /api/rills/install's answer; rill is "<name>@<version>".
export interface InstallAnswer {
  name: string
  version: string
  registry: string
  image: string
  rill: string
}

// --- run history (internal/console/api/history.go, query/server.go) ---

// POST /api/history/query's answer. type is DuckDB's type name; times,
// big numbers, NaN and JSON come as strings. truncated says rows were cut
// (past 10,000 rows or 32 MiB).
export interface QueryResult {
  columns: { name: string; type: string }[]
  rows: unknown[][]
  truncated: boolean
}

// --- pipelines and secrets (pipelines.go, api.go) ---

// pipelineGet: GET /api/envs/{p}/{e}/pipelines/{name}. object is the
// Pipeline as written in the Bundle; valid is null while the operator has
// given no verdict.
export interface PipelineGet {
  object: PipelineObject
  valid: boolean | null
  message: string
  revision: number
  appliedRevision: number
  // The object's revision: a hash of the object as stored, sent back in
  // If-Match to write or delete it only if it is still that object.
  objectRevision?: string
}

// A Pipeline object as stored in the Bundle.
export interface PipelineObject {
  apiVersion: string
  kind: 'Pipeline'
  metadata: { name: string; labels?: Record<string, string>; annotations?: Record<string, string> }
  spec: PipelineSpec
}

// GET /api/envs/{p}/{e}/secrets
export interface SecretList {
  secrets: string[]
}

// --- writes ---

// POST /api/envs/{p}/{e}/runs
export interface StartRunAnswer {
  name: string
}

// POST .../runs/{run}/stop
export interface StopRunAnswer {
  name: string
  phase: string
  stopped: boolean
  message: string
}

// queue.PushResult. result is created, exists, busy or error.
export interface PushResult {
  id: string
  result: string
  state?: string
  error?: string
}

// POST .../queues/{queue}/items
export interface PushAnswer {
  results: PushResult[]
}

// writeResult (internal/console/api/bundle.go): a Bundle write waited
// for.
export interface BundleWriteResult {
  revision: number
  applied: boolean
  message: string
  valid: boolean | null
  validMessage: string
  // The written object's revision as stored (a PUT's answer; a DELETE's
  // has none).
  objectRevision?: string
}

// --- queues as written in the Bundle (api/v1alpha1/queue_types.go) ---

// QueueSpec of a Queue. Every field is optional; one left out takes the
// CRD's default. Durations are Go duration text ("90s", "1h30m"). Fields
// this console does not know are kept as they are.
export interface QueueSpec {
  pipelineRef?: { name: string; [k: string]: unknown }
  maxConcurrent?: number
  maxAttempts?: number
  retryBackoff?: { min?: string; max?: string; [k: string]: unknown }
  itemTimeout?: string
  maxRestarts?: number
  keepFinished?: string
  keepRuns?: string
  [k: string]: unknown
}

// A Queue object as stored in the Bundle.
export interface QueueObject {
  apiVersion: string
  kind: 'Queue'
  metadata: { name: string; labels?: Record<string, string>; annotations?: Record<string, string>; [k: string]: unknown }
  spec?: QueueSpec
  [k: string]: unknown
}

// --- schedules as written in the Bundle (api/v1alpha1/schedule_types.go) ---

// ScheduleSpec of a Schedule. pipelineRef and cron are required; a field
// left out takes the CRD's default (timeZone UTC, overlap Skip,
// startingDeadline 10m). Fields this console does not know are kept.
export interface ScheduleSpec {
  pipelineRef?: { name: string; [k: string]: unknown }
  cron?: string
  timeZone?: string
  params?: Record<string, unknown>
  suspend?: boolean
  overlap?: string
  startingDeadline?: string
  maxRestarts?: number
  [k: string]: unknown
}

// A Schedule object as stored in the Bundle.
export interface ScheduleObject {
  apiVersion: string
  kind: 'Schedule'
  metadata: { name: string; labels?: Record<string, string>; annotations?: Record<string, string>; [k: string]: unknown }
  spec?: ScheduleSpec
  [k: string]: unknown
}

// --- notifiers as written in the Bundle (api/v1alpha1/notifier_types.go) ---

// NotifierSpec of a Notifier. format and secretRef.name are required; a
// field left out takes the CRD's default (events [failed], every
// pipeline, urlKey url). signingKey is for format json only. The spec
// never holds a URL: that is in the Secret. Fields this console does not
// know are kept.
export interface NotifierSpec {
  events?: string[]
  pipelines?: string[]
  format?: string
  secretRef?: { name?: string; urlKey?: string; signingKey?: string; [k: string]: unknown }
  suspend?: boolean
  [k: string]: unknown
}

// A Notifier object as stored in the Bundle.
export interface NotifierObject {
  apiVersion: string
  kind: 'Notifier'
  metadata: { name: string; labels?: Record<string, string>; annotations?: Record<string, string>; [k: string]: unknown }
  spec?: NotifierSpec
  [k: string]: unknown
}

// POST /api/envs/{p}/{e}/notifiers/{name}/test: 200 {delivered,
// httpStatus, message, time} once the operator sent the test, or 202
// {pending: true} when it has not within 15 s (the result then shows in
// the Notifier's lastDelivery).
export interface NotifierTestAnswer {
  delivered?: boolean
  httpStatus?: number
  message?: string
  time?: string
  pending?: boolean
}

// POST /api/schedules/preview: the next five fire times (RFC 3339 in the
// zone), or the operator's message for a cron or zone it refuses.
export type SchedulePreview = { times: string[] } | { error: string }

// bundleSpecView: GET /api/envs/{p}/{e}/bundle, the Bundle's objects as
// stored (each a Pipeline, a Queue, a Schedule or a Notifier, as
// written), and each
// object's revision in the same order.
export interface BundleSpecView {
  revision: number
  appliedRevision: number
  objects: unknown[]
  objectRevisions?: string[]
}

// --- live run counters (GET .../runs/{run}/live, event progress) ---

// LivePort: a port's bytes made durable and released to readers, and
// whether it is sealed.
export interface LivePort { durable: number; released: number; sealed: boolean }

// LiveNode: a node's counters; parallel is there for a parallel node.
export interface LiveNode {
  inputBytes?: number
  lagBytes?: number
  ports: Record<string, LivePort>
  parallel?: { backlog: number; committed: number; running: number; busy: number[]; connected: number[] }
}

// LiveProgress: the counters of a run's nodes at server time at (ms).
export interface LiveProgress { at: number; nodes: Record<string, LiveNode> }

// --- cost (internal/console/api/cost.go, pricelist.go) ---

// Money values are numbers of the currency (integer micros / 1e6 on the
// server); currency is a label only, "" when no price was ever set.

// RunCost: the cost of one run, in GET .../runs/{run}.
export interface RunCost {
  amount: number
  machineSeconds: number
  unpricedSeconds: number
  atLeast: boolean
  currency: string
}

// CostBucket: one step of a series, ts its start (aligned to the step
// from the Unix epoch). A step without rows has no bucket.
export interface CostBucket {
  ts: string
  amount: number
  machineSeconds: number
  unpricedSeconds: number
}

export interface CostSeries {
  key: string
  buckets: CostBucket[]
}

// CostSummary: the range's total, today's (UTC) and the burn rate; burn
// fields are null when too few minutes were recorded lately.
export interface CostSummary {
  amount: number
  machineSeconds: number
  unpricedSeconds: number
  atLeast: boolean
  today: number
  // todayAtLeast: part of today's time had no price.
  todayAtLeast: boolean
  burnPerHour: number | null
  burnFrom: string | null
  burnTo: string | null
}

// CostAnswer: GET /api/cost. gaps are minutes the meter did not record.
export interface CostAnswer {
  currency: string
  from: string
  to: string
  step: string
  groupBy: string
  series: CostSeries[]
  gaps: { from: string; to: string }[]
  gapsTruncated?: boolean
  summary: CostSummary
}

// QueueCost: one queue of GET /api/cost/queues. spent is all time, with
// its machineSeconds and unpricedSeconds; the mean, waiting and
// projection are null when not known.
export interface QueueCost {
  queue: string
  environment: string
  spent: number
  machineSeconds: number
  endedRuns: number
  meanPerRun: number | null
  waiting: number | null
  projected: number | null
  unpricedSeconds: number
  atLeast: boolean
}

export interface QueueCostAnswer {
  currency: string
  queues: QueueCost[]
}

// MachineGroupCost: one group of GET /api/cost/machines. machineGroup is
// the price list entry that priced it, "" for none.
export interface MachineGroupCost {
  instanceType: string
  spot: boolean
  spotLabel: string
  zone: string
  machineGroup: string
  machines: number
  machineSeconds: number
  unpricedSeconds: number
  amount: number
}

export interface MachinesAnswer {
  currency: string
  from: string
  to: string
  groups: MachineGroupCost[]
}

// MachinePrice: one entry of the price list (api/v1alpha1/pricelist_types.go).
export interface MachinePrice {
  name: string
  nodeSelector: Record<string, string>
  perHour: string
  shared?: boolean
}

// PriceList: GET /api/pricelist; revision "" while none was written.
export interface PriceList {
  currency: string
  machines: MachinePrice[]
  revision: string
}
