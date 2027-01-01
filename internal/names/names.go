// Package names holds every name-bearing string in Runnel, and the bounds of
// a parallel node's settings, which the resolver and every reader of a run's
// topology check alike. Reference these constants; never repeat the literals
// elsewhere.
package names

import "time"

const (
	Product         = "runnel"
	APIGroup        = "runnel.stream"
	EnvPrefix       = "RUNNEL_"
	MountDir        = "/runnel"
	ControlKey      = "runnel"
	DescriptorLabel = "stream.runnel.descriptor"
)

// ControlBatch is the value of ControlKey in the control message with which
// a worker-mode program of a parallel node acknowledges a batch.
const ControlBatch = "batch"

// ControlReady is the value of ControlKey in the control message with which
// a worker-mode program announces that its set-up is done, before it reads
// its first record ({"runnel":"ready"}); the Go SDK's NewWorker writes it.
const ControlReady = "ready"

// The process modes of a parallel node.
const (
	ProcessBatch  = "batch"
	ProcessWorker = "worker"
)

// Bounds of a parallel node's settings.
const (
	ParallelMinReplicas   = 1
	ParallelMaxReplicas   = 64
	ParallelMinBatchBytes = 4 << 10
	ParallelMaxBatchBytes = 64 << 20
	// ParallelMaxBatchTimeoutSeconds: a batch that may run longer than a
	// day has no useful time limit.
	ParallelMaxBatchTimeoutSeconds = 24 * 60 * 60
)

// EnvDrainSeconds tells a replica of a parallel node how long it may take to
// finish its batch once told to stop.
const EnvDrainSeconds = EnvPrefix + "DRAIN_SECONDS"

// DrainMarginSeconds is what a replica pod's termination grace period
// adds to its node's drain time: the shim's own end after the drain (a
// worker's shutdown and the session's close, 5 s each) fits into it.
const DrainMarginSeconds = 15

// EnvAnnouncesReady, set to "1" on a replica pod of a worker-mode node whose
// parallel block declares announcesReady, tells the shim that the worker
// announces ready: a worker that fails before it is ready has failed to
// start (exit 93). Unset otherwise.
const EnvAnnouncesReady = EnvPrefix + "ANNOUNCES_READY"

// EnvStartAfterInput, set to "1" on a pod of a node that declares
// startAfterInput, tells the shim to start the node's program only when
// the node's input has ended, and to give it none of it. Unset otherwise.
const EnvStartAfterInput = EnvPrefix + "START_AFTER_INPUT"

// EnvGPU, set to "1" on a pod whose node container is given an NVIDIA GPU,
// tells the shim to add GPU readings to its resource samples. Unset
// otherwise.
const EnvGPU = EnvPrefix + "GPU"

// Exit codes of the shim's own verdicts. They live here, not in the shim
// (which builds for Linux and macOS only), so that the operator, which
// classifies them, builds on every platform. The operator treats
// ExitNonDeterministic and ExitFatal as permanent failures and
// ExitTerminated as a restart that does not count, so only the shim
// produces them: a process whose own exit code lies in ExitNonDeterministic
// .. ExitStartFailed makes the shim exit 1, reporting the real code. Other
// codes of the process, 128+signal included, are passed on.
const (
	ExitNonDeterministic = 86 // replayed output differs from the released output
	ExitUnclaimed        = 87 // stdout nobody claimed
	ExitBadControl       = 88 // malformed control message or impossible checkpoint
	ExitFatal            = 89 // auth or protocol error, a command that cannot start, or data gone from the store (lost); not retryable
	ExitSuperseded       = 90 // a newer attempt of the node exists; not retryable
	// ExitTerminated: the shim was told to stop (SIGTERM/SIGINT) before the
	// process finished, or its first handshake did not complete within its
	// connect deadline; not counted, never a clean end.
	ExitTerminated = 91
	// ExitReplace: a replica of a parallel node ends so that its pod is
	// replaced without counting a failure.
	ExitReplace = 92
	// ExitStartFailed: a worker-mode replica's worker failed before it
	// announced ready; the failure counts against the node, never against
	// a batch.
	ExitStartFailed = 93
)

// TerminationLog is where the shim writes the message of a final error
// (exits ExitNonDeterministic, ExitBadControl, ExitFatal): the default
// terminationMessagePath of a container, which the operator's pods keep
// (with the default policy File), so the kubelet puts it into the node
// container's terminated state for the operator to read.
const TerminationLog = "/dev/termination-log"

// Environment variables of the shim, set on node pods by the operator.
const (
	EnvCoordinatorAddr = EnvPrefix + "COORDINATOR_ADDR"
	EnvToken           = EnvPrefix + "TOKEN"
	EnvTokenFile       = EnvPrefix + "TOKEN_FILE"
	EnvStateFile       = EnvPrefix + "STATE_FILE"
	// EnvRedirectAllow is the comma-separated allow list of REDIRECT
	// targets.
	EnvRedirectAllow = EnvPrefix + "REDIRECT_ALLOW"
	// EnvConnectDeadline bounds the shim's first handshake, as a Go
	// duration (DefaultConnectDeadline when empty).
	EnvConnectDeadline = EnvPrefix + "CONNECT_DEADLINE"
	EnvCAFile          = EnvPrefix + "CA_FILE"
	EnvServerName      = EnvPrefix + "SERVER_NAME"
	// EnvRunUID and EnvNodeID name the pod's Run and node. The shim makes
	// EnvWorkID of them; to a program they are information, not a key: the
	// replicas of a parallel node share them.
	EnvRunUID = EnvPrefix + "RUN_UID"
	EnvNodeID = EnvPrefix + "NODE_ID"
)

// EnvWorkID names the work a node's process does: a process started again
// for the same input has the same value, and no other work has it. The shim
// sets it, and leaves it out where no value would keep that promise (a
// worker-mode replica, a checkpoint node). The operator sets it empty on
// the pod, so that a shim older than it passes on nothing the pod's envFrom
// or image set; empty means absent.
const EnvWorkID = EnvPrefix + "WORK_ID"

// DefaultConnectDeadline is the shim's connect deadline when
// EnvConnectDeadline is empty.
const DefaultConnectDeadline = 10 * time.Minute

// Kubernetes names.
const (
	// SystemNamespace is where the operator and the coordinator run.
	SystemNamespace = Product + "-system"
	// TokenAudience is the audience of the projected service-account token a
	// node pod presents to the coordinator.
	TokenAudience = Product + "-coordinator"
	// OperatorName is the operator's name, the reporting controller of its
	// Events.
	OperatorName = Product + "-operator"
	// OperatorLeaderLease is the Lease in SystemNamespace the operator's
	// replicas elect their leader with; its Role there may get and update
	// that Lease only.
	OperatorLeaderLease = OperatorName
	// DefaultServiceAccount is the service account a node pod runs as when
	// its node names none, as Kubernetes admission would fill in.
	DefaultServiceAccount = "default"
	// CoordinatorName is the coordinator's name: its Service and Deployment.
	CoordinatorName = Product + "-coordinator"
	// SystemPriorityClass is the PriorityClass of Runnel's own pods but the
	// worker coordinators (deploy/base/priority.yaml): scheduled before
	// pipeline pods, evicting none.
	SystemPriorityClass = Product + "-services"
	// WorkerPriorityClass is the PriorityClass of the worker coordinators'
	// DaemonSet: the same value, so that none of Runnel's pods evicts
	// another, but it may evict pipeline pods.
	WorkerPriorityClass = Product + "-worker-coordinator"
	// WorkerCoordinatorName is the DaemonSet of the coordinators on the
	// machines pipelines run on (runnel install --worker-node-selector).
	// Its pods' names begin with CoordinatorPodPrefix.
	WorkerCoordinatorName = CoordinatorName + "-worker"
	// LabelCoordinatorRole, with the value CoordinatorRoleWorker, tells
	// that DaemonSet's pods from the coordinator Deployment's, which do
	// not have it. The Service and the NetworkPolicies select both by
	// LabelAppName alone.
	LabelCoordinatorRole  = APIGroup + "/coordinator-role"
	CoordinatorRoleWorker = "worker"
	// CoordinatorServerName is the one name every client verifies the
	// coordinator's serving certificate under, whatever address it dialled.
	CoordinatorServerName = CoordinatorName + "." + SystemNamespace + ".svc"
	// CASecret is the Secret in the system namespace that holds the
	// certificate authority, its key included. Only the operator reads it.
	CASecret = Product + "-ca"
	// CABundleConfigMap is the ConfigMap, in the system namespace and in
	// every project namespace, that publishes the CA certificates clients
	// trust.
	CABundleConfigMap = Product + "-ca"
	// CABundleKey is the key of the bundle in CABundleConfigMap.
	CABundleKey = "ca.crt"
	// CoordinatorTLSSecret is the Secret that holds the coordinator's
	// serving certificate and key.
	CoordinatorTLSSecret = CoordinatorName + "-tls"
	// BrokerTLSSecret holds the credential broker's serving certificate
	// and key, issued by the same CA; the broker mounts it at
	// CoordinatorTLSDir's path in its own pod.
	BrokerTLSSecret = BrokerName + "-tls"
	// TLSCertKey and TLSKeyKey are the keys of a kubernetes.io/tls Secret,
	// such as CoordinatorTLSSecret, and the file names of the certificate
	// and the key where such a Secret is mounted.
	TLSCertKey = "tls.crt"
	TLSKeyKey  = "tls.key"
	// CoordinatorTLSDir is where CoordinatorTLSSecret is mounted in the
	// coordinator's pod, the directory of its --tls-dir.
	CoordinatorTLSDir = "/var/run/secrets/" + Product + "-tls"
)

// Keys of CASecret: the CA that signs (current), the newer CA published
// and not signing yet (next), each certificate with its key, and the
// certificates of earlier CAs that have not expired (retired),
// concatenated PEM.
const (
	CACurrentCertKey = "current.crt"
	CACurrentKeyKey  = "current.key"
	CANextCertKey    = "next.crt"
	CANextKeyKey     = "next.key"
	CARetiredKey     = "retired.crt"
)

// Labels on node pods and child objects.
const (
	LabelRun       = APIGroup + "/run"
	LabelRunUID    = APIGroup + "/run-uid"
	LabelNode      = APIGroup + "/node"
	LabelAttempt   = APIGroup + "/attempt"
	LabelParentRun = APIGroup + "/parent-run"
	// LabelReplica is the slot number of a replica pod of a parallel node.
	LabelReplica = APIGroup + "/replica"
)

// Enrolment of an environment namespace: the label LabelEnvironment with
// the value EnvironmentEnabled on a Namespace makes it an environment of a
// project, together with RoleBindings there to the environment ClusterRoles
// below.
const (
	LabelEnvironment   = APIGroup + "/environment"
	EnvironmentEnabled = "enabled"
)

// The ClusterRoles deploy/base ships with what the operator and the
// coordinator may do in an environment namespace; a RoleBinding there
// (deploy/project, or the console) grants them.
const (
	EnvironmentOperatorRole    = Product + "-environment-operator"
	EnvironmentCoordinatorRole = Product + "-environment-coordinator"
)

// Projects and their environments. A Project's environment is a namespace
// the console makes and labels with LabelOwnerProject and
// LabelOwnerEnvironment; a namespace without them is never adopted. The
// environment's Bundle, named BundleName, is applied there by the applier
// (ApplierName) with field manager ApplierManager; everything it applied
// carries LabelBundle with the value BundleName, and it touches nothing
// without that label.
const (
	BundleName            = Product
	LabelBundle           = APIGroup + "/bundle"
	ApplierManager        = Product + "-applier"
	ApplierName           = Product + "-applier"
	LabelOwnerProject     = APIGroup + "/owner-project"
	LabelOwnerEnvironment = APIGroup + "/owner-environment"
	ConsoleName           = Product + "-console"
)

// Node classes. The console writes an environment's default class onto
// its namespace as AnnotationNodeClass; a node pod placed by a class
// carries LabelNodeClass with the class's name.
const (
	AnnotationNodeClass = APIGroup + "/node-class"
	LabelNodeClass      = APIGroup + "/node-class"
)

// AnnotationMirrorOf, on a node pod whose image an --image-mirror of the
// operator rewrote, is the image its Run names. It is for people and for
// the operator's message of a failed pull; nothing is decided by it.
const AnnotationMirrorOf = APIGroup + "/image-mirror-of"

// PriceListName is the name of the one PriceList, the cluster-scoped
// object that holds what the cluster's machines cost; the CRD refuses any
// other name.
const PriceListName = "default"

// Rills. Registry pull secrets live in RegistriesNamespace, where the
// console writes and reads them (to scan a private registry) and the
// operator reads them; the operator copies one into an environment
// namespace as PullSecretPrefix plus the registry's name, labelled
// LabelRillRegistry with the registry's name. It creates only Secrets of
// that prefix and updates only those that carry the label: RBAC cannot
// limit create by name nor update by prefix, so that rule is its code's.
// The console writes a registry's own pull secret as the registry's name
// plus PullSecretSuffix, labelled LabelRillRegistry and annotated
// AnnotationRegistryHost with the host of the registry's URL; a scan or an
// install refuses a pull secret whose host is not the registry's (a
// leftover of a deleted registry of the same name and another URL).
const (
	RegistriesNamespace    = Product + "-registries"
	LabelRillRegistry      = APIGroup + "/rill-registry"
	PullSecretPrefix       = Product + "-pull-"
	PullSecretSuffix       = "-pull"
	AnnotationRegistryHost = APIGroup + "/registry-host"
)

// Credentials. A Credential's long-lived material lives in a Secret in
// CredentialsNamespace, which the console writes (never reads) and only
// the broker (BrokerName, in SystemNamespace) reads. A pod of a node with
// credentials proves itself to the broker with a projected service-account
// token of audience BrokerAudience at BrokerTokenPath; the operator tells
// its shim the broker's address in EnvBrokerAddr and the node's credential
// kinds and names (never values) in EnvCredentials, as JSON.
const (
	CredentialsNamespace = Product + "-credentials"
	BrokerName           = Product + "-broker"
	BrokerAudience       = Product + "-broker"
	BrokerTokenPath      = "/var/run/secrets/" + Product + "/broker/token"
	EnvCredentials       = EnvPrefix + "CREDENTIALS"
	EnvBrokerAddr        = EnvPrefix + "BROKER_ADDR"
	// The shim writes a node's minted credentials to files for programs
	// that read files: the gcp access token or aws keys to TokensDir/<kind>,
	// a static credential's values to CredentialsDir/<name>/<key>. Both
	// are memory-backed volumes in the pod of a node with credentials.
	TokensDir      = MountDir + "/tokens"
	CredentialsDir = MountDir + "/credentials"
	// The console and `runnel credential` write a Credential's material as
	// the Secret CredentialSecretPrefix+<name> in CredentialsNamespace,
	// labelled LabelCredential=<name>, and point its spec.secretName there.
	CredentialSecretPrefix = "cred-"
	LabelCredential        = APIGroup + "/credential"
)

// BundleStrippedMetadata are the metadata fields taken out of an object of
// a Bundle, by the console before it stores one and by the applier before
// it applies one: those the API server sets, and those that would hand the
// object's lifetime to someone else (owner references, finalizers).
var BundleStrippedMetadata = []string{"resourceVersion", "uid", "managedFields", "creationTimestamp", "generation",
	"selfLink", "deletionTimestamp", "deletionGracePeriodSeconds", "ownerReferences", "finalizers", "generateName"}

// The applier's one HTTP port (its --bind-address default), serving the
// metrics and the probes at ApplierHealthzPath and ApplierReadyzPath; the
// console's applier Deployment points its container port and probes there.
const (
	ApplierPort        = 8080
	ApplierHealthzPath = "/healthz"
	ApplierReadyzPath  = "/readyz"
)

// The console's UI and API listener: on the pod's loopback only, at
// ConsoleUIPort (never a Service port); every request needs the bearer
// token held in the Secret ConsoleTokenSecret (in SystemNamespace) under
// ConsoleTokenKey, mounted into the console's pod at ConsoleTokenFile.
const (
	ConsoleUIPort      = 8081
	ConsoleTokenSecret = ConsoleName
	ConsoleTokenKey    = "token"
	ConsoleTokenFile   = "/var/run/" + ConsoleName + "/" + ConsoleTokenKey
)

// How the console reaches the coordinator's read and queue APIs: at
// ConsoleCoordinatorURL (the Service, under the name its certificate
// holds), as its own service account, with a projected token of the
// audience TokenAudience at ConsoleCoordinatorTokenFile, trusting the CA
// bundle of CABundleConfigMap in the system namespace, projected at
// ConsoleCAFile. Both files share the volume of ConsoleTokenFile. In each
// environment namespace the console binds StreamReaderRole and
// QueuePusherRole to itself.
const (
	ConsoleCoordinatorURL       = "https://" + CoordinatorServerName + ":8045" // APIPort
	ConsoleCoordinatorTokenFile = "/var/run/" + ConsoleName + "/coordinator-token"
	ConsoleCAFile               = "/var/run/" + ConsoleName + "/ca/" + CABundleKey
)

// How the broker sends its mint audits to the run history: to the
// coordinator's API at BrokerCoordinatorURL, as its own service account,
// with a projected token of the audience TokenAudience at
// BrokerCoordinatorTokenFile, trusting the CA bundle of CABundleConfigMap
// projected at BrokerCAFile.
const (
	BrokerCoordinatorURL       = ConsoleCoordinatorURL
	BrokerCoordinatorTokenFile = "/var/run/" + BrokerName + "/coordinator-token"
	BrokerCAFile               = "/var/run/" + BrokerName + "/ca/" + CABundleKey
)

// The platform connector. `runnel install` enrols the cluster with a
// hosted platform at PlatformEnrolPath and writes the Secret PlatformSecret
// in SystemNamespace, holding the platform's URL, the cluster's id and its
// credential under PlatformKeyURL, PlatformKeyCluster and
// PlatformKeyCredential; the console only reads it (get by name), then
// dials out to PlatformConnectPath, sending its version in
// HeaderConsoleVersion. Requests the platform relays over the tunnel name
// the platform's user in HeaderPlatformUser.
const (
	PlatformSecret        = Product + "-platform"
	PlatformKeyURL        = "url"
	PlatformKeyCluster    = "cluster"
	PlatformKeyCredential = "credential"
	PlatformEnrolPath     = "/agent/enrol"
	PlatformConnectPath   = "/agent/connect"
	HeaderConsoleVersion  = "X-Runnel-Console-Version"
	HeaderPlatformUser    = "X-Runnel-Platform-User"
)

// The console's project controller: the finalizer it holds on a Project
// until every environment namespace is gone, the Lease its replicas elect
// their leader with (in SystemNamespace), and the ClusterRoles it binds in
// an environment namespace besides EnvironmentOperatorRole and
// EnvironmentCoordinatorRole, each RoleBinding named ConsoleBinding(role).
// PullSecretReaderRole lets the operator read pull secrets (get only),
// PullSecretWriterRole create and update its PullSecretPrefix copies of
// registry pull secrets (held to those by OperatorPullSecretsPolicy),
// ApplierRole is
// what the applier may do in its namespace, ConsoleSecretsRole what the
// console may do with the namespace's Secrets, ConsoleReaderRole what it
// reads there besides Runnel's kinds (pod lists and pod logs). It also
// binds StreamReaderRole and QueuePusherRole to the console, for its calls
// of the coordinator.
const (
	EnvironmentsFinalizer = APIGroup + "/environments"
	ConsoleLeaderLease    = ConsoleName
	PullSecretReaderRole  = Product + "-pull-secret-reader"
	PullSecretWriterRole  = Product + "-pull-secret-writer"
	ApplierRole           = ApplierName
	ConsoleSecretsRole    = ConsoleName + "-secrets"
	ConsoleReaderRole     = ConsoleName + "-reader"
	// AnnotationRemoving marks the Bundle of an environment being removed,
	// emptied by the console at the next revision.
	AnnotationRemoving = APIGroup + "/removing"
	// ConsoleBindingSuffix ends the name of every RoleBinding the console
	// makes in an environment namespace; such names are reserved to it
	// there, so that a binding a person makes (often named after its
	// ClusterRole, as the docs show) is never taken over.
	ConsoleBindingSuffix = "." + ConsoleName
)

// ConsoleBinding is the name of the console's RoleBinding to the
// ClusterRole role in an environment namespace.
func ConsoleBinding(role string) string { return role + ConsoleBindingSuffix }

// The console's API: the Runs and Secrets it makes carry LabelManagedBy
// with the value ConsoleName. It holds no read right on the Secrets of an
// environment (only on PlatformSecret, in SystemNamespace), so it
// records the names of the Secrets it made in an environment in
// AnnotationConsoleSecrets on the environment's Bundle (comma-separated,
// sorted), and replaces or deletes only those, while they carry
// LabelManagedBy. It refuses Secret names
// starting with ReservedSecretPrefix, kept for Runnel's own.
const (
	LabelManagedBy           = APIGroup + "/managed-by"
	AnnotationConsoleSecrets = APIGroup + "/console-secrets"
	ReservedSecretPrefix     = Product + "-"
)

// AnnotationLayout on a Pipeline holds the console canvas's node
// positions: a JSON object {"<nodeId>": {"x": n, "y": n}} of at most
// MaxLayoutBytes. The operator ignores it. A console write of a Pipeline
// that leaves it out keeps the stored value; one that sets it to {}
// removes it.
const (
	AnnotationLayout = APIGroup + "/layout"
	MaxLayoutBytes   = 64 << 10
)

// EnvPodNamespace is the environment variable the applier's Deployment
// sets from the pod's own namespace (the downward API); the applier's
// --namespace defaults to it.
const EnvPodNamespace = "POD_NAMESPACE"

// The recommended Kubernetes labels Runnel sets on its own workloads.
const (
	LabelAppName = "app.kubernetes.io/name"
	LabelPartOf  = "app.kubernetes.io/part-of"
)

// Paths inside a node pod, under MountDir.
const (
	ShimPath   = MountDir + "/bin/shim"
	ConfigFile = MountDir + "/config.json"
	TokenDir   = MountDir + "/token"
	TokenFile  = TokenDir + "/token"
	CADir      = MountDir + "/ca"
	CAFile     = CADir + "/" + CABundleKey
)

// The shim binary inside the shim image, and its subcommand that copies
// it to ShimPath.
const (
	ShimBinary         = "/" + Product + "-shim"
	ShimInstallCommand = "install"
)

// Container names in a node pod.
const (
	NodeContainer     = "node"
	ShimInitContainer = "shim-install"
)

// The read API of the coordinator: its URL prefix, the response headers of
// a stream read, the RBAC subresource of a Run a caller needs (verb get)
// and the ClusterRole deploy/base ships that grants it.
const (
	ReadAPIPrefix      = "/read/v1"
	HeaderReleased     = "Runnel-Released"
	HeaderSealed       = "Runnel-Sealed"
	HeaderHeadEnd      = "Runnel-Head-End" // the console's byte range: where a kept head ended it
	RunResource        = "runs"
	StreamsSubresource = "streams"
	StreamReaderRole   = Product + "-stream-reader"
	// ModeParallel is the mode the read API's stream list shows for the
	// ports of a parallel node; it is not a stream mode.
	ModeParallel = "parallel"
)

// Queues: the RBAC resource and subresource of a Queue (a caller pushes
// and reads items with verbs on queues/items), the URL prefixes of the
// coordinator's queue API and of its dispatch API (which the operator
// calls), and the port both are served on.
const (
	QueueResource         = "queues"
	QueueItemsSubresource = "items"
	QueueAPIPrefix        = "/queue/v1"
	DispatchAPIPrefix     = "/dispatch/v1"
	APIPort               = 8045
)

// Labels and annotations on the Runs a queue starts, the dispatcher's
// finalizer (on a Queue and on its Runs), and the ClusterRoles deploy/base
// ships for queues: the pusher creates and reads items, the admin also
// updates and deletes them. AnnotationQueueTimeout marks a Run the
// dispatcher cancelled for exceeding the queue's itemTimeout, so that it
// is told from a person's cancel. AnnotationQueueLife names the life of
// the item the Run's attempt belongs to (queue.Attempt.Life): attempt
// numbers restart in each life, and the Run's name does not carry it.
const (
	LabelQueue             = APIGroup + "/queue"
	LabelQueueUID          = APIGroup + "/queue-uid"
	LabelQueueItem         = APIGroup + "/queue-item"
	AnnotationQueueAttempt = APIGroup + "/queue-attempt"
	AnnotationQueueTry     = APIGroup + "/queue-try"
	AnnotationQueueLife    = APIGroup + "/queue-life"
	AnnotationQueueTimeout = APIGroup + "/queue-timeout"
	QueueFinalizer         = APIGroup + "/queue-dispatch"
	QueuePusherRole        = Product + "-queue-pusher"
	QueueAdminRole         = Product + "-queue-admin"
)

// Schedules: the RBAC resource of a Schedule, and the labels and the
// annotation on the Runs a Schedule starts: the Schedule's name and UID, and
// the fire time the Run is for, in RFC 3339, UTC. A Schedule puts no
// finalizer and no owner reference on its Runs.
const (
	ScheduleResource        = "schedules"
	LabelSchedule           = APIGroup + "/schedule"
	LabelScheduleUID        = APIGroup + "/schedule-uid"
	AnnotationScheduledTime = APIGroup + "/scheduled-time"
)

// Notifiers: the RBAC resource of a Notifier; the annotation the console
// sets on a Notifier to ask the operator for a test delivery (its value a
// token, answered in status.lastTest; the Bundle may not carry it); the
// annotation the queue dispatcher sets on the Run of an item that ended for
// good (queue.StateDone or queue.StateFailed), without which a queue
// item's Run is never reported; and the operator flag, for tests only, that
// lets Notifiers call any address over http or https.
const (
	NotifierResource         = "notifiers"
	AnnotationTestDelivery   = APIGroup + "/test-delivery"
	AnnotationQueueItemState = APIGroup + "/queue-item-state"
	NotifyAnyAddressFlag     = "notify-allow-any-address-for-tests"
)

// HistoryFinalizer is on every Run: the operator holds a Run's deletion
// until its final run record is stored in the run history, or until it
// gives up on it.
const HistoryFinalizer = APIGroup + "/history"

// Run history: StartedViaLabel on a Run says what created it, one of the
// StartedVia values; the run record's startedBy.via. A Run without it is
// told by its queue labels, its spec.parentRun or LabelManagedBy, else
// taken as made with kubectl. StartedViaCron is set by the Schedule
// controller on the Runs a Schedule starts.
const (
	StartedViaLabel   = APIGroup + "/started-via"
	StartedViaConsole = "console"
	StartedViaMCP     = "mcp"
	StartedViaCLI     = "cli"
	StartedViaQueue   = "queue"
	StartedViaRun     = "run"
	StartedViaKubectl = "kubectl"
	StartedViaCron    = "cron"
)

// Coordinator membership: each coordinator replica holds one Lease in
// SystemNamespace, named after its pod, labelled LabelMember "true" and
// annotated with the addresses other replicas redirect to and the
// capabilities it has (AnnotationCaps, comma-separated).
const (
	LabelMember        = APIGroup + "/coordinator-member"
	AnnotationShimAddr = APIGroup + "/shim-addr"
	AnnotationAPIAddr  = APIGroup + "/api-addr"
	AnnotationCaps     = APIGroup + "/caps"
)

// The terminal phases of a Run (v1alpha1.RunPhase), which the release of a
// run at the coordinator names.
const (
	PhaseSucceeded = "Succeeded"
	PhaseFailed    = "Failed"
	PhaseCancelled = "Cancelled"
)

// Capabilities a coordinator announces to the membership (member.Member.Caps).
const (
	// CapTrim: the coordinator records the attempts of checkpoint-mode
	// nodes and orders checkpoints by attempt, so objects may be deleted
	// while a run is in progress on rules that rely on it (old
	// checkpoints; trimming).
	CapTrim = "trim"
	// CapBase: the coordinator is the one kept beside the operator for
	// what must work while no machine runs pipelines (the queue API, the
	// sweeps). It owns a run only while no member without CapBase is
	// there; see member.View.RunOwner.
	CapBase = "base"
)

// CoordinatorLeasePolicy is the ValidatingAdmissionPolicy, and its
// binding, that confines the coordinator's writes in SystemNamespace to
// Leases labelled LabelMember "true" and named with CoordinatorPodPrefix,
// and HistoryCompactorLease.
const CoordinatorLeasePolicy = CoordinatorName + "-leases"

// HistoryCompactorLease is the Lease in SystemNamespace that the
// coordinator replicas elect the one that compacts history with
// (CoordinatorLeasePolicy lets them write it, unlabelled).
const HistoryCompactorLease = Product + "-history-compactor"

// ConsoleNamespaceGuard is the ValidatingAdmissionPolicy, and its binding,
// that reserves LabelOwnerProject and LabelOwnerEnvironment on Namespaces
// to the console's service account and lets that account change or delete
// only Namespaces labelled LabelOwnerProject. The console finds leftover
// namespaces by those labels only while both objects exist.
const ConsoleNamespaceGuard = ConsoleName + "-namespace-guard"

// ConsoleScopePolicy is the ValidatingAdmissionPolicy, and its binding,
// that confines the console's writes of RoleBindings, ServiceAccounts,
// Deployments and Bundles to namespaces labelled LabelOwnerProject, and its
// RoleBindings to the ones the project controller makes.
const ConsoleScopePolicy = ConsoleName + "-scope"

// OperatorPullSecretsPolicy is the ValidatingAdmissionPolicy, and its
// binding, that confines the operator's creates and updates of Secrets in
// environment namespaces (granted by PullSecretWriterRole) to its copies of
// registry pull secrets: named with PullSecretPrefix and labelled
// LabelRillRegistry (on update, labelled so before).
const OperatorPullSecretsPolicy = OperatorName + "-pull-secrets"

// Pod Security admission: the console labels every environment namespace
// to enforce PodSecurityBaseline at PodSecurityLatest, and leaves
// PodSecurityRestricted, which is stricter, in place.
const (
	LabelPodSecurityEnforce        = "pod-security.kubernetes.io/enforce"
	LabelPodSecurityEnforceVersion = "pod-security.kubernetes.io/enforce-version"
	PodSecurityBaseline            = "baseline"
	PodSecurityRestricted          = "restricted"
	PodSecurityLatest              = "latest"
)

// NetworkPolicies in SystemNamespace: one that denies all ingress to every
// pod, one that lets project namespaces and the operator reach the
// coordinator (and scrapers its metrics port), one that lets scrapers reach
// the operator's metrics port, and, in deploy/dev only, one that lets the
// coordinator reach the development MinIO.
const (
	DefaultDenyIngressPolicy = "default-deny-ingress"
	CoordinatorNetworkPolicy = "coordinator"
	DevStoreNetworkPolicy    = "minio"
	// OperatorNetworkPolicy admits scrapers to the operator's metrics port.
	OperatorNetworkPolicy = "operator"
	// BrokerNetworkPolicy admits the pods of environment namespaces to the
	// broker's BrokerPort, and scrapers to its BrokerMetricsPort.
	BrokerNetworkPolicy = "broker"
)

// The broker's ports: mints (HTTPS, or HTTP with --plaintext) and its
// Prometheus endpoint (plain HTTP).
const (
	BrokerPort        = 8443
	BrokerMetricsPort = 9090
)

// RunPodsPolicy is the ValidatingAdmissionPolicy, and its binding, that
// lets only the operator make a pod of a Run in an environment namespace:
// a pod with an owner reference to a Run, or labelled
// LabelRunUID. The broker and the coordinator trust those to name a pod's
// Run.
const RunPodsPolicy = Product + "-run-pods"

// Metrics: the path of a Prometheus endpoint, and the label LabelScrape
// with the value ScrapeEnabled on a Namespace, which lets its pods reach
// the metrics ports in SystemNamespace (NetworkPolicies
// CoordinatorNetworkPolicy and OperatorNetworkPolicy).
const (
	MetricsPath   = "/metrics"
	LabelScrape   = APIGroup + "/scrape"
	ScrapeEnabled = "enabled"
)

// Features a shim lists in its HELLO and a coordinator in its HELLO_ACK:
// each side uses a frame or behaviour of a feature only when the other
// listed it. FeatureStats: the STATS frame. FeatureFailedAck: the
// coordinator answers BATCH_FAILED with BATCH_FAILED_ACK once the failure
// record is stored, and the shim waits for it. FeatureGiveBack: the shim
// may send GIVE_BACK to return a lease without a failure. FeatureLost: the
// shim stops for good on ERROR{lost} (data the node needs is gone from the
// store); a shim without it is sent ERROR{protocol} instead.
// FeatureHistory: the shim sends its program's log lines (LOG) and its
// container's resource samples (SAMPLE) for the run's history.
const (
	FeatureStats     = "stats"
	FeatureFailedAck = "failed-ack"
	FeatureGiveBack  = "give-back"
	FeatureLost      = "lost"
	FeatureHistory   = "history"
)

// Extension metrics: the metric control messages of a node's program, which
// the shim sums up and reports in STATS. No instrument is ever named after
// what a pod sends: a counter adds to ExtCounterMetric and a gauge sets
// ExtGaugeMetric, each with the node's labels plus LabelExtName, the name
// reduced to [a-z0-9_] and cut to MaxExtNameBytes. The coordinator keeps at
// most MaxExtMetricNames names per namespace, pipeline and node and counts
// the values it cannot keep, as the shim reports its own under
// ExtDroppedName, in ExtDroppedMetric. The metric names are the
// OpenTelemetry ones: Prometheus shows the counters with _total
// (runnel_ext_counter_total, runnel_ext_dropped_total) and the gauge as
// runnel_ext_gauge.
const (
	ExtCounterMetric  = Product + "_ext_counter"
	ExtGaugeMetric    = Product + "_ext_gauge"
	ExtDroppedMetric  = Product + "_ext_dropped"
	LabelExtName      = "name"
	ExtDroppedName    = "dropped"
	MaxExtMetricNames = 64
	MaxExtNameBytes   = 64
	// ExtCounter and ExtGauge are the kinds of an extension metric.
	ExtCounter = "counter"
	ExtGauge   = "gauge"
)

// Instrumentation scopes of the coordinator's meters: the process's own
// instruments live on MeterScopeProcess; every instrument labelled with a
// namespace exists once per namespace, on MeterScopeNamespacePrefix plus
// the namespace, so that the series limit of the metrics SDK is a budget of
// each namespace rather than one all namespaces share.
const (
	MeterScopeProcess         = APIGroup + "/" + Product
	MeterScopeNamespacePrefix = APIGroup + "/namespace/"
)

// The operator's metrics, by their OpenTelemetry names; the Prometheus
// endpoint adds the unit and _total suffixes (runnel_node_restarts_total,
// runnel_operator_coordinator_requests_total,
// runnel_operator_coordinator_request_duration_seconds,
// runnel_operator_status_interval_seconds,
// runnel_operator_queue_leases_total, runnel_operator_queue_runs_created_total,
// runnel_history_lost_total, runnel_operator_cost_minutes_total).
// RunsMetric, NodeRestartsMetric, ReplicasMetric, QueueLeasesMetric and
// QueueRunsCreatedMetric are labelled with a namespace; the others are the
// process's own.
const (
	RunsMetric                = Product + "_runs"          // gauge: Runs by LabelNamespace and LabelPhase
	NodeRestartsMetric        = Product + "_node_restarts" // counter: restarts of node attempts
	ReplicasMetric            = Product + "_replicas"      // gauge: replica pods of a parallel node, by LabelState
	CoordinatorRequestsMetric = Product + "_operator_coordinator_requests"
	CoordinatorRequestMetric  = Product + "_operator_coordinator_request_duration"
	StatusIntervalMetric      = Product + "_operator_status_interval"
	QueueLeasesMetric         = Product + "_operator_queue_leases"       // counter: lease calls answered, by LabelNamespace and LabelQueue
	QueueRunsCreatedMetric    = Product + "_operator_queue_runs_created" // counter: Runs the dispatcher created, by LabelNamespace and LabelQueue
	HistoryLostMetric         = Product + "_history_lost"                // counter: Runs whose final record the operator gave up on
	// CostMinutesMetric counts the minutes the cost meter posted, by
	// MetricLabelOutcome: recorded, or dropped after its retries
	// (runnel_operator_cost_minutes_total).
	CostMinutesMetric = Product + "_operator_cost_minutes"
	// HistoryDroppedMetric is the coordinator's: log and sample chunks
	// it dropped (queue full, or the write failed after its retries), by
	// MetricLabelKind (runnel_history_dropped_total).
	HistoryDroppedMetric = Product + "_history_dropped"
	// SpansDroppedMetric is every process's: spans of a run's trace not
	// kept in the run history (the history export refused their batch, or
	// the history's writer refused them), by MetricLabelComponent, the
	// process's service name (runnel_spans_dropped_total).
	SpansDroppedMetric = Product + "_spans_dropped"

	// Label keys of the operator's metrics.
	MetricLabelNamespace = "namespace"
	MetricLabelPipeline  = "pipeline"
	MetricLabelNode      = "node"
	MetricLabelPhase     = "phase"
	MetricLabelCounted   = "counted"
	MetricLabelReason    = "reason"
	MetricLabelState     = "state"
	MetricLabelCall      = "call"
	MetricLabelOutcome   = "outcome"
	MetricLabelQueue     = "queue"
	MetricLabelComponent = "component"
)

// The broker's metric, by its OpenTelemetry name (Prometheus:
// runnel_broker_mints_total), labelled with the credential kind and an
// outcome of BrokerOutcomeOK, BrokerOutcomeRefused or BrokerOutcomeError;
// the reason of a refusal or an error is in the audit line only.
const (
	BrokerMintsMetric    = Product + "_broker_mints"
	MetricLabelKind      = "kind"
	BrokerOutcomeOK      = "ok"
	BrokerOutcomeRefused = "refused"
	BrokerOutcomeError   = "error"
)

// The broker's count of the mint audits it did not send to the run
// history (Prometheus: runnel_broker_mints_dropped_total), labelled
// MetricLabelReason: BrokerDropFull (its queue was full) or
// BrokerDropFailed (the coordinator did not take them).
const (
	BrokerMintsDroppedMetric = Product + "_broker_mints_dropped"
	BrokerDropFull           = "full"
	BrokerDropFailed         = "failed"
	// BrokerDropRefusedFull: the separate, smaller queue of the refused
	// and failed mints of callers that proved who they are was full.
	BrokerDropRefusedFull = "refused_full"
)

// The broker's count of mint requests refused before it knew who asks
// (Prometheus: runnel_broker_mint_refusals_total): a body it could not
// read (BrokerRefusalBadRequest) or a token it did not accept
// (BrokerRefusalUnauth), labelled MetricLabelReason. No mint audit is
// kept for them, only this count and a rate-limited audit line.
const (
	BrokerMintRefusalsMetric = Product + "_broker_mint_refusals"
	BrokerRefusalBadRequest  = "bad_request"
	BrokerRefusalUnauth      = "unauthenticated"
)

// The service names a process reports its telemetry under.
const (
	CoordinatorService = CoordinatorName
	OperatorService    = OperatorName
	BrokerService      = BrokerName
)

// CoordinatorPodPrefix starts the name of every pod of the coordinator's
// Deployment and of the DaemonSet WorkerCoordinatorName, and so of every membership Lease: CoordinatorLeasePolicy lets
// the coordinator write only Leases named with it.
const CoordinatorPodPrefix = CoordinatorName + "-"

// Traces: the names of the spans and span events the operator and the
// coordinator emit, and the keys of their attributes. A run's trace has one
// SpanRun, a SpanNodeAttempt per pod of a node attempt under it, and a
// SpanSession per accepted HELLO under its attempt's span, with the events
// EventBatchFailed and EventLeaseLapsed.
const (
	SpanRun          = "run"
	SpanNodeAttempt  = "node attempt"
	SpanSession      = "session"
	EventBatchFailed = "batch failed"
	EventLeaseLapsed = "lease lapsed"

	TraceAttrNamespace      = "namespace"
	TraceAttrPipeline       = "pipeline"
	TraceAttrRun            = "run"
	TraceAttrNode           = "node"
	TraceAttrSlot           = "slot" // -1 for a node that is not parallel
	TraceAttrAttempt        = "attempt"
	TraceAttrExitCode       = "exit_code"
	TraceAttrReason         = "reason"
	TraceAttrCounted        = "counted"
	TraceAttrPhase          = "phase"
	TraceAttrMessage        = "message"
	TraceAttrBytesReceived  = "bytes_received"
	TraceAttrBytesDelivered = "bytes_delivered"
	TraceAttrBatch          = "batch" // the input offset a batch starts at
	// TraceAttrEventsDropped counts the events a span let go beyond the
	// most it keeps; absent when it let none go.
	TraceAttrEventsDropped = "events_dropped"
	// TraceAttrErrorType and TraceAttrErrorMessage are on a failed span
	// only: the kind of its failure ("error" when none is more precise)
	// and, when there is one, what it said (OpenTelemetry's error.type;
	// error.message as the span's status description also carries it).
	TraceAttrErrorType    = "error.type"
	TraceAttrErrorMessage = "error.message"
)
