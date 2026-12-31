package v1alpha1

import (
	"encoding/json"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/internal/names"
)

// RecoveryMode is how a node continues after its pod dies.
// +kubebuilder:validation:Enum=replay;checkpoint;atomic
type RecoveryMode string

const (
	RecoveryReplay     RecoveryMode = "replay"
	RecoveryCheckpoint RecoveryMode = "checkpoint"
	RecoveryAtomic     RecoveryMode = "atomic"
)

// ProcessMode is how the program of a parallel node takes its batches.
// +kubebuilder:validation:Enum=batch;worker
type ProcessMode string

const (
	// ProcessBatch starts the program once per batch: it reads the batch
	// to EOF and exits.
	ProcessBatch ProcessMode = names.ProcessBatch
	// ProcessWorker keeps one program running across batches; it
	// acknowledges each batch with a control message.
	ProcessWorker ProcessMode = names.ProcessWorker
)

// Parallel makes a node run as up to MaxReplicas interchangeable pods that
// take batches of the node's input. An inline block must set MaxReplicas;
// its other unset fields take their value from the image descriptor, field
// by field, else the default. A node without an inline block takes
// MaxReplicas from the descriptor's block.
type Parallel struct {
	// MaxReplicas is the most pods the node runs at once.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=64
	MaxReplicas int32 `json:"maxReplicas"`

	// BatchBytes is the target size of a batch; default 1Mi, 4Ki to 64Mi.
	// The CRD does not carry this bound (a CEL rule over a quantity in the
	// unbounded nodes list exceeds the API server's cost budget); Resolve
	// enforces it, as it does the bound of ScaleAtBacklog.
	// +optional
	BatchBytes *resource.Quantity `json:"batchBytes,omitempty"`

	// ScaleAtBacklog is the backlog one replica is expected to carry: the
	// node runs ceil(backlog / scaleAtBacklog) replicas. Default 16 ×
	// batchBytes; at least batchBytes.
	// +optional
	ScaleAtBacklog *resource.Quantity `json:"scaleAtBacklog,omitempty"`

	// Process is how the program takes batches; default batch.
	// +optional
	Process ProcessMode `json:"process,omitempty"`

	// BatchTimeout fails a batch that runs longer; default 0, no limit.
	// It is counted in whole seconds, rounded up. A Go duration
	// (DurationPattern).
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^(0|([0-9]+(\.[0-9]+)?(ns|us|µs|μs|ms|s|m|h))+)$`
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="must be a duration that fits in 2562047h"
	// +optional
	BatchTimeout *metav1.Duration `json:"batchTimeout,omitempty"`

	// DrainSeconds is how long a replica told to stop may take to finish
	// its batch; default 30.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	// +optional
	DrainSeconds *int32 `json:"drainSeconds,omitempty"`

	// AnnouncesReady declares that the worker announces {"runnel":"ready"}
	// once its set-up is done (the Go SDK's NewWorker does): a worker that
	// fails before it is ready then counts against the node, not against
	// the batch it was given. Valid only with process worker; default
	// false. Merged like every other field: set inline, true or false, it
	// wins over the descriptor's.
	// +optional
	AnnouncesReady *bool `json:"announcesReady,omitempty"`
}

// PipelineSpec is a reusable pipeline definition.
type PipelineSpec struct {
	// Params is the JSON schema of run parameters.
	// +optional
	Params *apiextensionsv1.JSON `json:"params,omitempty"`

	// Nodes are bounded so that the API server's cost estimate of the
	// per-node CEL rules (credentials) stays within its budget, here and
	// in a Run's frozen copy; no pipeline comes near.
	// +listType=map
	// +listMapKey=id
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=1000
	Nodes []Node `json:"nodes"`

	// +optional
	Edges []Edge `json:"edges,omitempty"`

	// Retention says how long a run's data is kept after it ends (kept
	// when unset), whether consumed input is deleted while it runs, and
	// how much of each output port trimming keeps. It is frozen into the
	// Run with the rest of the spec.
	// +optional
	Retention *Retention `json:"retention,omitempty"`
}

// DurationPattern is the schema pattern of a duration field (the
// kubebuilder markers repeat it): a Go duration (time.ParseDuration) that
// is not negative, such as 0, 90s, 1h30m or 1.5h; 7d is refused. The
// markers add a length limit of 64 and a CEL rule that the value parses as
// a duration, which refuses what would overflow (above 2562047h47m, the
// largest time.Duration).
const DurationPattern = `^(0|([0-9]+(\.[0-9]+)?(ns|us|µs|μs|ms|s|m|h))+)$`

// DefaultRecordBytes is how much of the start of every output port a
// pipeline with retention.trimConsumed keeps when it sets no
// retention.recordBytes: 256 MiB, the recorded data of each port.
const DefaultRecordBytes = 256 << 20

// Retention is what a pipeline's runs keep in the object store.
type Retention struct {
	// AfterEnd is how long a run's data is kept after the run ends. Unset:
	// the data is kept (until retention policies, which come later, delete
	// it). 0 deletes it at the next sweep. A Go duration, not negative
	// (DurationPattern).
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^(0|([0-9]+(\.[0-9]+)?(ns|us|µs|μs|ms|s|m|h))+)$`
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="must be a duration that fits in 2562047h"
	// +optional
	AfterEnd *metav1.Duration `json:"afterEnd,omitempty"`

	// TrimConsumed deletes input every consumer has consumed while the run
	// is in progress; default false.
	// +optional
	TrimConsumed bool `json:"trimConsumed,omitempty"`

	// RecordBytes is how much of the start of every output port trimming
	// keeps: a segment (or a parallel node's batch output) that starts
	// below it is never trimmed, so the first recordBytes of each port
	// stay readable with the run. Default 256Mi (DefaultRecordBytes); 0
	// keeps nothing. Applies only with trimConsumed. A whole number of
	// bytes, not negative (Resolve enforces it).
	// +optional
	RecordBytes *resource.Quantity `json:"recordBytes,omitempty"`
}

// Node is one program of a pipeline; it runs as one pod, or as several when
// it is parallel. It names its program by exactly one of image and rill.
// +kubebuilder:validation:XValidation:rule="!(has(self.image) && has(self.rill))",message="a node has image or rill, not both"
// +kubebuilder:validation:XValidation:rule="has(self.image) || has(self.rill)",message="a node needs image or rill"
type Node struct {
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:MaxLength=32
	ID string `json:"id"`

	// Image is the node's container image. Exactly one of image and rill.
	// +kubebuilder:validation:MinLength=1
	// +optional
	Image string `json:"image,omitempty"`

	// Rill names an installed rill version, <name>@<version>, the version
	// exactly as installed (semver, an optional leading v and pre-release;
	// no ranges, no latest). Its pinned image, entrypoint, cmd and
	// descriptor stand in for the image's. Exactly one of image and rill.
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?@v?\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$`
	// +optional
	Rill string `json:"rill,omitempty"`

	// +optional
	Command []string `json:"command,omitempty"`
	// +optional
	Args []string `json:"args,omitempty"`

	// Config is handed to the program; it may hold parameter placeholders.
	// +optional
	Config *apiextensionsv1.JSON `json:"config,omitempty"`

	// Recovery overrides the mode from the image descriptor. A parallel
	// node has none.
	// +optional
	Recovery RecoveryMode `json:"recovery,omitempty"`

	// Parallel runs the node as several pods that take batches of its
	// input; it overrides, field by field, the block from the image
	// descriptor.
	// +optional
	Parallel *Parallel `json:"parallel,omitempty"`

	// Input declares the input port when the image has no descriptor.
	// +optional
	Input *PortSpec `json:"input,omitempty"`

	// Outputs declares the output ports. Each item is a port name or an
	// object {name, mediaType}.
	// +optional
	Outputs []Output `json:"outputs,omitempty"`

	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`
	// +optional
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`
	// NodeClass names the NodeClass the node's pods run on; it wins over
	// the environment's. A DNS label.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	NodeClass string `json:"nodeClass,omitempty"`

	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// +optional
	ServiceAccountName string `json:"serviceAccountName,omitempty"`
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// Needs declares the credential kinds the node uses, in the shape of a
	// descriptor's needs: an image node's needs, or a rill node's additions
	// to its rill's (an entry of a kind the rill declares replaces its
	// scopes, permissions and optional). One per kind.
	// +kubebuilder:validation:MaxItems=3
	// +listType=map
	// +listMapKey=kind
	// +optional
	Needs []NodeNeed `json:"needs,omitempty"`

	// Credentials names, by kind, the Credential the node gets for that
	// kind; a kind it needs and does not name gets its project's default.
	// Empty: none, not even the project's default.
	// +kubebuilder:validation:MaxProperties=3
	// +kubebuilder:validation:XValidation:rule="self.all(k, k in ['gcp', 'aws', 'static'])",message="credentials keys must be gcp, aws or static"
	// +optional
	Credentials map[string]CredentialName `json:"credentials,omitempty"`

	// SharedMemory gives the program shared memory at /dev/shm beyond the
	// container runtime's 64 MiB, counted against the node's memory limit.
	// Unset: what its rill's descriptor says.
	// +optional
	SharedMemory *bool `json:"sharedMemory,omitempty"`

	// StartAfterInput starts the node's program only when the node's input
	// has ended, and gives it none of it: the edge into the node then says
	// "after", for a program that reads no rows (a dbt run, a query). The
	// node's pod exists from the Run's start and waits. Needs an incoming
	// edge; not for a parallel node.
	// +optional
	StartAfterInput bool `json:"startAfterInput,omitempty"`
}

// CredentialName names a Credential: a DNS label. A type of its own so
// that its markers bound the values of a node's credentials map in the CRD
// (a CEL rule over unbounded map values costs too much per node).
// Empty: none, not even the project's default.
// +kubebuilder:validation:MaxLength=63
// +kubebuilder:validation:Pattern=`^([a-z0-9]([-a-z0-9]*[a-z0-9])?)?$`
type CredentialName string

// PortSpec describes a port declared inline.
type PortSpec struct {
	// +optional
	MediaType string `json:"mediaType,omitempty"`
}

// Output is a declared output port. In JSON it is either a bare string (the
// name) or an object {name, mediaType}.
//
// +kubebuilder:validation:Type=""
// +kubebuilder:pruning:PreserveUnknownFields
type Output struct {
	// The CRD schema of an item is free-form, so the API server accepts any
	// JSON value. Decoding therefore never fails: an item of the wrong shape
	// decodes to an Output whose Invalid says what is wrong, and validation
	// reports it in status. A failed decode would instead break every typed
	// List and Watch of Pipelines. The fields are hidden from the CRD
	// generator (json:"-"); the JSON form is defined by MarshalJSON and
	// UnmarshalJSON alone.

	Name      string `json:"-"`
	MediaType string `json:"-"`

	// Invalid is set when the item had the wrong shape: a short reason that
	// quotes the item, cut to its first maxInvalidQuote bytes.
	Invalid string `json:"-"`

	// raw is the item as received when Invalid is set, so that encoding
	// gives it back unchanged.
	raw []byte `json:"-"`
}

// maxInvalidQuote is how much of a malformed item Invalid quotes.
const maxInvalidQuote = 64

// outputObject is the object form of an Output.
type outputObject struct {
	Name      string `json:"name"`
	MediaType string `json:"mediaType,omitempty"`
}

// MarshalJSON writes a bare string when only the name is set. An invalid
// Output is written as the item it was decoded from (null if it was built in
// code), so decoding the result gives an invalid Output again.
func (o Output) MarshalJSON() ([]byte, error) {
	switch {
	case o.Invalid != "" && o.raw != nil:
		return o.raw, nil
	case o.Invalid != "":
		return []byte("null"), nil
	case o.MediaType == "":
		return json.Marshal(o.Name)
	default:
		return json.Marshal(outputObject{Name: o.Name, MediaType: o.MediaType})
	}
}

// UnmarshalJSON accepts a non-empty string, or an object with a non-empty
// string name and an optional string mediaType. Anything else decodes to an
// Output with Invalid set; it never returns an error for valid JSON.
func (o *Output) UnmarshalJSON(data []byte) error {
	if out, ok := decodeOutput(data); ok {
		*o = out
		return nil
	}
	*o = Output{
		Invalid: "output must be a port name or an object {name, mediaType}, got " + quoteItem(data),
		raw:     append([]byte(nil), data...),
	}
	return nil
}

func decodeOutput(data []byte) (Output, bool) {
	var name string
	if err := json.Unmarshal(data, &name); err == nil {
		return Output{Name: name}, name != ""
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return Output{}, false
	}
	var out Output
	for key, value := range fields {
		var s string
		if err := json.Unmarshal(value, &s); err != nil {
			return Output{}, false
		}
		switch key {
		case "name":
			out.Name = s
		case "mediaType":
			out.MediaType = s
		default:
			return Output{}, false
		}
	}
	return out, out.Name != ""
}

func quoteItem(data []byte) string {
	s := strings.TrimSpace(string(data))
	if len(s) > maxInvalidQuote {
		s = strings.ToValidUTF8(s[:maxInvalidQuote], "") + "..."
	}
	return s
}

// Edge connects an output port of one node to the input of another.
type Edge struct {
	From string `json:"from"`

	// +kubebuilder:default=output
	// +optional
	Port string `json:"port,omitempty"`

	To string `json:"to"`

	// LagLimit caps how far the consumer may fall behind. Absent means the
	// coordinator default; "0" means unlimited.
	// +optional
	LagLimit *resource.Quantity `json:"lagLimit,omitempty"`
}

// PipelineStatus reports whether the pipeline is valid.
type PipelineStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions holds the condition of type "Valid".
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// ConditionValid is the PipelineStatus condition that reports validation.
const ConditionValid = "Valid"

// Pipeline is a reusable pipeline definition.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
type Pipeline struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PipelineSpec   `json:"spec"`
	Status PipelineStatus `json:"status,omitempty"`
}

// PipelineList is a list of Pipelines.
// +kubebuilder:object:root=true
type PipelineList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Pipeline `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Pipeline{}, &PipelineList{})
}
