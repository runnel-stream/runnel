// Package pipeline turns a pipeline spec, plus what the registry said about
// each node's image, into the resolved topology a run is frozen with.
package pipeline

import (
	"encoding/json"
	"fmt"
	"slices"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/params"
)

// Node categories a descriptor may declare. ParseDescriptor returns one of
// these words in Descriptor.Category.
const (
	CategorySource    = "source"
	CategoryTransform = "transform"
	CategorySink      = "sink"
)

// The old names of the categories. In a label the old words extractor,
// transformer and loader are still accepted and normalised to the new ones.
//
// Deprecated: use CategorySource, CategoryTransform and CategorySink.
const (
	CategoryExtractor   = CategorySource
	CategoryTransformer = CategoryTransform
	CategoryLoader      = CategorySink
)

// categoryWords maps every category word a label may carry to the word
// ParseDescriptor returns.
var categoryWords = map[string]string{
	CategorySource: CategorySource, CategoryTransform: CategoryTransform, CategorySink: CategorySink,
	"extractor": CategorySource, "transformer": CategoryTransform, "loader": CategorySink,
}

// Credential kinds a rill may need.
const (
	NeedGCP    = "gcp"
	NeedAWS    = "aws"
	NeedStatic = "static"
)

// Limits on a descriptor label.
const (
	// MaxDocsBytes bounds the docs field (a Markdown README).
	MaxDocsBytes = 64 << 10
	// MaxDescriptorBytes bounds the label as a whole.
	MaxDescriptorBytes = 256 << 10
)

// Need is one credential kind a rill uses.
type Need struct {
	Kind string `json:"kind"` // gcp|aws|static
	// Name is the label shown in the credentials panel.
	Name     string `json:"name,omitempty"`
	Optional bool   `json:"optional,omitempty"`
	// Scopes are OAuth scopes; only for gcp.
	Scopes []string `json:"scopes,omitempty"`
	// Permissions are IAM actions and resources; only for aws.
	Permissions *AWSPermissions `json:"permissions,omitempty"`
}

// AWSPermissions is what an aws need asks of its credential.
type AWSPermissions struct {
	Actions   []string `json:"actions,omitempty"`
	Resources []string `json:"resources,omitempty"`
}

// CloneNeeds returns a copy of needs that shares no memory with it.
func CloneNeeds(needs []Need) []Need {
	if needs == nil {
		return nil
	}
	out := make([]Need, len(needs))
	for i, n := range needs {
		out[i] = n
		out[i].Scopes = slices.Clone(n.Scopes)
		if n.Permissions != nil {
			out[i].Permissions = &AWSPermissions{
				Actions:   slices.Clone(n.Permissions.Actions),
				Resources: slices.Clone(n.Permissions.Resources),
			}
		}
	}
	return out
}

// Descriptor is the JSON an image prints for `describe` and carries in the
// OCI label names.DescriptorLabel.
type Descriptor struct {
	Name     string `json:"name"`
	Version  string `json:"version"`
	Category string `json:"category"` // source|transform|sink
	// Title, Description (one line), Docs (Markdown, at most MaxDocsBytes)
	// and Icon (a name from the console's icon set) present a rill.
	Title       string `json:"title,omitempty"`
	Description string `json:"description,omitempty"`
	Docs        string `json:"docs,omitempty"`
	Icon        string `json:"icon,omitempty"`
	// Needs lists the credential kinds the rill uses.
	Needs []Need `json:"needs,omitempty"`
	// Network is true when the rill calls out of the cluster.
	Network bool `json:"network,omitempty"`
	// SharedMemory is true when the rill needs shared memory (/dev/shm)
	// beyond the container runtime's 64 MiB.
	SharedMemory bool `json:"sharedMemory,omitempty"`
	// Input is nil for sources.
	Input          *v1.PortSpec    `json:"input,omitempty"`
	Outputs        []v1.Output     `json:"outputs,omitempty"`
	DynamicOutputs bool            `json:"dynamicOutputs,omitempty"`
	Recovery       v1.RecoveryMode `json:"recovery,omitempty"`
	// Parallel is the image's default parallel block; a node's inline
	// block overrides it field by field. It excludes Recovery.
	Parallel     *v1.Parallel    `json:"parallel,omitempty"`
	ConfigSchema json.RawMessage `json:"configSchema,omitempty"`
}

// ParseDescriptor decodes the value of the names.DescriptorLabel label.
// Unknown fields are ignored; configSchema is kept as raw JSON. A label over
// MaxDescriptorBytes, docs over MaxDocsBytes, an unknown category, need kind
// or recovery mode, scopes on a need that is not gcp, permissions on a need
// that is not aws, a malformed or badly named outputs item, a parallel block
// out of bounds, a recovery mode together with a parallel block, or a
// configSchema over a schema limit or outside the subset
// (params.CheckSchema), is an error. The old category words come back as
// the new ones.
func ParseDescriptor(label string) (*Descriptor, error) {
	if len(label) > MaxDescriptorBytes {
		return nil, fmt.Errorf("image label %s: descriptor is %d bytes, more than the %d allowed",
			names.DescriptorLabel, len(label), MaxDescriptorBytes)
	}
	var d Descriptor
	if err := json.Unmarshal([]byte(label), &d); err != nil {
		return nil, fmt.Errorf("image label %s: invalid descriptor: %w", names.DescriptorLabel, err)
	}
	word, ok := categoryWords[d.Category]
	if !ok {
		return nil, fmt.Errorf("image label %s: category %q is not one of %s, %s, %s",
			names.DescriptorLabel, d.Category, CategorySource, CategoryTransform, CategorySink)
	}
	d.Category = word
	if len(d.Docs) > MaxDocsBytes {
		return nil, fmt.Errorf("image label %s: docs is %d bytes, more than the %d allowed",
			names.DescriptorLabel, len(d.Docs), MaxDocsBytes)
	}
	for i, n := range d.Needs {
		if err := checkNeed(n); err != nil {
			return nil, fmt.Errorf("image label %s: needs[%d]: %w", names.DescriptorLabel, i, err)
		}
	}
	if err := checkRecovery(d.Recovery); err != nil {
		return nil, fmt.Errorf("image label %s: %w", names.DescriptorLabel, err)
	}
	for i, o := range d.Outputs {
		if o.Invalid != "" {
			return nil, fmt.Errorf("image label %s: outputs[%d]: %s", names.DescriptorLabel, i, o.Invalid)
		}
		if !ValidPortName(o.Name) {
			return nil, fmt.Errorf("image label %s: outputs[%d]: port %q is not a valid port name (%s)",
				names.DescriptorLabel, i, o.Name, PortNamePattern)
		}
	}
	if d.Parallel != nil {
		if d.Recovery != "" {
			return nil, fmt.Errorf("image label %s: recovery %q and parallel exclude each other: a parallel node recovers by batch",
				names.DescriptorLabel, d.Recovery)
		}
		if err := checkParallelFields(d.Parallel); err != nil {
			return nil, fmt.Errorf("image label %s: %w", names.DescriptorLabel, err)
		}
	}
	if err := params.CheckSchema(d.ConfigSchema); err != nil {
		return nil, fmt.Errorf("image label %s: configSchema: %w", names.DescriptorLabel, err)
	}
	return &d, nil
}

// checkNeed accepts a known credential kind with only the fields its kind
// takes.
func checkNeed(n Need) error {
	switch n.Kind {
	case NeedGCP, NeedAWS, NeedStatic:
	default:
		return fmt.Errorf("kind %q is not one of %s, %s, %s", n.Kind, NeedGCP, NeedAWS, NeedStatic)
	}
	if len(n.Scopes) > 0 && n.Kind != NeedGCP {
		return fmt.Errorf("scopes are only for kind %s, not %s", NeedGCP, n.Kind)
	}
	if n.Permissions != nil && n.Kind != NeedAWS {
		return fmt.Errorf("permissions are only for kind %s, not %s", NeedAWS, n.Kind)
	}
	return nil
}

// checkRecovery accepts the empty mode (meaning "not stated") and the known
// modes.
func checkRecovery(m v1.RecoveryMode) error {
	switch m {
	case "", v1.RecoveryReplay, v1.RecoveryCheckpoint, v1.RecoveryAtomic:
		return nil
	}
	return fmt.Errorf("recovery %q is not one of %s, %s, %s",
		m, v1.RecoveryReplay, v1.RecoveryCheckpoint, v1.RecoveryAtomic)
}

// NodeNeeds are the credential kinds node needs: its descriptor's needs
// (desc may be nil), then its inline needs. An inline need of a kind the
// descriptor declares replaces that need's scopes, permissions and
// optional (and its name, when it gives one); other inline needs are
// added in their order. The operator resolves credentials for these; the
// console warns of broad ones.
func NodeNeeds(node v1.Node, desc *Descriptor) []Need {
	var out []Need
	if desc != nil {
		out = CloneNeeds(desc.Needs)
	}
	for _, in := range node.Needs {
		need := Need{Kind: in.Kind, Name: in.Name, Optional: in.Optional, Scopes: slices.Clone(in.Scopes)}
		if p := in.Permissions; p != nil {
			need.Permissions = &AWSPermissions{Actions: slices.Clone(p.Actions), Resources: slices.Clone(p.Resources)}
		}
		i := slices.IndexFunc(out, func(n Need) bool { return n.Kind == in.Kind })
		if i < 0 {
			out = append(out, need)
			continue
		}
		if need.Name == "" {
			need.Name = out[i].Name
		}
		out[i] = need
	}
	return out
}
