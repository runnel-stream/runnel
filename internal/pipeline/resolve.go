package pipeline

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

const (
	// DefaultPort is the output port of a node that declares none, and the
	// port an edge reads when it names none.
	DefaultPort = "output"
	// AnyMediaType is compatible with every media type.
	AnyMediaType = "*/*"
	// NDJSONMediaType is LF-terminated records, the only data besides
	// AnyMediaType a parallel node takes.
	NDJSONMediaType = "application/x-ndjson"
)

// Bounds and defaults of a parallel block.
const (
	minReplicas          = names.ParallelMinReplicas
	maxReplicas          = names.ParallelMaxReplicas
	minBatchBytes        = names.ParallelMinBatchBytes
	maxBatchBytes        = names.ParallelMaxBatchBytes
	defaultBatchBytes    = 1 << 20
	scaleAtBacklogFactor = 16 // default scaleAtBacklog = factor × batchBytes
	maxDrainSeconds      = 3600
	defaultDrainSeconds  = 30
	maxBatchTimeout      = names.ParallelMaxBatchTimeoutSeconds * time.Second
	// defaultLagLimit is the coordinator's lag limit of an edge that sets
	// none; the edge into a parallel node gets at least this.
	defaultLagLimit = 1 << 30
)

// ImageInfo is what the registry told us about a node's image; nil when the
// node is fully declared inline and no lookup was made.
type ImageInfo struct {
	Pinned          string // repo@sha256:…
	Entrypoint, Cmd []string
	Descriptor      *Descriptor // nil: image has no label
	// Size is the image's compressed size as its manifest declares it
	// (config and layers), in bytes; 0 when not known.
	Size int64
}

// NeedsImage reports whether resolving n needs its image looked up in a
// registry: true unless command, outputs, and recovery or parallel are all
// set inline. A rill node never does: its installed Rill version carries
// the pinned image, entrypoint, cmd and descriptor.
func NeedsImage(n v1.Node) bool {
	if n.Rill != "" {
		return false
	}
	return len(n.Command) == 0 || (n.Recovery == "" && n.Parallel == nil) || len(n.Outputs) == 0
}

// Resolve computes the resolved node list of spec, in spec order. images is
// keyed by node id; a missing or nil entry means no lookup was made, which
// a rill node must not have (its entry is its installed version). The
// error names the first offending node or edge, nodes before edges.
func Resolve(spec v1.PipelineSpec, images map[string]*ImageInfo) ([]v1.ResolvedNode, error) {
	views, err := nodeViews(spec, func(n v1.Node) (nodeView, error) {
		info := images[n.ID]
		if n.Rill != "" && (info == nil || info.Pinned == "") {
			return nodeView{}, fmt.Errorf("rill %s was not resolved", n.Rill)
		}
		return resolveNode(n, info)
	})
	if err != nil {
		return nil, err
	}
	if err := checkReplicaNames(spec, views); err != nil {
		return nil, err
	}
	inputs, err := checkEdges(spec, views)
	if err != nil {
		return nil, err
	}
	out := make([]v1.ResolvedNode, len(spec.Nodes))
	for i, n := range spec.Nodes {
		out[i] = views[n.ID].resolved
		out[i].Input = inputs[n.ID]
	}
	return out, nil
}

// ValidateStructure is the part of Resolve that needs no image. Nodes that
// need an image, and rill nodes, are checked only as far as their inline
// fields allow; other nodes declared fully inline are checked as Resolve
// would.
func ValidateStructure(spec v1.PipelineSpec) error {
	if err := checkRetention(spec.Retention); err != nil {
		return err
	}
	views, err := nodeViews(spec, func(n v1.Node) (nodeView, error) {
		if n.Rill == "" && !NeedsImage(n) {
			return resolveNode(n, nil)
		}
		return inlineView(n)
	})
	if err != nil {
		return err
	}
	if err := checkReplicaNames(spec, views); err != nil {
		return err
	}
	_, err = checkEdges(spec, views)
	return err
}

// checkRetention refuses a negative retention.afterEnd (0 deletes at the
// next sweep, absent keeps the data) and a retention.recordBytes that is
// negative or not a whole number of bytes (0 keeps nothing, absent takes
// the default).
func checkRetention(r *v1.Retention) error {
	if r == nil {
		return nil
	}
	if r.AfterEnd != nil && r.AfterEnd.Duration < 0 {
		return fmt.Errorf("retention.afterEnd %s is negative", r.AfterEnd.Duration)
	}
	if q := r.RecordBytes; q != nil {
		if b, ok := q.AsInt64(); !ok || b < 0 {
			return fmt.Errorf("retention.recordBytes %s is not a whole, non-negative number of bytes", q.String())
		}
	}
	return nil
}

// checkReplicaNames rejects a node whose ID is "<parallel node>-r<digits>":
// its pods <run>-<uid>-<id>-<attempt> would have the names of that node's
// replica pods <run>-<uid>-<node>-r<slot>-<attempt>. Only nodes known to be
// parallel are checked against.
func checkReplicaNames(spec v1.PipelineSpec, views map[string]nodeView) error {
	for _, n := range spec.Nodes {
		i := strings.LastIndex(n.ID, "-r")
		if i <= 0 || !allDigits(n.ID[i+2:]) {
			continue
		}
		base := n.ID[:i]
		if v, ok := views[base]; ok && (v.parallel || v.resolved.Parallel != nil) {
			return fmt.Errorf("node %q would share pod names with replicas of parallel node %q", n.ID, base)
		}
	}
	return nil
}

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range []byte(s) {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// inputKind is what is known about whether a node has an input.
type inputKind int

const (
	inputUnknown    inputKind = iota // depends on an image not looked up
	inputNo                          // extractor
	inputYes                         // must have an incoming edge
	inputIfTargeted                  // no descriptor: has one exactly when an edge targets it
)

// nodeView is a node as far as it is known: fully when resolved against its
// image, partially when only its inline fields were read.
type nodeView struct {
	resolved v1.ResolvedNode
	// portsKnown: resolved.Outputs holds the final port names.
	portsKnown bool
	// mediaKnown: the port and input media types are final.
	mediaKnown bool
	input      inputKind
	inputMedia string
	// parallel: the node is known to be parallel. resolved.Parallel is set
	// as well when the view is resolved.
	parallel bool
}

func nodeViews(spec v1.PipelineSpec, view func(v1.Node) (nodeView, error)) (map[string]nodeView, error) {
	views := make(map[string]nodeView, len(spec.Nodes))
	for _, n := range spec.Nodes {
		if _, dup := views[n.ID]; dup {
			return nil, fmt.Errorf("node %q: duplicate node id", n.ID)
		}
		v, err := view(n)
		if err != nil {
			return nil, fmt.Errorf("node %q: %w", n.ID, err)
		}
		views[n.ID] = v
	}
	return views, nil
}

// checkInline checks what every view of n checks: the inline recovery mode,
// the inline output items and the inline parallel block.
func checkInline(n v1.Node) error {
	if err := checkRecovery(n.Recovery); err != nil {
		return err
	}
	if err := checkSecretRefs(n); err != nil {
		return err
	}
	if n.Parallel != nil {
		if n.StartAfterInput {
			return errParallelStartAfterInput
		}
		if n.Recovery != "" {
			return errParallelRecovery(n.Recovery, "")
		}
		if err := checkParallelFields(n.Parallel); err != nil {
			return err
		}
	}
	for i, o := range n.Outputs {
		if o.Invalid != "" {
			return fmt.Errorf("outputs[%d]: %s", i, o.Invalid)
		}
	}
	return nil
}

// checkSecretRefs refuses a node that names, in any field that can name a
// Secret (imagePullSecrets, env valueFrom.secretKeyRef, envFrom
// secretRef), a Secret named with names.PullSecretPrefix: those are the
// operator's copies of registry pull secrets, which it attaches itself,
// only to the pods of rill nodes from that registry. A node naming one
// could read the registry's credentials.
func checkSecretRefs(n v1.Node) error {
	refuse := func(field, name string) error {
		if !strings.HasPrefix(name, names.PullSecretPrefix) {
			return nil
		}
		return fmt.Errorf("%s names Secret %q: Secrets named %s* are Runnel's copies of registry pull secrets, "+
			"attached by the operator to the pods of rill nodes only; a node may not name them", field, name, names.PullSecretPrefix)
	}
	for i, ref := range n.ImagePullSecrets {
		if err := refuse(fmt.Sprintf("imagePullSecrets[%d]", i), ref.Name); err != nil {
			return err
		}
	}
	for i, e := range n.Env {
		if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
			if err := refuse(fmt.Sprintf("env[%d].valueFrom.secretKeyRef", i), e.ValueFrom.SecretKeyRef.Name); err != nil {
				return err
			}
		}
	}
	for i, e := range n.EnvFrom {
		if e.SecretRef != nil {
			if err := refuse(fmt.Sprintf("envFrom[%d].secretRef", i), e.SecretRef.Name); err != nil {
				return err
			}
		}
	}
	return nil
}

// inlineView reads only n's inline fields.
func inlineView(n v1.Node) (nodeView, error) {
	if err := checkInline(n); err != nil {
		return nodeView{}, err
	}
	v := nodeView{resolved: v1.ResolvedNode{ID: n.ID, Image: n.Image}, input: inputUnknown}
	if n.Parallel != nil {
		v.parallel = true
		v.input = inputYes
	}
	if len(n.Outputs) > 0 {
		v.portsKnown = true
		for _, o := range n.Outputs {
			v.resolved.Outputs = append(v.resolved.Outputs, v1.ResolvedPort{Name: o.Name, MediaType: o.MediaType})
		}
		if err := checkDuplicatePorts(v.resolved.Outputs); err != nil {
			return nodeView{}, err
		}
	}
	return v, nil
}

// resolveNode resolves n against info, which may be nil.
func resolveNode(n v1.Node, info *ImageInfo) (nodeView, error) {
	if err := checkInline(n); err != nil {
		return nodeView{}, err
	}
	if info == nil {
		info = &ImageInfo{}
	}
	desc := info.Descriptor

	outputs, err := resolveOutputs(n, desc)
	if err != nil {
		return nodeView{}, err
	}

	// The Kubernetes rule: command replaces the entrypoint and drops the
	// image cmd; args replace the image cmd.
	// What comes from the image is always a prefix of argv: nothing when
	// command is set, the entrypoint when only args are, else everything.
	argv := slices.Clone(n.Command)
	imageArgc := 0
	if len(argv) == 0 {
		argv = slices.Clone(info.Entrypoint)
		imageArgc = len(argv)
	}
	switch {
	case len(n.Args) > 0:
		argv = append(argv, n.Args...)
	case len(n.Command) == 0:
		argv = append(argv, info.Cmd...)
		imageArgc = len(argv)
	}
	if len(argv) == 0 {
		return nodeView{}, fmt.Errorf("argv is empty: set command, or use an image with an entrypoint or cmd")
	}

	var descParallel *v1.Parallel
	if desc != nil {
		descParallel = desc.Parallel
	}
	parallel, err := resolveParallel(n.Parallel, descParallel)
	if err != nil {
		return nodeView{}, err
	}

	// A parallel node has no recovery mode: it recovers by batch.
	var mode v1.RecoveryMode
	switch {
	case parallel != nil && n.Recovery != "":
		return nodeView{}, errParallelRecovery(n.Recovery, "")
	case parallel != nil && descParallel != nil && desc.Recovery != "":
		return nodeView{}, errParallelRecovery(desc.Recovery, " in the image descriptor")
	case parallel != nil:
	case n.Recovery != "":
		mode = n.Recovery
	case desc != nil && desc.Recovery != "":
		mode = desc.Recovery
	default:
		mode = v1.RecoveryReplay
	}

	sharedMemory := desc != nil && desc.SharedMemory
	if n.SharedMemory != nil {
		sharedMemory = *n.SharedMemory
	}

	if n.StartAfterInput && parallel != nil {
		return nodeView{}, errParallelStartAfterInput
	}

	image := n.Image
	if info.Pinned != "" {
		image = info.Pinned
	}

	v := nodeView{
		resolved: v1.ResolvedNode{ID: n.ID, Image: image, Rill: n.Rill, Argv: argv, ImageArgc: int32(imageArgc),
			Mode: mode, Outputs: outputs, Parallel: parallel, SharedMemory: sharedMemory,
			StartAfterInput: n.StartAfterInput},
		portsKnown: true,
		mediaKnown: true,
		inputMedia: AnyMediaType,
		parallel:   parallel != nil,
	}
	switch {
	case desc == nil && n.Input == nil:
		v.input = inputIfTargeted
	case desc == nil:
		v.input = inputYes
	case desc.Category == CategorySource:
		v.input = inputNo
	default:
		v.input = inputYes
	}
	switch {
	case n.Input != nil && n.Input.MediaType != "":
		v.inputMedia = n.Input.MediaType
	case desc != nil && desc.Input != nil && desc.Input.MediaType != "":
		v.inputMedia = desc.Input.MediaType
	}
	if parallel != nil {
		if v.input == inputNo {
			return nodeView{}, fmt.Errorf("parallel: the image is a %s, and a parallel node takes batches of its input", CategorySource)
		}
		v.input = inputYes
		if !recordMedia(v.inputMedia) {
			return nodeView{}, fmt.Errorf("parallel: input media type %q must be %s or %s: a parallel node splits its input into LF-terminated records",
				v.inputMedia, NDJSONMediaType, AnyMediaType)
		}
	}
	return v, nil
}

var errParallelStartAfterInput = errors.New("startAfterInput is not allowed on a parallel node: its replicas take batches of the input as it comes")

func errParallelRecovery(m v1.RecoveryMode, where string) error {
	return fmt.Errorf("recovery %q%s is not allowed on a parallel node: it recovers by batch", m, where)
}

// recordMedia reports whether media may feed a parallel node.
func recordMedia(media string) bool {
	return media == NDJSONMediaType || media == AnyMediaType
}

// checkParallelFields checks the bounds of each field set in p, alone. A
// zero MaxReplicas and an empty Process count as not set.
func checkParallelFields(p *v1.Parallel) error {
	if p.MaxReplicas != 0 && (p.MaxReplicas < minReplicas || p.MaxReplicas > maxReplicas) {
		return errMaxReplicas(p.MaxReplicas)
	}
	if q := p.BatchBytes; q != nil {
		b, err := exactBytes("parallel: batchBytes", q)
		if err != nil {
			return err
		}
		if b < minBatchBytes || b > maxBatchBytes {
			return fmt.Errorf("parallel: batchBytes %s is outside 4Ki..64Mi", q.String())
		}
	}
	if q := p.ScaleAtBacklog; q != nil {
		if _, err := exactBytes("parallel: scaleAtBacklog", q); err != nil {
			return err
		}
	}
	switch p.Process {
	case "", v1.ProcessBatch, v1.ProcessWorker:
	default:
		return fmt.Errorf("parallel: process %q is not one of %s, %s", p.Process, v1.ProcessBatch, v1.ProcessWorker)
	}
	if d := p.BatchTimeout; d != nil {
		switch {
		case d.Duration < 0:
			return fmt.Errorf("parallel: batchTimeout %s is negative", d.Duration)
		case d.Duration > 0 && d.Duration < time.Second:
			return fmt.Errorf("parallel: batchTimeout %s is below 1s; it is counted in whole seconds", d.Duration)
		case d.Duration > maxBatchTimeout:
			return fmt.Errorf("parallel: batchTimeout %s is above %s: a batch that may run longer than a day has no useful time limit; use 0 for none",
				d.Duration, maxBatchTimeout)
		}
	}
	if s := p.DrainSeconds; s != nil && (*s < 0 || *s > maxDrainSeconds) {
		return fmt.Errorf("parallel: drainSeconds %d is outside 0..%d", *s, maxDrainSeconds)
	}
	return nil
}

// exactBytes converts q to bytes. A quantity that is not a whole number or
// does not fit in int64 is an error: Quantity.Value would round or wrap it,
// possibly into range. what names the field in the error.
func exactBytes(what string, q *resource.Quantity) (int64, error) {
	v, ok := q.AsInt64()
	if !ok {
		return 0, fmt.Errorf("%s %s is not a whole number of bytes that fits in 64 bits", what, q.String())
	}
	return v, nil
}

func errMaxReplicas(n int32) error {
	return fmt.Errorf("parallel: maxReplicas %d is outside %d..%d", n, minReplicas, maxReplicas)
}

// resolveParallel merges the inline block over the descriptor's, field by
// field, applies the defaults and checks the result. It returns nil when
// neither block is set.
func resolveParallel(inline, desc *v1.Parallel) (*v1.ResolvedParallel, error) {
	if inline == nil && desc == nil {
		return nil, nil
	}
	var p v1.Parallel
	for _, b := range []*v1.Parallel{desc, inline} { // later wins
		if b == nil {
			continue
		}
		if b.MaxReplicas != 0 {
			p.MaxReplicas = b.MaxReplicas
		}
		if b.BatchBytes != nil {
			p.BatchBytes = b.BatchBytes
		}
		if b.ScaleAtBacklog != nil {
			p.ScaleAtBacklog = b.ScaleAtBacklog
		}
		if b.Process != "" {
			p.Process = b.Process
		}
		if b.BatchTimeout != nil {
			p.BatchTimeout = b.BatchTimeout
		}
		if b.DrainSeconds != nil {
			p.DrainSeconds = b.DrainSeconds
		}
		if b.AnnouncesReady != nil {
			p.AnnouncesReady = b.AnnouncesReady
		}
	}
	if err := checkParallelFields(&p); err != nil {
		return nil, err
	}
	if p.MaxReplicas == 0 {
		return nil, errMaxReplicas(0)
	}
	r := &v1.ResolvedParallel{
		MaxReplicas:  p.MaxReplicas,
		BatchBytes:   defaultBatchBytes,
		Process:      v1.ProcessBatch,
		DrainSeconds: defaultDrainSeconds,
	}
	// checkParallelFields has checked that both quantities convert exactly.
	if p.BatchBytes != nil {
		r.BatchBytes, _ = p.BatchBytes.AsInt64()
	}
	r.ScaleAtBacklog = scaleAtBacklogFactor * r.BatchBytes
	if p.ScaleAtBacklog != nil {
		r.ScaleAtBacklog, _ = p.ScaleAtBacklog.AsInt64()
		if r.ScaleAtBacklog < r.BatchBytes {
			return nil, fmt.Errorf("parallel: scaleAtBacklog %s is below batchBytes (%d bytes)",
				p.ScaleAtBacklog.String(), r.BatchBytes)
		}
	}
	if p.Process != "" {
		r.Process = p.Process
	}
	r.AnnouncesReady = p.AnnouncesReady != nil && *p.AnnouncesReady
	if r.AnnouncesReady && r.Process != v1.ProcessWorker {
		return nil, fmt.Errorf("parallel: announcesReady is valid only with process worker, not %s", r.Process)
	}
	if p.BatchTimeout != nil {
		d := p.BatchTimeout.Duration
		r.BatchTimeoutSeconds = int64((d + time.Second - 1) / time.Second)
	}
	if p.DrainSeconds != nil {
		r.DrainSeconds = *p.DrainSeconds
	}
	return r, nil
}

// mulSat is a×b for non-negative a and b, at most math.MaxInt64.
func mulSat(a, b int64) int64 {
	if a != 0 && b > math.MaxInt64/a {
		return math.MaxInt64
	}
	return a * b
}

// resolveOutputs applies: inline outputs, else descriptor outputs, else one
// DefaultPort; a port's media type is inline, else the descriptor port of
// that name, else AnyMediaType.
func resolveOutputs(n v1.Node, desc *Descriptor) ([]v1.ResolvedPort, error) {
	var declared []v1.Output
	switch {
	case len(n.Outputs) > 0:
		declared = n.Outputs
	case desc != nil && desc.DynamicOutputs:
		return nil, fmt.Errorf("the image declares dynamic outputs; list the node's outputs explicitly")
	case desc != nil && len(desc.Outputs) > 0:
		declared = desc.Outputs
	default:
		declared = []v1.Output{{Name: DefaultPort}}
	}
	ports := make([]v1.ResolvedPort, len(declared))
	for i, o := range declared {
		media := o.MediaType
		if media == "" && desc != nil {
			for _, d := range desc.Outputs {
				if d.Name == o.Name {
					media = d.MediaType
					break
				}
			}
		}
		if media == "" {
			media = AnyMediaType
		}
		ports[i] = v1.ResolvedPort{Name: o.Name, MediaType: media}
	}
	if err := checkDuplicatePorts(ports); err != nil {
		return nil, err
	}
	return ports, nil
}

// PortNamePattern is the rule for output port names: a port name is a path
// element of stream keys in the object store and a key of the coordinator's
// topology, so it must be a plain word.
const PortNamePattern = `^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$`

var portName = regexp.MustCompile(PortNamePattern)

// ValidPortName reports whether name follows PortNamePattern.
func ValidPortName(name string) bool { return portName.MatchString(name) }

// checkDuplicatePorts checks that every port name is valid and unique.
func checkDuplicatePorts(ports []v1.ResolvedPort) error {
	seen := make(map[string]bool, len(ports))
	for _, p := range ports {
		if !ValidPortName(p.Name) {
			return fmt.Errorf("output port %q is not a valid port name (%s)", p.Name, PortNamePattern)
		}
		if seen[p.Name] {
			return fmt.Errorf("duplicate output port %q", p.Name)
		}
		seen[p.Name] = true
	}
	return nil
}

// checkEdges checks the edges against views and returns each target node's
// input. Facts a view does not know are not checked.
func checkEdges(spec v1.PipelineSpec, views map[string]nodeView) (map[string]*v1.ResolvedInput, error) {
	inputs := make(map[string]*v1.ResolvedInput, len(spec.Edges))
	for _, e := range spec.Edges {
		port := e.Port
		if port == "" {
			port = DefaultPort
		}
		label := fmt.Sprintf("edge %s.%s -> %s", e.From, port, e.To)
		from, ok := views[e.From]
		if !ok {
			return nil, fmt.Errorf("%s: unknown node %q", label, e.From)
		}
		to, ok := views[e.To]
		if !ok {
			return nil, fmt.Errorf("%s: unknown node %q", label, e.To)
		}
		if from.portsKnown {
			i := slices.IndexFunc(from.resolved.Outputs, func(p v1.ResolvedPort) bool { return p.Name == port })
			if i < 0 {
				valid := make([]string, len(from.resolved.Outputs))
				for j, p := range from.resolved.Outputs {
					valid[j] = p.Name
				}
				return nil, fmt.Errorf("%s: node %q has no port %q (valid ports: %s)",
					label, e.From, port, strings.Join(valid, ", "))
			}
			if from.mediaKnown && to.mediaKnown {
				out := from.resolved.Outputs[i].MediaType
				if to.resolved.Parallel != nil && !recordMedia(out) {
					return nil, fmt.Errorf("%s: media type %q of port %q must be %s or %s: parallel node %q splits its input into LF-terminated records",
						label, out, port, NDJSONMediaType, AnyMediaType, e.To)
				}
				if !compatible(out, to.inputMedia) {
					return nil, fmt.Errorf("%s: media type %q of port %q is incompatible with input media type %q of node %q",
						label, out, port, to.inputMedia, e.To)
				}
			}
		}
		if to.input == inputNo {
			return nil, fmt.Errorf("%s: node %q has no input", label, e.To)
		}
		if _, dup := inputs[e.To]; dup {
			return nil, fmt.Errorf("%s: node %q already has an incoming edge", label, e.To)
		}
		in := &v1.ResolvedInput{Node: e.From, Port: port}
		if e.LagLimit != nil {
			if e.LagLimit.Sign() < 0 {
				return nil, fmt.Errorf("%s: lagLimit %s is negative", label, e.LagLimit.String())
			}
			// Into a parallel node the limit is compared with a minimum, so
			// it must convert exactly. Ordinary edges keep Value, as
			// before.
			bytes := e.LagLimit.Value()
			if to.resolved.Parallel != nil {
				exact, err := exactBytes(label+": lagLimit", e.LagLimit)
				if err != nil {
					return nil, err
				}
				bytes = exact
			}
			in.LagLimit = &bytes
		}
		// The edge into a parallel node must leave room for the backlog
		// that scaling needs.
		if p := to.resolved.Parallel; p != nil {
			minimum := mulSat(int64(p.MaxReplicas), p.ScaleAtBacklog)
			switch {
			case in.LagLimit == nil:
				bytes := max(defaultLagLimit, mulSat(2, minimum))
				in.LagLimit = &bytes
			case *in.LagLimit != 0 && *in.LagLimit < minimum:
				return nil, fmt.Errorf("%s: lagLimit %s is below maxReplicas x scaleAtBacklog of parallel node %q (%d bytes); "+
					"set at least that, or 0 for unlimited", label, e.LagLimit.String(), e.To, minimum)
			}
		}
		inputs[e.To] = in
	}
	for _, n := range spec.Nodes {
		if views[n.ID].parallel && inputs[n.ID] == nil {
			return nil, fmt.Errorf("node %q: is parallel but has no incoming edge; a parallel node takes batches of its input", n.ID)
		}
		if n.StartAfterInput && inputs[n.ID] == nil {
			return nil, fmt.Errorf("node %q: startAfterInput needs an incoming edge: the node starts when that edge's rows have ended", n.ID)
		}
		if views[n.ID].input == inputYes && inputs[n.ID] == nil {
			return nil, fmt.Errorf("node %q: has an input but no incoming edge", n.ID)
		}
	}
	return inputs, findCycle(spec, inputs)
}

// findCycle reports the first node in spec order that lies on a cycle. Each
// node has at most one incoming edge, so walking upstream from a node on a
// cycle comes back to it.
func findCycle(spec v1.PipelineSpec, inputs map[string]*v1.ResolvedInput) error {
	for _, n := range spec.Nodes {
		path := []string{n.ID}
		seen := map[string]bool{n.ID: true}
		for in := inputs[n.ID]; in != nil; in = inputs[in.Node] {
			path = append(path, in.Node)
			if in.Node == n.ID {
				slices.Reverse(path)
				return fmt.Errorf("edges form a cycle: %s", strings.Join(path, " -> "))
			}
			if seen[in.Node] {
				break // a cycle upstream that does not pass through n
			}
			seen[in.Node] = true
		}
	}
	return nil
}

// compatible reports whether data of media type out may feed an input of
// media type in.
func compatible(out, in string) bool {
	return out == in || out == AnyMediaType || in == AnyMediaType
}
