package history

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/params"
)

// rowsMetric is the program metric the summary counts rows by.
const rowsMetric = "rows"

// reasonOOMKilled is the container reason of an attempt killed for memory,
// as the operator records it in NodeFailure.Reason.
const reasonOOMKilled = "OOMKilled"

// FromRun builds the record of run as it is at now. nsLabels are its
// namespace's labels (project and environment), paramsSchema the params
// schema of its pipeline (x-sensitive params are masked at any depth; an
// empty object, or any non-nil schema, when the pipeline has none). A nil
// paramsSchema means the schema is not known: the record then fails
// closed, leaving Params out and treating every param value as sensitive
// in the message, the labels and the failures. metrics are the program
// metrics of its nodes by node and name. A full record carries the frozen
// spec, the resolved nodes and the params. A record of a run in a terminal
// phase is final and carries the summary, the failure class and the
// failed node. run is not changed.
//
// A node's sensitive config locations (status.resolved[].sensitiveConfig)
// mask its config in the frozen spec (a value that is exactly one
// placeholder kept: it names a param, it holds no secret), make the
// top-level params named by a placeholder in such a value sensitive, and
// add the value, rendered with the run's params, to what is masked out of
// the message, the labels and the failures. Whatever cannot be masked is
// left out: params are omitted, a config is written as "***", and texts
// whose secrets cannot be known are written as "***". Labels in the
// system's own namespace (runnel.stream/...) are kept as they are
// (liveLabels).
func FromRun(run *v1alpha1.Run, nsLabels map[string]string, paramsSchema json.RawMessage,
	metrics map[string]map[string]float64, full bool, now time.Time) Record {
	st := &run.Status
	r := Record{
		V:           SchemaVersion,
		UID:         string(run.UID),
		Name:        run.Name,
		Namespace:   run.Namespace,
		Project:     nsLabels[names.LabelOwnerProject],
		Environment: nsLabels[names.LabelOwnerEnvironment],
		Pipeline:    run.Spec.PipelineRef.Name,
		Phase:       runPhase(st.Phase),
		StartedBy:   StartedByOf(run),
		CreatedAt:   timeOf(&run.CreationTimestamp),
		StartedAt:   timeOf(st.StartTime),
		EndedAt:     timeOf(st.CompletionTime),
		RecordedAt:  now.UTC(),
		Final:       st.Phase.Terminal(),
		Full:        full,
	}
	raw := runParams(run)
	known := paramsSchema != nil
	nodes := sensitiveNodes(st.PipelineSpec, st.Resolved)
	named, read := namedParams(nodes)
	var paramPaths params.Paths
	if known {
		paramPaths = ParamPaths(paramsSchema, named)
	} else {
		paramPaths = params.Paths{{}}
	}
	m := runMask(raw, paramPaths, nodes, read)
	r.Message = m.text(st.Message)
	r.Labels = m.liveLabels(run.Labels)
	if full {
		r.PipelineSpec = st.PipelineSpec.DeepCopy()
		for i := range st.Resolved {
			r.Resolved = append(r.Resolved, *st.Resolved[i].DeepCopy())
		}
		if r.PipelineSpec != nil {
			maskConfigs(r.PipelineSpec, nodes)
		}
		if len(raw) > 0 && known && read {
			r.Params = MaskParams(raw, paramPaths)
		}
	}
	for i := range st.Nodes {
		n := nodeRecord(&st.Nodes[i], metrics[st.Nodes[i].ID])
		if n.LastFailure != nil {
			n.LastFailure.Message = m.text(n.LastFailure.Message)
			n.LastFailure.Reason = m.text(n.LastFailure.Reason)
		}
		if !r.Final {
			n.Message = m.text(st.Nodes[i].Message)
		}
		r.Nodes = append(r.Nodes, n)
	}
	if r.Final {
		r.Summary = summary(r, st.Resolved)
		r.FailureClass, r.FailedNode = FailureClass(run)
	}
	return r
}

// runParams is the run's effective params, or its spec's before they are
// frozen.
func runParams(run *v1alpha1.Run) json.RawMessage {
	if p := run.Status.Params; p != nil && len(p.Raw) > 0 {
		return p.Raw
	}
	if p := run.Spec.Params; p != nil {
		return p.Raw
	}
	return nil
}

// secretSet is a set of sensitive texts, each with its escaped forms.
type secretSet map[string]bool

// add adds the forms of v (secretForms).
func (s secretSet) add(v string) {
	for _, f := range secretForms(v) {
		if f != "" {
			s[f] = true
		}
	}
}

// addValue adds the forms of the JSON value raw: a string's content;
// anything else its JSON text and every string and number inside it.
func (s secretSet) addValue(raw json.RawMessage) {
	doc, err := decodeNumbers(raw)
	if err != nil {
		s.add(string(raw))
		return
	}
	if str, ok := doc.(string); ok {
		s.add(str)
		return
	}
	s.add(string(raw))
	walkLeaves(doc, func(leaf any) {
		switch leaf := leaf.(type) {
		case string:
			s.add(leaf)
		case json.Number:
			s.add(leaf.String())
		}
	})
}

// sorted is the set longest first, then in byte order, so that a secret
// that contains another is replaced whole.
func (s secretSet) sorted() []string {
	if len(s) == 0 {
		return nil
	}
	out := slices.Collect(maps.Keys(s))
	slices.SortFunc(out, func(a, b string) int {
		if c := cmp.Compare(len(b), len(a)); c != 0 {
			return c
		}
		return strings.Compare(a, b)
	})
	return out
}

// paramSecrets adds to s the param values at paths in raw (addValue: an
// object or array by its JSON text and by every string and number inside
// it). Whole: every top-level value, as for params whose schema is not
// known. Matched
// failing closed (params.ValuesAt), so params that do not have the
// schema's shape are masked at least as their shape allows.
func paramSecrets(s secretSet, raw json.RawMessage, paths params.Paths) {
	if len(raw) == 0 || len(paths) == 0 {
		return
	}
	if paths.Whole() {
		var m map[string]json.RawMessage
		if json.Unmarshal(raw, &m) == nil {
			for _, v := range m {
				s.addValue(v)
			}
		}
		return
	}
	for _, v := range params.ValuesAt(raw, paths) {
		s.addValue(v)
	}
}

// nodeConfig is a node of a frozen spec with sensitive config locations:
// its index in the spec's nodes, its locations and its config as written.
type nodeConfig struct {
	index  int
	paths  params.Paths
	config json.RawMessage
}

// sensitiveNodes is each node of spec that has a config and frozen
// sensitive config locations in resolved (by id). A node resolved before
// the locations existed has none: it is not here.
func sensitiveNodes(spec *v1alpha1.PipelineSpec, resolved []v1alpha1.ResolvedNode) []nodeConfig {
	if spec == nil {
		return nil
	}
	byID := map[string][]string{}
	for _, rn := range resolved {
		if len(rn.SensitiveConfig) > 0 {
			byID[rn.ID] = rn.SensitiveConfig
		}
	}
	var out []nodeConfig
	for i, n := range spec.Nodes {
		ptrs, ok := byID[n.ID]
		if !ok || n.Config == nil || len(bytes.TrimSpace(n.Config.Raw)) == 0 {
			continue
		}
		out = append(out, nodeConfig{index: i, paths: params.PathsFromPointers(ptrs), config: n.Config.Raw})
	}
	return out
}

// namedParams is the top-level params named by a placeholder in a string
// of a sensitive config value of nodes, and whether every config could be
// read (a config that is not one JSON value names params no one can know).
func namedParams(nodes []nodeConfig) (map[string]bool, bool) {
	var out map[string]bool
	for _, n := range nodes {
		if !json.Valid(n.config) {
			return nil, false
		}
		for _, v := range params.ValuesAt(n.config, n.paths) {
			doc, err := decodeNumbers(v)
			if err != nil {
				return nil, false
			}
			walkLeaves(doc, func(leaf any) {
				s, ok := leaf.(string)
				if !ok {
					return
				}
				for _, name := range params.PlaceholderParams(s) {
					if out == nil {
						out = map[string]bool{}
					}
					out[name] = true
				}
			})
		}
	}
	return out, true
}

// configSecrets adds to s each sensitive config value of nodes rendered
// with p (params.RenderConfig): a string by its content, anything else by
// its JSON text and by each string and number inside it. False when a
// config cannot be read or a value rendered: its secrets are not known.
func configSecrets(s secretSet, nodes []nodeConfig, p map[string]any) bool {
	for _, n := range nodes {
		if !json.Valid(n.config) {
			return false
		}
		for _, v := range params.ValuesAt(n.config, n.paths) {
			rendered, err := params.RenderConfig(v, p)
			if err != nil {
				return false
			}
			if !json.Valid(rendered) {
				return false
			}
			s.addValue(rendered)
		}
	}
	return true
}

// decodeNumbers decodes one JSON value, numbers as json.Number.
func decodeNumbers(raw []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, err
	}
	return v, nil
}

// walkLeaves calls f with every value in v that is not an object or an
// array.
func walkLeaves(v any, f func(any)) {
	switch v := v.(type) {
	case map[string]any:
		for _, e := range v {
			walkLeaves(e, f)
		}
	case []any:
		for _, e := range v {
			walkLeaves(e, f)
		}
	default:
		f(v)
	}
}

// paramsMap is the run's params decoded for rendering, numbers in their
// textual form; nil when they are not a JSON object (every placeholder
// then renders empty).
func paramsMap(raw json.RawMessage) map[string]any {
	if len(raw) == 0 {
		return nil
	}
	v, err := decodeNumbers(raw)
	if err != nil {
		return nil
	}
	m, _ := v.(map[string]any)
	return m
}

// textMask masks the free texts of a run (message, labels, failures): by
// its secrets, or, when blank (its secrets could not be known), whole.
type textMask struct {
	secrets []string
	blank   bool
}

// runMask is the textMask of a run with params raw: the param values at
// paramPaths and the sensitive config values of nodes rendered with the
// params; blank when the configs were not read (read false) or a value
// could not be rendered.
func runMask(raw json.RawMessage, paramPaths params.Paths, nodes []nodeConfig, read bool) textMask {
	s := secretSet{}
	paramSecrets(s, raw, paramPaths)
	ok := read && configSecrets(s, nodes, paramsMap(raw))
	return textMask{secrets: s.sorted(), blank: !ok}
}

// text is t masked (maskText); a text that is not empty is written as
// params.Masked whole when blank.
func (m textMask) text(t string) string {
	if m.blank && t != "" {
		return params.Masked
	}
	return maskText(t, m.secrets)
}

// labels is labels masked (maskLabels); every value written as
// params.Masked when blank.
func (m textMask) labels(labels map[string]string) map[string]string {
	if !m.blank {
		return maskLabels(labels, m.secrets)
	}
	if len(labels) == 0 {
		return nil
	}
	out := make(map[string]string, len(labels))
	for k := range labels {
		out[k] = params.Masked
	}
	return out
}

// systemLabelPrefix is the namespace of the labels the system writes
// (queue, item, started-via, managed-by): their values are never params.
const systemLabelPrefix = names.APIGroup + "/"

// liveLabels is labels masked as labels does, the labels in the system's
// own namespace kept as they are, also when blank: the console's cache
// and stored records are read by them (StartedByOf, the runs list's and
// history's label filters), and the system writes them, never from a
// param.
func (m textMask) liveLabels(labels map[string]string) map[string]string {
	user := map[string]string{}
	for k, v := range labels {
		if !strings.HasPrefix(k, systemLabelPrefix) {
			user[k] = v
		}
	}
	out := m.labels(user)
	for k, v := range labels {
		if strings.HasPrefix(k, systemLabelPrefix) {
			if out == nil {
				out = map[string]string{}
			}
			out[k] = v
		}
	}
	return out
}

// keepPlaceholder keeps a config value that is a JSON string holding
// exactly one placeholder: it names a param, it holds no secret.
func keepPlaceholder(raw json.RawMessage) bool {
	var s string
	return json.Unmarshal(raw, &s) == nil && params.IsPlaceholder(s)
}

// maskConfigs masks, in spec, the config of each of nodes at its
// locations, keeping a value that is exactly one placeholder. A config
// that cannot be masked is written as the JSON string "***". Each masked
// node gets a config of its own: what spec's nodes shared is not changed.
func maskConfigs(spec *v1alpha1.PipelineSpec, nodes []nodeConfig) {
	whole, _ := json.Marshal(params.Masked)
	for _, n := range nodes {
		masked, err := params.RedactPaths(n.config, n.paths, keepPlaceholder)
		if err != nil {
			masked = whole
		}
		spec.Nodes[n.index].Config = &apiextensionsv1.JSON{Raw: slices.Clone(masked)}
	}
}

// MaskConfig masks, in place, the config of each node of spec at its
// sensitive locations in resolved (status.resolved[].sensitiveConfig), as
// FromRun does: a value that is exactly one placeholder is kept, a config
// that cannot be masked is written as "***". It returns the top-level
// params named by a placeholder in a sensitive value (they are sensitive
// too: ParamPaths), and false when a config could not be read, so the
// params it names are not known. A node without locations is left as it
// is. The caller owns spec: its nodes are changed.
func MaskConfig(spec *v1alpha1.PipelineSpec, resolved []v1alpha1.ResolvedNode) (map[string]bool, bool) {
	nodes := sensitiveNodes(spec, resolved)
	named, ok := namedParams(nodes)
	maskConfigs(spec, nodes)
	return named, ok
}

// ParamPaths is the sensitive locations of params by schema
// (params.SensitivePaths) and the top-level params named.
func ParamPaths(schema json.RawMessage, named map[string]bool) params.Paths {
	out := params.SensitivePaths(schema)
	for _, k := range slices.Sorted(maps.Keys(named)) {
		out = append(out, []string{k})
	}
	return out
}

// MaskParams is raw, a run's params, with the values at paths written as
// params.Masked (params.RedactPaths), as a copy. Params with no paths are
// returned as they are. Params that cannot be masked are left out (nil)
// rather than risked: when paths are the whole document, when they are
// not a JSON object, or when masking fails.
func MaskParams(raw json.RawMessage, paths params.Paths) json.RawMessage {
	if len(paths) == 0 {
		return raw
	}
	if paths.Whole() || !isObject(raw) {
		return nil
	}
	masked, err := params.RedactPaths(raw, paths, nil)
	if err != nil {
		return nil
	}
	return append(json.RawMessage(nil), masked...)
}

// isObject reports whether raw is one JSON object.
func isObject(raw json.RawMessage) bool {
	t := bytes.TrimSpace(raw)
	return len(t) > 0 && t[0] == '{' && json.Valid(t)
}

// MaskLive masks, in place, the message, the labels and every node
// failure's message and reason of a full Run, as its record would be
// (FromRun): by its sensitive params, located by the frozen params schema
// (status.pipelineSpec.params; every param value when the spec is not
// frozen yet), by the sensitive config values of its nodes
// (status.resolved[].sensitiveConfig) rendered with its params, and by the
// params those values name; a node's and a slot's message, a slot's
// failure and a failed batch's message as well. It needs
// status.pipelineSpec and the params: call it before they are trimmed. A
// Run with neither params nor frozen locations is left as it is. When a
// config cannot be read or a value rendered, the texts are written as
// "***". Labels in the system's own namespace (runnel.stream/...) are
// never rewritten: the cache reads them, and the system writes them.
func MaskLive(run *v1alpha1.Run) {
	st := &run.Status
	raw := runParams(run)
	nodes := sensitiveNodes(st.PipelineSpec, st.Resolved)
	if len(nodes) == 0 && len(bytes.TrimSpace(raw)) == 0 {
		return
	}
	named, read := namedParams(nodes)
	paths := params.Paths{{}}
	if ps := st.PipelineSpec; ps != nil {
		var schema json.RawMessage = []byte(`{}`)
		if ps.Params != nil && len(ps.Params.Raw) > 0 {
			schema = ps.Params.Raw
		}
		paths = ParamPaths(schema, named)
	}
	m := runMask(raw, paths, nodes, read)
	st.Message = m.text(st.Message)
	run.Labels = m.liveLabels(run.Labels)
	failure := func(f *v1alpha1.NodeFailure) {
		if f != nil {
			f.Message = m.text(f.Message)
			f.Reason = m.text(f.Reason)
		}
	}
	for i := range st.Nodes {
		n := &st.Nodes[i]
		n.Message = m.text(n.Message)
		failure(n.LastFailure)
		if n.FailedBatch != nil {
			n.FailedBatch.Message = m.text(n.FailedBatch.Message)
		}
		for j := range n.Slots {
			n.Slots[j].Message = m.text(n.Slots[j].Message)
			failure(n.Slots[j].LastFailure)
		}
	}
}

// secretForms is s and the forms a message may quote it in: Go-quoted and
// JSON-escaped (with and without HTML escaping), without the outer quotes,
// and query-escaped.
func secretForms(s string) []string {
	forms := []string{s, unquote(strconv.Quote(s)), url.QueryEscape(s)}
	if b, err := json.Marshal(s); err == nil {
		forms = append(forms, unquote(string(b)))
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if enc.Encode(s) == nil {
		forms = append(forms, unquote(strings.TrimSuffix(buf.String(), "\n")))
	}
	return forms
}

func unquote(q string) string {
	if len(q) >= 2 {
		return q[1 : len(q)-1]
	}
	return q
}

// minSubstringSecret is the shortest sensitive value masked wherever it
// occurs in a message; a shorter one ("1", "on") is masked only when it is
// the whole message, so that it does not wipe out unrelated text. Labels
// are masked by substring at every length.
const minSubstringSecret = 4

// maskLabels copies labels, with every value that contains a sensitive
// value written as params.Masked.
func maskLabels(labels map[string]string, secrets []string) map[string]string {
	if len(labels) == 0 {
		return nil
	}
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		for _, s := range secrets {
			if strings.Contains(v, s) {
				v = params.Masked
				break
			}
		}
		out[k] = v
	}
	return out
}

// maskText is a free text copied from the status (a message) with every
// occurrence of a sensitive value of minSubstringSecret characters or more
// replaced by params.Masked, longest first, and written as params.Masked
// whole when it equals a shorter one.
func maskText(text string, secrets []string) string {
	for _, s := range secrets {
		if text == s {
			return params.Masked
		}
	}
	for _, s := range secrets {
		if len(s) >= minSubstringSecret {
			text = strings.ReplaceAll(text, s, params.Masked)
		}
	}
	return text
}

func runPhase(p v1alpha1.RunPhase) string {
	if p == "" {
		return PhasePending
	}
	return strings.ToLower(string(p))
}

func nodePhase(p v1alpha1.NodePhase) string {
	if p == "" {
		return PhasePending
	}
	return strings.ToLower(string(p))
}

func timeOf(t *metav1.Time) *time.Time {
	if t == nil || t.IsZero() {
		return nil
	}
	v := t.UTC()
	return &v
}

func nodeRecord(ns *v1alpha1.NodeStatus, metrics map[string]float64) NodeRecord {
	n := NodeRecord{
		ID:          ns.ID,
		Phase:       nodePhase(ns.Phase),
		StartedAt:   timeOf(ns.StartTime),
		EndedAt:     timeOf(ns.CompletionTime),
		Attempt:     ns.Attempt,
		Restarts:    max(ns.Attempt-1, 0),
		LastFailure: ns.LastFailure.DeepCopy(),
		InputBytes:  copyPtr(ns.InputBytes),
		LagBytes:    copyPtr(ns.LagBytes),
		Batches:     ns.Batches.DeepCopy(),
		Replicas:    copyPtr(ns.Replicas),
	}
	// A parallel node's attempts are numbered per slot.
	for _, s := range ns.Slots {
		n.Restarts += max(s.Attempt-1, 0)
	}
	for _, p := range ns.Ports {
		n.Ports = append(n.Ports, PortRecord{Name: p.Name, Bytes: p.Bytes, Sealed: p.Sealed})
	}
	if len(metrics) > 0 {
		n.Metrics = make(map[string]float64, len(metrics))
		for k, v := range metrics {
			n.Metrics[k] = v
		}
	}
	return n
}

func copyPtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// StartedByOf says what started run: the label names.StartedViaLabel when
// it holds a known value; else a queue (its queue labels), another run
// (spec.parentRun) or the console (names.LabelManagedBy), for Runs made
// before the label; else kubectl. A cron run names its Schedule (the
// label names.LabelSchedule).
func StartedByOf(run *v1alpha1.Run) StartedBy {
	l := run.Labels
	sb := StartedBy{Queue: l[names.LabelQueue], Item: l[names.LabelQueueItem], ParentRun: run.Spec.ParentRun}
	switch v := l[names.StartedViaLabel]; v {
	case names.StartedViaConsole, names.StartedViaMCP, names.StartedViaCLI, names.StartedViaQueue,
		names.StartedViaRun, names.StartedViaKubectl, names.StartedViaCron:
		sb.Via = v
		if v == names.StartedViaCron {
			sb.Schedule = l[names.LabelSchedule]
		}
		return sb
	}
	switch {
	case sb.Queue != "":
		sb.Via = names.StartedViaQueue
	case sb.ParentRun != "":
		sb.Via = names.StartedViaRun
	case l[names.LabelManagedBy] == names.ConsoleName:
		sb.Via = names.StartedViaConsole
	default:
		sb.Via = names.StartedViaKubectl
	}
	return sb
}

// FailureClass derives how an ended run failed, and the node it failed
// at: a Failed run that failed before any pod (FailedAtStart) is start; a
// Cancelled run the queue cancelled for its item timeout is timeout; a
// Failed run's class is its failed node's own (NodeFailureClasses), error
// when no node failed. Anything else has no class.
func FailureClass(run *v1alpha1.Run) (class, node string) {
	switch run.Status.Phase {
	case v1alpha1.RunCancelled:
		if _, ok := run.Annotations[names.AnnotationQueueTimeout]; ok {
			return FailureTimeout, ""
		}
		return "", ""
	case v1alpha1.RunFailed:
		if run.Status.FailedAtStart {
			return FailureStart, ""
		}
		classes, root := nodeClasses(run)
		if root == "" {
			return FailureError, ""
		}
		return classes[root], root
	}
	return "", ""
}

// NodeFailureClasses is the failure class of each failed node of run. A
// node with a failed node upstream of it (by the resolved topology) failed
// because of it: cascade. Without a topology, every failed node but the
// first by failure time is cascade. Any other failed node is oom when its
// newest failure was OOMKilled, else error.
func NodeFailureClasses(run *v1alpha1.Run) map[string]string {
	classes, _ := nodeClasses(run)
	return classes
}

// nodeClasses is NodeFailureClasses and the run's failed node: the first
// by failure time of the failed nodes that are not cascade.
func nodeClasses(run *v1alpha1.Run) (map[string]string, string) {
	st := &run.Status
	failed := map[string]*v1alpha1.NodeStatus{}
	var order []string
	for i := range st.Nodes {
		if ns := &st.Nodes[i]; ns.Phase == v1alpha1.NodeFailed {
			failed[ns.ID] = ns
			order = append(order, ns.ID)
		}
	}
	if len(order) == 0 {
		return nil, ""
	}
	upstream := map[string]string{}
	for _, rn := range st.Resolved {
		if rn.Input != nil {
			upstream[rn.ID] = rn.Input.Node
		}
	}
	cascade := map[string]bool{}
	if len(st.Resolved) > 0 {
		for _, id := range order {
			seen := map[string]bool{id: true}
			for up, ok := upstream[id]; ok && !seen[up]; up, ok = upstream[up] {
				seen[up] = true
				if failed[up] != nil {
					cascade[id] = true
					break
				}
			}
		}
	}
	root := ""
	var rootAt time.Time
	for _, id := range order {
		if cascade[id] {
			continue
		}
		f := newestFailure(failed[id])
		var at time.Time
		if f != nil {
			at = f.Time.Time
		}
		if root == "" || (!at.IsZero() && (rootAt.IsZero() || at.Before(rootAt))) {
			root, rootAt = id, at
		}
	}
	classes := make(map[string]string, len(order))
	for _, id := range order {
		switch {
		case cascade[id] || (len(st.Resolved) == 0 && id != root):
			classes[id] = FailureCascade
		case isOOM(newestFailure(failed[id])):
			classes[id] = FailureOOM
		default:
			classes[id] = FailureError
		}
	}
	return classes, root
}

// newestFailure is the latest of a node's last failure and its slots'.
func newestFailure(ns *v1alpha1.NodeStatus) *v1alpha1.NodeFailure {
	f := ns.LastFailure
	for i := range ns.Slots {
		if s := ns.Slots[i].LastFailure; s != nil && (f == nil || s.Time.After(f.Time.Time)) {
			f = s
		}
	}
	return f
}

func isOOM(f *v1alpha1.NodeFailure) bool { return f != nil && f.Reason == reasonOOMKilled }

// Summary is the one line written at the end of a run:
// "Imported 20,812 rows · 953 KB · in 2h 14m". Rows are the sum of the
// nodes' rows metric (left out when no node reports one); bytes the output
// ports of the nodes no other node reads (by r.Resolved), or of every node
// when those have none (left out when no node has a port); the duration
// from StartedAt to EndedAt (left out without both).
func Summary(r Record) string { return summary(r, r.Resolved) }

func summary(r Record, resolved []v1alpha1.ResolvedNode) string {
	var parts []string
	var rows float64
	hasRows := false
	for _, n := range r.Nodes {
		if v, ok := n.Metrics[rowsMetric]; ok {
			rows += v
			hasRows = true
		}
	}
	if hasRows {
		n := int64(math.Round(rows))
		unit := "rows"
		if n == 1 {
			unit = "row"
		}
		parts = append(parts, fmt.Sprintf("Imported %s %s", thousands(n), unit))
	}
	read := map[string]bool{}
	for _, rn := range resolved {
		if rn.Input != nil {
			read[rn.Input.Node] = true
		}
	}
	var sink, all int64
	sinkPorts, allPorts := 0, 0
	for _, n := range r.Nodes {
		for _, p := range n.Ports {
			all += p.Bytes
			allPorts++
			if !read[n.ID] {
				sink += p.Bytes
				sinkPorts++
			}
		}
	}
	switch {
	case sinkPorts > 0:
		parts = append(parts, formatBytes(sink))
	case allPorts > 0:
		parts = append(parts, formatBytes(all))
	}
	if r.StartedAt != nil && r.EndedAt != nil {
		parts = append(parts, "in "+formatDuration(r.EndedAt.Sub(*r.StartedAt)))
	}
	return strings.Join(parts, " · ")
}

// thousands writes n with commas between groups of three digits.
func thousands(n int64) string {
	s := strconv.FormatInt(n, 10)
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	var b strings.Builder
	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(c)
	}
	if neg {
		return "-" + b.String()
	}
	return b.String()
}

// formatBytes writes n in 1024-based units: one decimal below 10, none
// from 10 up.
func formatBytes(n int64) string {
	if n < 1024 {
		return fmt.Sprintf("%d B", n)
	}
	v := float64(n)
	unit := ""
	for _, u := range []string{"KB", "MB", "GB", "TB", "PB"} {
		if v < 1024 && unit != "" {
			break
		}
		v /= 1024
		unit = u
	}
	if v < 10 {
		return fmt.Sprintf("%.1f %s", v, unit)
	}
	return fmt.Sprintf("%.0f %s", v, unit)
}

// formatDuration writes d in the short form of a run list: 300ms, 42s, 2m 14s,
// 2h 14m, 2d 2h.
func formatDuration(d time.Duration) string {
	if d < time.Second {
		return fmt.Sprintf("%dms", d.Milliseconds())
	}
	s := int64(d / time.Second)
	switch {
	case s < 60:
		return fmt.Sprintf("%ds", s)
	case s < 3600:
		return fmt.Sprintf("%dm %ds", s/60, s%60)
	case s < 86400:
		return fmt.Sprintf("%dh %dm", s/3600, s%3600/60)
	}
	return fmt.Sprintf("%dd %dh", s/86400, s%86400/3600)
}
