package api

// Editing an environment's Bundle: the desired Pipelines, Queues,
// Schedules and Notifiers that the namespace's applier applies. The console never writes
// one of them itself; it replaces, adds or removes one object of the Bundle's
// spec.objects (others, their order and the Bundle's annotations are kept)
// under an optimistic lock with the next spec.revision, then waits for the
// applier to report that revision and, for a Pipeline, for the operator's
// Valid condition of the applied generation, and returns both.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/applier"
	"runnel.stream/runnel/internal/names"
	pl "runnel.stream/runnel/internal/pipeline"
)

const (
	// maxObjectBody caps the body of a Bundle object.
	maxObjectBody = 1 << 20
	// The default and longest wait for the applier (and operator), in
	// seconds; ?wait=0 does not wait.
	defaultWaitSeconds = 60
	maxWaitSeconds     = 120
)

// pollInterval is how often a write reads the Bundle (and Pipeline) while
// it waits.
const pollInterval = 500 * time.Millisecond

// bundleKinds maps the kind of a path to the object's kind.
var bundleKinds = map[string]string{"pipeline": "Pipeline", "queue": "Queue", "schedule": "Schedule", "notifier": "Notifier"}

// strippedMetadata are the metadata fields not stored in the Bundle: the
// namespace (the environment's) and those the applier strips too.
var strippedMetadata = append([]string{"namespace"}, names.BundleStrippedMetadata...)

// secretRef is a reference to a Secret in a Pipeline's or a Notifier's
// spec: where, and the name it holds.
type secretRef struct{ field, name string }

// podFields reads the fields of a Pipeline's nodes that reach the pods'
// Secrets or identity (api/v1alpha1 Node): every Secret reference
// (env[].valueFrom.secretKeyRef, envFrom[].secretRef, imagePullSecrets[])
// and any serviceAccountName that is neither empty nor "default" (bad),
// and any nodeSelector or tolerations, present at all (bad): a node
// written through the console is placed only by its nodeClass.
// Field names are matched exactly, as the API server's schema does; a
// value of the wrong type is left for the API server to refuse.
func podFields(obj map[string]any) (refs []secretRef, bad []string) {
	spec, _ := obj["spec"].(map[string]any)
	nodes, _ := spec["nodes"].([]any)
	name := func(m map[string]any) string {
		if m == nil {
			return ""
		}
		n, _ := m["name"].(string)
		return n
	}
	for i, n := range nodes {
		node, _ := n.(map[string]any)
		at := fmt.Sprintf("spec.nodes[%d]", i)
		if sa, ok := node["serviceAccountName"]; ok && sa != "" && sa != "default" {
			bad = append(bad, fmt.Sprintf("%s.serviceAccountName %q: a node runs as the namespace's default service account", at, fmt.Sprint(sa)))
		}
		for _, f := range []string{"nodeSelector", "tolerations"} {
			if _, ok := node[f]; ok {
				bad = append(bad, fmt.Sprintf("%s.%s: set through the console, a node uses nodeClass, not %s", at, f, f))
			}
		}
		env, _ := node["env"].([]any)
		for j, e := range env {
			ev, _ := e.(map[string]any)
			from, _ := ev["valueFrom"].(map[string]any)
			if ref, ok := from["secretKeyRef"]; ok {
				m, _ := ref.(map[string]any)
				refs = append(refs, secretRef{fmt.Sprintf("%s.env[%d].valueFrom.secretKeyRef", at, j), name(m)})
			}
		}
		envFrom, _ := node["envFrom"].([]any)
		for j, e := range envFrom {
			ef, _ := e.(map[string]any)
			if ref, ok := ef["secretRef"]; ok {
				m, _ := ref.(map[string]any)
				refs = append(refs, secretRef{fmt.Sprintf("%s.envFrom[%d].secretRef", at, j), name(m)})
			}
		}
		pull, _ := node["imagePullSecrets"].([]any)
		for j, p := range pull {
			m, _ := p.(map[string]any)
			refs = append(refs, secretRef{fmt.Sprintf("%s.imagePullSecrets[%d]", at, j), name(m)})
		}
	}
	return refs, bad
}

// checkSecretRefs refuses a reference, in an object of kind, to a Secret
// the console did not make (not recorded on b): an agent writing the
// Bundle may hand a node or a Notifier only the Secrets a person set in
// the console.
func checkSecretRefs(kind string, refs []secretRef, b *v1alpha1.Bundle) error {
	ours := managed(b)
	for _, r := range refs {
		if !slices.Contains(ours, r.name) {
			return &bundleError{code: http.StatusBadRequest, msg: fmt.Sprintf(
				"%s names Secret %q, which was not set in the console; a %s written through the Bundle may use only Secrets set in the console (recorded in %s)",
				r.field, r.name, kind, names.AnnotationConsoleSecrets)}
		}
	}
	return nil
}

// bundleError is an answer an edit of the Bundle gives up with. A 412
// (a precondition failed) carries the stored object's revision, "" when
// there is none.
type bundleError struct {
	code     int
	msg      string
	revision string
}

func (e *bundleError) Error() string { return e.msg }

// bundleTarget checks the kind and name of the path; it answers itself
// (404) when it returns false. A name is a DNS subdomain; for a write
// (put) a Schedule's, a Queue's or a Notifier's is a DNS label, as their
// CRDs check, so
// a name the applier could never apply is not written. A delete takes any
// subdomain, so such a name already in the Bundle (by hand, or from an
// older console) can still be removed.
func bundleTarget(w http.ResponseWriter, r *http.Request, put bool) (kind, name string, ok bool) {
	kind, ok = bundleKinds[r.PathValue("kind")]
	if !ok {
		writeError(w, http.StatusNotFound, "no Bundle object kind %q (pipeline, queue, schedule or notifier)", r.PathValue("kind"))
		return "", "", false
	}
	name = r.PathValue("name")
	labelOnly := put && (kind == "Schedule" || kind == "Queue" || kind == "Notifier")
	if !isSubdomain(name) || labelOnly && !isLabel(name) {
		writeError(w, http.StatusNotFound, "no %s %q", kind, name)
		return "", "", false
	}
	return kind, name, true
}

// waitParam reads ?wait=<seconds>: default defaultWaitSeconds, at most
// maxWaitSeconds, 0 for no wait.
func waitParam(w http.ResponseWriter, r *http.Request) (int, bool) {
	s := r.URL.Query().Get("wait")
	if s == "" {
		return defaultWaitSeconds, true
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 {
		writeError(w, http.StatusBadRequest, "wait must be a number of seconds, 0 to %d", maxWaitSeconds)
		return 0, false
	}
	return min(n, maxWaitSeconds), true
}

// readObject reads the body, one JSON object of at most maxObjectBody
// bytes, and checks it is the kind and name of the path. Numbers are kept
// as written. It answers itself (400) when it returns false.
func readObject(w http.ResponseWriter, r *http.Request, kind, name string) (map[string]any, bool) {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxObjectBody))
	dec.UseNumber()
	var v any
	err := dec.Decode(&v)
	if err == nil {
		if _, terr := dec.Token(); terr != io.EOF {
			err = errors.New("data after the JSON value")
		}
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: %v", err)
		return nil, false
	}
	obj, ok := v.(map[string]any)
	if !ok {
		writeError(w, http.StatusBadRequest, "the body must be a JSON object: a %s", kind)
		return nil, false
	}
	gv := v1alpha1.GroupVersion.String()
	if av, _ := obj["apiVersion"].(string); av != gv {
		writeError(w, http.StatusBadRequest, "apiVersion must be %s", gv)
		return nil, false
	}
	if k, _ := obj["kind"].(string); k != kind {
		writeError(w, http.StatusBadRequest, "kind must be %s, as the path says", kind)
		return nil, false
	}
	md, ok := obj["metadata"].(map[string]any)
	if !ok {
		writeError(w, http.StatusBadRequest, "metadata must be an object with the name %s", name)
		return nil, false
	}
	if n, _ := md["name"].(string); n != name {
		writeError(w, http.StatusBadRequest, "metadata.name must be %s, as the path says", name)
		return nil, false
	}
	if ns, present := md["namespace"]; present {
		if _, ok := ns.(string); !ok {
			writeError(w, http.StatusBadRequest, "metadata.namespace must be a string")
			return nil, false
		}
	}
	return obj, true
}

// prepareObject checks the object's namespace (none, or ns) and removes
// what the server sets.
func prepareObject(w http.ResponseWriter, obj map[string]any, ns string) bool {
	md := obj["metadata"].(map[string]any)
	if n, _ := md["namespace"].(string); n != "" && n != ns {
		writeError(w, http.StatusBadRequest, "metadata.namespace %s is not this environment's namespace %s; leave it out", n, ns)
		return false
	}
	for _, f := range strippedMetadata {
		delete(md, f)
	}
	delete(obj, "status")
	return true
}

// layoutField names the layout annotation in error messages.
var layoutField = fmt.Sprintf("metadata.annotations[%q]", names.AnnotationLayout)

// takeLayout checks a Pipeline's layout annotation (names.AnnotationLayout)
// and reports whether the object sets it. A value of {} asks to remove the
// layout: the key is taken out of obj (and annotations with it when that
// leaves none), and sent is still true, so that the stored layout is not
// kept. Annotations that are not an object are left for the API server.
func takeLayout(obj map[string]any) (sent bool, err error) {
	md := obj["metadata"].(map[string]any)
	ann, _ := md["annotations"].(map[string]any)
	v, ok := ann[names.AnnotationLayout]
	if !ok {
		return false, nil
	}
	s, ok := v.(string)
	if !ok {
		return false, fmt.Errorf("%s must be a string holding a JSON object of node positions", layoutField)
	}
	n, err := checkLayout(s)
	if err != nil {
		return false, err
	}
	if n == 0 {
		delete(ann, names.AnnotationLayout)
		if len(ann) == 0 {
			delete(md, "annotations")
		}
	}
	return true, nil
}

// checkLayout checks a layout value: at most names.MaxLayoutBytes, a JSON
// object whose every member is {"x": n, "y": n} with finite numbers. It
// returns the number of positions.
func checkLayout(s string) (int, error) {
	if len(s) > names.MaxLayoutBytes {
		return 0, fmt.Errorf("%s is %d bytes; it may hold at most 64 KiB (%d bytes)", layoutField, len(s), names.MaxLayoutBytes)
	}
	bad := fmt.Errorf(`%s must be a JSON object {"<nodeId>": {"x": <number>, "y": <number>}}`, layoutField)
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var layout map[string]map[string]any
	if dec.Decode(&layout) != nil || layout == nil {
		return 0, bad
	}
	if _, err := dec.Token(); err != io.EOF {
		return 0, bad
	}
	for id, pos := range layout {
		if len(pos) != 2 {
			return 0, fmt.Errorf("%s: node %q: a position is {\"x\": <number>, \"y\": <number>}", layoutField, id)
		}
		for _, k := range []string{"x", "y"} {
			num, ok := pos[k].(json.Number)
			if !ok {
				return 0, fmt.Errorf("%s: node %q: %s must be a number", layoutField, id, k)
			}
			if f, err := num.Float64(); err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
				return 0, fmt.Errorf("%s: node %q: %s must be a finite number", layoutField, id, k)
			}
		}
	}
	return len(layout), nil
}

// storedLayout is the layout annotation of a stored Bundle object; "" when
// it has none.
func storedLayout(o runtime.RawExtension) string {
	var m struct {
		Metadata struct {
			Annotations map[string]string `json:"annotations"`
		} `json:"metadata"`
	}
	_ = json.Unmarshal(o.Raw, &m)
	return m.Metadata.Annotations[names.AnnotationLayout]
}

// withLayout is obj with the layout annotation set to layout, obj itself
// unchanged; obj as it is when layout is empty or its annotations are not
// an object.
func withLayout(obj map[string]any, layout string) map[string]any {
	md := obj["metadata"].(map[string]any)
	old, isMap := md["annotations"].(map[string]any)
	if layout == "" || (md["annotations"] != nil && !isMap) {
		return obj
	}
	ann := make(map[string]any, len(old)+1)
	for k, v := range old {
		ann[k] = v
	}
	ann[names.AnnotationLayout] = layout
	md2 := make(map[string]any, len(md)+1)
	for k, v := range md {
		md2[k] = v
	}
	md2["annotations"] = ann
	out := make(map[string]any, len(obj))
	for k, v := range obj {
		out[k] = v
	}
	out["metadata"] = md2
	return out
}

// objectID is the kind and name of a Bundle object; empty for one that
// does not decode.
func objectID(ext runtime.RawExtension) (kind, name string) {
	var m struct {
		Kind     string `json:"kind"`
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
	}
	if json.Unmarshal(ext.Raw, &m) != nil {
		return "", ""
	}
	return m.Kind, m.Metadata.Name
}

// findObject is the index of the first object kind/name of objects; -1
// when there is none. A Bundle holding two of one kind and name counts the
// first, as the reads and writes here do.
func findObject(objects []runtime.RawExtension, kind, name string) int {
	return slices.IndexFunc(objects, func(o runtime.RawExtension) bool {
		k, n := objectID(o)
		return k == kind && n == name
	})
}

// objectRevision is the first 16 hex digits of the SHA-256 of raw's
// canonical form: decoded with json.Number, encoded by encoding/json
// (sorted keys, HTML escaping off, no trailing newline). Undecodable: "".
// The canonical form keeps it when the API server re-encodes the object
// (key order, escapes); a number it may rewrite (1.0 as 1, 3e2 as 300), so
// a write answers the revision of the object as the API server stored it.
func objectRevision(raw []byte) string {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return ""
	}
	if _, err := dec.Token(); err != io.EOF {
		return ""
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if enc.Encode(v) != nil {
		return ""
	}
	sum := sha256.Sum256(bytes.TrimSuffix(buf.Bytes(), []byte("\n")))
	return hex.EncodeToString(sum[:8])
}

// precondition is a write's condition on the stored object: If-Match with
// a revision, or If-None-Match: * (absent). The zero value is none.
type precondition struct {
	match  string
	absent bool
}

// revisionTag is a strong entity tag holding an object revision.
var revisionTag = regexp.MustCompile(`^"[0-9a-f]{16}"$`)

// readPrecondition reads If-Match (exactly one strong tag of an object
// revision) and, when noneMatch, If-None-Match (exactly *); not both. It
// answers itself (400) when it returns false.
func readPrecondition(w http.ResponseWriter, r *http.Request, noneMatch bool) (precondition, bool) {
	im, inm := r.Header.Values("If-Match"), r.Header.Values("If-None-Match")
	switch {
	case len(inm) > 0 && !noneMatch:
		writeError(w, http.StatusBadRequest, "If-None-Match is not accepted on DELETE; send If-Match")
	case len(im) > 0 && len(inm) > 0:
		writeError(w, http.StatusBadRequest, "send If-Match or If-None-Match, not both")
	case len(im) > 0:
		if len(im) != 1 || !revisionTag.MatchString(im[0]) {
			writeError(w, http.StatusBadRequest, `If-Match must be one strong entity tag holding an object revision: "<16 lowercase hex digits>"`)
			break
		}
		return precondition{match: strings.Trim(im[0], `"`)}, true
	case len(inm) > 0:
		if len(inm) != 1 || inm[0] != "*" {
			writeError(w, http.StatusBadRequest, "If-None-Match must be *")
			break
		}
		return precondition{absent: true}, true
	default:
		return precondition{}, true
	}
	return precondition{}, false
}

// check refuses (412) a write whose condition the object kind/name of b
// does not meet: If-Match when it is gone or its revision differs,
// If-None-Match when it exists.
func (p precondition) check(b *v1alpha1.Bundle, kind, name string) error {
	if p == (precondition{}) {
		return nil
	}
	cur := ""
	i := findObject(b.Spec.Objects, kind, name)
	if i >= 0 {
		cur = objectRevision(b.Spec.Objects[i].Raw)
	}
	switch {
	case p.match != "" && (i < 0 || cur != p.match):
		return &bundleError{code: http.StatusPreconditionFailed, msg: fmt.Sprintf("%s %s was changed since it was read", kind, name), revision: cur}
	case p.absent && i >= 0:
		return &bundleError{code: http.StatusPreconditionFailed, msg: fmt.Sprintf("%s %s already exists", kind, name), revision: cur}
	}
	return nil
}

// editBundle applies edit to the Bundle of ns and writes it with the next
// revision under an optimistic lock, retrying a conflict (5 attempts in
// all). It is refused while the Bundle is being removed, checked on each
// attempt. It returns the Bundle as the API server stored it.
func (a *api) editBundle(ctx context.Context, ns string, edit func(*v1alpha1.Bundle) error) (*v1alpha1.Bundle, error) {
	var out *v1alpha1.Bundle
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var b v1alpha1.Bundle
		if err := a.Reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b); err != nil {
			if apierrors.IsNotFound(err) {
				return &bundleError{code: http.StatusConflict, msg: "the environment has no Bundle yet; retry"}
			}
			return err
		}
		if b.Annotations[names.AnnotationRemoving] != "" {
			return &bundleError{code: http.StatusConflict, msg: "the environment is being removed"}
		}
		if err := edit(&b); err != nil {
			return err
		}
		b.Spec.Revision++
		if err := a.Client.Update(ctx, &b); err != nil {
			return err
		}
		out = &b
		return nil
	})
	return out, err
}

// writeEditError answers with the error of editBundle.
func writeEditError(w http.ResponseWriter, err error) {
	var be *bundleError
	switch {
	case errors.As(err, &be) && be.code == http.StatusPreconditionFailed:
		writeJSON(w, be.code, map[string]string{"error": be.msg, "message": be.msg, "objectRevision": be.revision})
	case errors.As(err, &be):
		writeError(w, be.code, "%s", be.msg)
	case apierrors.IsConflict(err):
		writeError(w, http.StatusConflict, "the Bundle kept changing meanwhile; retry")
	case tooLarge(err):
		writeError(w, http.StatusRequestEntityTooLarge,
			"the environment's Bundle is full: the API server refused it as too large (%v); remove or shrink objects", err)
	default:
		writeAPIError(w, err)
	}
}

// tooLarge reports whether err is the API server refusing an object for its
// size: the request body over its limit (413), or etcd's limit on a value
// ("request is too large").
func tooLarge(err error) bool {
	return apierrors.IsRequestEntityTooLargeError(err) || strings.Contains(err.Error(), "request is too large")
}

// writeResult is the answer to a Bundle write once waited for.
type writeResult struct {
	Revision int64 `json:"revision"`
	// Applied and Message are the applier's outcome for the object (for a
	// removal: whether the prune succeeded, and the Bundle's message).
	Applied bool   `json:"applied"`
	Message string `json:"message"`
	// Valid is the operator's verdict on a Pipeline that applied; null
	// for a Queue or an object not applied.
	Valid        *bool  `json:"valid"`
	ValidMessage string `json:"validMessage"`
	// ObjectRevision is the written object's revision (objectRevision);
	// absent for a removal.
	ObjectRevision string `json:"objectRevision,omitempty"`
}

// timeoutResult is the answer when the wait ran out; the write stays.
type timeoutResult struct {
	Revision       int64  `json:"revision"`
	Applied        *bool  `json:"applied,omitempty"`
	Message        string `json:"message"`
	Error          string `json:"error"`
	ObjectRevision string `json:"objectRevision,omitempty"`
}

// await waits up to seconds for the applier to report revision rev of the
// Bundle of ns and, when kind is set, its outcome for the object kind/name;
// for a Pipeline that applied, also for the operator's Valid condition of
// the Pipeline's generation. A false ok means the wait ran out (res then
// carries what is known and msg says what was missing). A read that fails
// is tried again at the next tick, until the deadline.
func (a *api) await(ctx context.Context, ns string, rev int64, kind, name string, seconds int) (res writeResult, ok bool, msg string) {
	res.Revision = rev
	ctx, cancel := context.WithTimeout(ctx, time.Duration(seconds)*time.Second)
	defer cancel()
	tick := time.NewTicker(pollInterval)
	defer tick.Stop()
	sleep := func() bool {
		select {
		case <-ctx.Done():
			return false
		case <-tick.C:
			return true
		}
	}
	for {
		var b v1alpha1.Bundle
		err := a.Reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b)
		if err == nil && b.Status.AppliedRevision >= rev {
			if kind == "" { // a removal
				res.Applied = true
				if c := meta.FindStatusCondition(b.Status.Conditions, applier.ConditionApplied); c != nil {
					res.Applied, res.Message = c.Reason != applier.ReasonPruneFailed, c.Message
				}
				return res, true, ""
			}
			i := slices.IndexFunc(b.Status.Objects, func(o v1alpha1.BundleObjectStatus) bool { return o.Kind == kind && o.Name == name })
			if i < 0 {
				res.Message = fmt.Sprintf("revision %d of the Bundle no longer holds %s %s", b.Status.AppliedRevision, kind, name)
				return res, true, ""
			}
			res.Applied, res.Message = b.Status.Objects[i].Applied, b.Status.Objects[i].Message
			break
		}
		if !sleep() {
			return res, false, fmt.Sprintf("the applier did not report within %ds; the write stays (revision %d)", seconds, rev)
		}
	}
	if kind != "Pipeline" || !res.Applied {
		return res, true, ""
	}
	for {
		var p v1alpha1.Pipeline
		if err := a.Reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &p); err == nil {
			if c := meta.FindStatusCondition(p.Status.Conditions, v1alpha1.ConditionValid); c != nil && c.ObservedGeneration >= p.Generation {
				valid := c.Status == metav1.ConditionTrue
				res.Valid, res.ValidMessage = &valid, c.Message
				if valid {
					for _, warn := range []string{a.missingClasses(ctx, ns, p.Spec.Nodes), a.broadNeeds(ctx, p.Spec.Nodes)} {
						if warn != "" {
							res.ValidMessage = strings.TrimPrefix(res.ValidMessage+"; "+warn, "; ")
						}
					}
				}
				return res, true, ""
			}
		}
		if !sleep() {
			return res, false, fmt.Sprintf("applied, but the operator did not report the Pipeline's validity within %ds; the write stays (revision %d)", seconds, rev)
		}
	}
}

// missingClasses warns of each node whose class (its own nodeClass, else
// the namespace's default, as the operator resolves it) does not exist: the
// Pipeline is valid, but its runs will fail at their start. A read that
// fails gives no warning; the operator has the last word.
func (a *api) missingClasses(ctx context.Context, ns string, nodes []v1alpha1.Node) string {
	var n corev1.Namespace
	def := ""
	if err := a.Reader.Get(ctx, client.ObjectKey{Name: ns}, &n); err == nil {
		def = n.Annotations[names.AnnotationNodeClass]
	}
	exists := map[string]bool{}
	var warn []string
	for _, node := range nodes {
		class := node.NodeClass
		if class == "" {
			class = def
		}
		if class == "" {
			continue
		}
		ok, seen := exists[class]
		if !seen {
			var nc v1alpha1.NodeClass
			err := a.Reader.Get(ctx, client.ObjectKey{Name: class}, &nc)
			ok = !apierrors.IsNotFound(err)
			exists[class] = ok
		}
		if !ok {
			warn = append(warn, fmt.Sprintf("warning: node %q: node class %q does not exist; its runs will fail at their start", node.ID, class))
		}
	}
	return strings.Join(warn, "; ")
}

// broadNeeds warns of each node whose credentials the broker grants more
// broadly than its author may mean: an aws need whose permissions name
// actions but no resources, or the resource "*" (the session policy allows
// every resource for those actions), and a gcp need that names no scopes (the token gets the
// full cloud-platform scope). A node's needs are its rill's, narrowed by
// its own, as the operator resolves them, without those of a kind the node
// refuses (an empty name in its credentials); an image's own label is not
// read here. A rill that cannot be read gives no warning.
func (a *api) broadNeeds(ctx context.Context, nodes []v1alpha1.Node) string {
	var warn []string
	for _, node := range nodes {
		var desc *pl.Descriptor
		if name, version, ok := strings.Cut(node.Rill, "@"); ok {
			var rl v1alpha1.Rill
			if err := a.Reader.Get(ctx, client.ObjectKey{Name: name}, &rl); err == nil {
				if i := slices.IndexFunc(rl.Spec.Versions, func(v v1alpha1.RillVersion) bool { return v.Version == version }); i >= 0 {
					d := descriptor(&rl.Spec.Versions[i])
					desc = &d
				}
			}
		}
		for _, need := range pl.NodeNeeds(node, desc) {
			if name, named := node.Credentials[need.Kind]; named && name == "" {
				continue
			}
			switch {
			case need.Kind == pl.NeedAWS && need.Permissions != nil && len(need.Permissions.Actions) > 0 && len(need.Permissions.Resources) == 0:
				warn = append(warn, fmt.Sprintf("warning: node %q: its aws permissions name actions but no resources: the session allows all resources for these actions", node.ID))
			case need.Kind == pl.NeedAWS && need.Permissions != nil && len(need.Permissions.Actions) > 0 && slices.Contains(need.Permissions.Resources, "*"):
				warn = append(warn, fmt.Sprintf("warning: node %q: its aws permissions name the resource \"*\": the session allows all resources for these actions", node.ID))
			case need.Kind == pl.NeedGCP && len(need.Scopes) == 0:
				warn = append(warn, fmt.Sprintf("warning: node %q: its gcp need names no scopes: it gets the full cloud-platform scope", node.ID))
			}
		}
	}
	return strings.Join(warn, "; ")
}

// answer writes the outcome of a Bundle write: 202 when not waited for,
// 200 with the result, 504 when the wait ran out. objRev is the written
// object's revision, answered in each and as the ETag; "" for a removal.
func (a *api) answer(w http.ResponseWriter, r *http.Request, ns string, rev int64, kind, name, objRev string, seconds int) {
	if objRev != "" {
		w.Header().Set("ETag", `"`+objRev+`"`)
	}
	if seconds == 0 {
		out := map[string]any{"revision": rev, "message": "written; not waiting for the applier"}
		if objRev != "" {
			out["objectRevision"] = objRev
		}
		writeJSON(w, http.StatusAccepted, out)
		return
	}
	res, ok, msg := a.await(r.Context(), ns, rev, kind, name, seconds)
	res.ObjectRevision = objRev
	switch {
	case !ok:
		t := timeoutResult{Revision: rev, Message: msg, Error: msg, ObjectRevision: objRev}
		if res.Applied {
			t.Applied = &res.Applied
		}
		writeJSON(w, http.StatusGatewayTimeout, t)
	default:
		writeJSON(w, http.StatusOK, res)
	}
}

func (a *api) putBundleObject(w http.ResponseWriter, r *http.Request) {
	kind, name, ok := bundleTarget(w, r, true)
	if !ok {
		return
	}
	seconds, ok := waitParam(w, r)
	if !ok {
		return
	}
	pre, ok := readPrecondition(w, r, true)
	if !ok {
		return
	}
	obj, ok := readObject(w, r, kind, name)
	if !ok {
		return
	}
	if kind == "Schedule" {
		if err := checkScheduleObject(obj, a.Now()); err != nil {
			writeError(w, http.StatusBadRequest, "%v", err)
			return
		}
	}
	var refs []secretRef
	if kind == "Notifier" {
		var err error
		if refs, err = checkNotifierObject(obj); err != nil {
			writeError(w, http.StatusBadRequest, "%v", err)
			return
		}
	}
	if kind == "Pipeline" { // a Queue's or a Schedule's spec holds no pod fields
		var bad []string
		if refs, bad = podFields(obj); len(bad) > 0 {
			writeError(w, http.StatusBadRequest, "%s", strings.Join(bad, "; "))
			return
		}
	}
	// A Pipeline that does not send its layout keeps the stored one.
	keepLayout := false
	if kind == "Pipeline" {
		sent, err := takeLayout(obj)
		if err != nil {
			writeError(w, http.StatusBadRequest, "%v", err)
			return
		}
		keepLayout = !sent
	}
	s, ok := a.resolve(w, r, true)
	if !ok {
		return
	}
	if !prepareObject(w, obj, s.Namespace) {
		return
	}
	b, err := a.editBundle(r.Context(), s.Namespace, func(b *v1alpha1.Bundle) error {
		// Against the object and the record as of this attempt's read.
		if err := pre.check(b, kind, name); err != nil {
			return err
		}
		if err := checkSecretRefs(kind, refs, b); err != nil {
			return err
		}
		i := findObject(b.Spec.Objects, kind, name)
		out := obj
		if keepLayout && i >= 0 {
			out = withLayout(obj, storedLayout(b.Spec.Objects[i]))
		}
		raw, err := json.Marshal(out)
		if err != nil {
			return fmt.Errorf("encode object: %w", err)
		}
		replaced := false
		objects := make([]runtime.RawExtension, 0, len(b.Spec.Objects)+1)
		for _, o := range b.Spec.Objects {
			if k, n := objectID(o); k == kind && n == name {
				if !replaced { // in place; a duplicate after it goes
					objects = append(objects, runtime.RawExtension{Raw: raw})
					replaced = true
				}
				continue
			}
			objects = append(objects, o)
		}
		if !replaced {
			objects = append(objects, runtime.RawExtension{Raw: raw})
		}
		b.Spec.Objects = objects
		return nil
	})
	if err != nil {
		writeEditError(w, err)
		return
	}
	// The object as stored, which may differ from the body (a kept layout).
	objRev := ""
	if i := findObject(b.Spec.Objects, kind, name); i >= 0 {
		objRev = objectRevision(b.Spec.Objects[i].Raw)
	}
	a.answer(w, r, s.Namespace, b.Spec.Revision, kind, name, objRev, seconds)
}

func (a *api) deleteBundleObject(w http.ResponseWriter, r *http.Request) {
	kind, name, ok := bundleTarget(w, r, false)
	if !ok {
		return
	}
	seconds, ok := waitParam(w, r)
	if !ok {
		return
	}
	pre, ok := readPrecondition(w, r, false)
	if !ok {
		return
	}
	s, ok := a.resolve(w, r, true)
	if !ok {
		return
	}
	b, err := a.editBundle(r.Context(), s.Namespace, func(b *v1alpha1.Bundle) error {
		if err := pre.check(b, kind, name); err != nil {
			return err
		}
		n := len(b.Spec.Objects)
		b.Spec.Objects = slices.DeleteFunc(b.Spec.Objects, func(o runtime.RawExtension) bool {
			k, nm := objectID(o)
			return k == kind && nm == name
		})
		if len(b.Spec.Objects) == n {
			return &bundleError{code: http.StatusNotFound, msg: fmt.Sprintf("the Bundle holds no %s %s", kind, name)}
		}
		return nil
	})
	if err != nil {
		writeEditError(w, err)
		return
	}
	a.answer(w, r, s.Namespace, b.Spec.Revision, "", "", "", seconds)
}

type bundleSpecView struct {
	Revision        int64             `json:"revision"`
	AppliedRevision int64             `json:"appliedRevision"`
	Objects         []json.RawMessage `json:"objects"`
	// ObjectRevisions holds each object's revision (objectRevision), in
	// the order of Objects.
	ObjectRevisions []string `json:"objectRevisions"`
}

// getBundle answers the desired state: the Bundle's objects as stored.
func (a *api) getBundle(w http.ResponseWriter, r *http.Request) {
	s, ok := a.resolve(w, r, false)
	if !ok {
		return
	}
	b, err := a.desired(r.Context(), s.Namespace)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	out := bundleSpecView{Revision: b.Spec.Revision, AppliedRevision: b.Status.AppliedRevision,
		Objects: []json.RawMessage{}, ObjectRevisions: []string{}}
	for _, o := range b.Spec.Objects {
		if json.Valid(o.Raw) {
			out.Objects = append(out.Objects, json.RawMessage(o.Raw))
			out.ObjectRevisions = append(out.ObjectRevisions, objectRevision(o.Raw))
		}
	}
	writeJSON(w, http.StatusOK, out)
}
