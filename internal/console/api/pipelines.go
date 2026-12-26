package api

// Reading one Pipeline of an environment: its object as written in the
// Bundle (the desired state), with the operator's verdict on the live
// Pipeline the applier made from it.

import (
	"context"
	"encoding/json"
	"net/http"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

// verdict is the operator's verdict on p, from its Valid condition: nil
// and "" while it has none.
func verdict(p *v1alpha1.Pipeline) (*bool, string) {
	c := meta.FindStatusCondition(p.Status.Conditions, v1alpha1.ConditionValid)
	if c == nil {
		return nil, ""
	}
	valid := c.Status == metav1.ConditionTrue
	return &valid, c.Message
}

// desired reads the Bundle of namespace ns for a read: an empty one when
// there is none yet.
func (a *api) desired(ctx context.Context, ns string) (*v1alpha1.Bundle, error) {
	var b v1alpha1.Bundle
	err := a.Reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b)
	if apierrors.IsNotFound(err) {
		return &v1alpha1.Bundle{}, nil
	}
	return &b, err
}

type pipelineGet struct {
	Object json.RawMessage `json:"object"`
	// Valid and Message are the operator's verdict on the live Pipeline;
	// Valid is null while it has none (not applied yet).
	Valid           *bool  `json:"valid"`
	Message         string `json:"message"`
	Revision        int64  `json:"revision"`
	AppliedRevision int64  `json:"appliedRevision"`
	// ObjectRevision is the object's revision (objectRevision), also sent
	// as the ETag: a write's If-Match.
	ObjectRevision string `json:"objectRevision"`
}

// getPipeline answers one Pipeline of the Bundle; 404 when the Bundle
// holds none of the name.
func (a *api) getPipeline(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !isSubdomain(name) {
		writeError(w, http.StatusBadRequest, "Pipeline name %q is not a valid name", name)
		return
	}
	s, ok := a.resolve(w, r, false)
	if !ok {
		return
	}
	ctx := r.Context()
	b, err := a.desired(ctx, s.Namespace)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	out := pipelineGet{Revision: b.Spec.Revision, AppliedRevision: b.Status.AppliedRevision}
	if i := findObject(b.Spec.Objects, "Pipeline", name); i >= 0 && json.Valid(b.Spec.Objects[i].Raw) {
		out.Object = json.RawMessage(b.Spec.Objects[i].Raw)
		out.ObjectRevision = objectRevision(out.Object)
	}
	if out.Object == nil {
		writeError(w, http.StatusNotFound, "the Bundle holds no Pipeline %s", name)
		return
	}
	var p v1alpha1.Pipeline
	switch err := a.Reader.Get(ctx, client.ObjectKey{Namespace: s.Namespace, Name: name}, &p); {
	case err == nil:
		out.Valid, out.Message = verdict(&p)
	case !apierrors.IsNotFound(err):
		writeAPIError(w, err)
		return
	}
	w.Header().Set("ETag", `"`+out.ObjectRevision+`"`)
	writeJSON(w, http.StatusOK, out)
}
