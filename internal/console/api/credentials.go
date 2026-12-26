package api

// Credentials: the cluster-scoped Credentials the broker mints short-lived
// credentials from, their grants to projects and defaults, and their
// long-lived material, written (the Secret cred-<name> in
// names.CredentialsNamespace, package credential) and never read or
// returned: the console holds no get or list on Secrets there. A
// Credential a live Run froze is not deleted. Every change is written to
// the audit log, naming keys, never values.

import (
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/credential"
	"runnel.stream/runnel/internal/names"
)

// maxMaterialBody caps the body of a material write.
const maxMaterialBody = 1 << 20

// sourceChangedNote answers a PUT that changed the source type of a
// Credential with material: its keys may not fit the new source.
const sourceChangedNote = "source type changed: write material again"

type credentialStatus struct {
	LastMint        string `json:"lastMint,omitempty"`
	LastFailure     string `json:"lastFailure,omitempty"`
	LastFailureTime string `json:"lastFailureTime,omitempty"`
}

type credentialView struct {
	Name        string                    `json:"name"`
	Kind        string                    `json:"kind"`
	Source      v1alpha1.CredentialSource `json:"source"`
	Projects    []string                  `json:"projects"`
	DefaultFor  []string                  `json:"defaultFor"`
	Description string                    `json:"description"`
	Status      credentialStatus          `json:"status"`
	// Warning says what a person should know of the source.
	Warning string `json:"warning,omitempty"`
	// Note, in a PUT's answer only, says what the change asks of the
	// person.
	Note string `json:"note,omitempty"`
}

func credentialSummary(c *v1alpha1.Credential) credentialView {
	v := credentialView{Name: c.Name, Kind: c.Spec.Kind, Source: c.Spec.Source, Projects: c.Spec.Projects,
		DefaultFor: c.Spec.DefaultFor, Description: c.Spec.Description, Warning: credential.Warning(c),
		Status: credentialStatus{LastMint: timestamp(c.Status.LastMint), LastFailure: c.Status.LastFailure,
			LastFailureTime: timestamp(c.Status.LastFailureTime)}}
	if v.Projects == nil {
		v.Projects = []string{}
	}
	if v.DefaultFor == nil {
		v.DefaultFor = []string{}
	}
	return v
}

func (a *api) listCredentials(w http.ResponseWriter, r *http.Request) {
	var list v1alpha1.CredentialList
	if err := a.Reader.List(r.Context(), &list); err != nil {
		writeAPIError(w, err)
		return
	}
	slices.SortFunc(list.Items, func(x, y v1alpha1.Credential) int { return strings.Compare(x.Name, y.Name) })
	out := make([]credentialView, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, credentialSummary(&list.Items[i]))
	}
	writeJSON(w, http.StatusOK, out)
}

// getCredential reads the Credential name; it answers itself when it
// returns false.
func (a *api) getCredential(w http.ResponseWriter, r *http.Request, name string) (*v1alpha1.Credential, bool) {
	if !isLabel(name) {
		writeError(w, http.StatusNotFound, "credential %s does not exist", name)
		return nil, false
	}
	var c v1alpha1.Credential
	if err := a.Reader.Get(r.Context(), client.ObjectKey{Name: name}, &c); err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "credential %s does not exist", name)
			return nil, false
		}
		writeAPIError(w, err)
		return nil, false
	}
	return &c, true
}

// putCredential creates the Credential or changes its source, grants,
// defaults and description; its kind never changes (Pipelines and frozen
// Runs name it for that kind). spec.secretName is the console's:
// cred-<name> for a source that needs material; for gcp-impersonate it is
// set once material is written.
func (a *api) putCredential(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var body struct {
		Kind        string                    `json:"kind"`
		Source      v1alpha1.CredentialSource `json:"source"`
		Projects    []string                  `json:"projects,omitempty"`
		DefaultFor  []string                  `json:"defaultFor,omitempty"`
		Description string                    `json:"description,omitempty"`
	}
	if !decode(w, r, maxBody, &body) {
		return
	}
	if !isLabel(name) {
		writeError(w, http.StatusBadRequest, "credential name %q is not a DNS label", name)
		return
	}
	if body.Kind == "" || body.Source.Type == "" {
		writeError(w, http.StatusBadRequest, "kind (gcp, aws or static) and source.type are required")
		return
	}
	spec := v1alpha1.CredentialSpec{Kind: body.Kind, Source: body.Source, Projects: body.Projects,
		DefaultFor: body.DefaultFor, Description: body.Description}
	if credential.NeedsMaterial(spec.Source.Type) {
		spec.SecretName = credential.SecretName(name)
	}
	ctx := r.Context()
	var c v1alpha1.Credential
	err := a.Reader.Get(ctx, client.ObjectKey{Name: name}, &c)
	code, note := http.StatusOK, ""
	switch {
	case apierrors.IsNotFound(err):
		c = v1alpha1.Credential{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: spec}
		if err := a.Client.Create(ctx, &c); err != nil {
			writeAPIError(w, err)
			return
		}
		code = http.StatusCreated
	case err != nil:
		writeAPIError(w, err)
		return
	default:
		if c.Spec.Kind != spec.Kind {
			writeError(w, http.StatusConflict, "credential %s is of kind %s: the kind is immutable; add another credential instead", name, c.Spec.Kind)
			return
		}
		if spec.SecretName == "" {
			spec.SecretName = c.Spec.SecretName // impersonation keeps the key it was given
		}
		if c.Spec.Source.Type != spec.Source.Type && spec.SecretName != "" {
			note = sourceChangedNote
		}
		c.Spec = spec
		if err := a.Client.Update(ctx, &c); err != nil {
			if apierrors.IsConflict(err) {
				writeError(w, http.StatusConflict, "credential %s changed meanwhile; retry", name)
				return
			}
			writeAPIError(w, err)
			return
		}
	}
	a.audit("credential put "+name, "credential", name, "kind", c.Spec.Kind, "source", c.Spec.Source.Type,
		"projects", c.Spec.Projects, "defaultFor", c.Spec.DefaultFor)
	v := credentialSummary(&c)
	v.Note = note
	writeJSON(w, code, v)
}

// putMaterial writes the Credential's material, replacing any before it,
// and points the Credential at it. Values are never returned or logged.
func (a *api) putMaterial(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var body struct {
		Values map[string]string `json:"values"`
	}
	if !decodeQuiet(w, r, maxMaterialBody, &body) {
		return
	}
	c, ok := a.getCredential(w, r, name)
	if !ok {
		return
	}
	values := make(map[string][]byte, len(body.Values))
	for k, v := range body.Values {
		values[k] = []byte(v)
	}
	if err := credential.CheckMaterial(c.Spec.Source.Type, values); err != nil {
		writeError(w, http.StatusBadRequest, "credential %s: %s", name, err.Error())
		return
	}
	ctx := r.Context()
	secret := credential.NewSecret(c, values)
	if err := credential.WriteSecret(ctx, a.Client, secret); err != nil {
		// The API server's message names the object, never the data.
		writeAPIError(w, err)
		return
	}
	keys := slices.Sorted(maps.Keys(values))
	if c.Spec.SecretName != secret.Name {
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var cur v1alpha1.Credential
			if err := a.Reader.Get(ctx, client.ObjectKey{Name: name}, &cur); err != nil {
				return err
			}
			cur.Spec.SecretName = secret.Name
			return a.Client.Update(ctx, &cur)
		})
		if err != nil {
			a.audit("credential material "+name+" written, credential not pointed at it", "credential", name,
				"secret", names.CredentialsNamespace+"/"+secret.Name, "keys", keys, "err", err.Error())
			writeAPIError(w, err)
			return
		}
	}
	a.audit("credential material "+name, "credential", name, "source", c.Spec.Source.Type,
		"secret", names.CredentialsNamespace+"/"+secret.Name, "keys", keys)
	w.WriteHeader(http.StatusNoContent)
}

// deleteCredential deletes a Credential no live Run froze, and its
// material.
func (a *api) deleteCredential(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	c, ok := a.getCredential(w, r, name)
	if !ok {
		return
	}
	err := credential.Delete(r.Context(), a.Client, a.Reader, c)
	var inUse *credential.InUseError
	switch {
	case errors.As(err, &inUse):
		writeJSON(w, http.StatusConflict, map[string]any{"error": inUse.Error(), "runs": inUse.Named()})
		return
	case apierrors.IsNotFound(err):
		writeError(w, http.StatusNotFound, "credential %s does not exist", name)
		return
	case err != nil:
		writeAPIError(w, err)
		return
	}
	a.audit("credential delete "+name, "credential", name, "kind", c.Spec.Kind, "source", c.Spec.Source.Type)
	w.WriteHeader(http.StatusNoContent)
}
