package api

// Rills and their registries: the installed rills (cluster-scoped Rill
// objects, one version per installed tag), the RillRegistries they are
// found in, a scan of a registry streamed as server-sent events, install
// and removal of a version, and a registry's credentials, which are
// written (Secret <registry>-pull in names.RegistriesNamespace) and never
// returned. Every change is written to the audit log.
//
// A descriptor's title, description and docs come from an image label:
// untrusted text, returned as JSON only (never rendered here), and the
// title and description clamped in lists.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/params"
	pl "runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/registry"
	"runnel.stream/runnel/internal/rills"
)

const (
	// maxListText clamps a descriptor's title and description in lists
	// (runes).
	maxListText = 200
	// scanDeadline bounds a whole scan, on top of the per-request timeouts
	// of rills.Scan.
	scanDeadline = 2 * time.Minute
)

// uncached reads through rd and writes through the embedded client: the
// manager's client would start an informer (list and watch) for a kind it
// gets, and the console may only get Secrets in names.RegistriesNamespace.
type uncached struct {
	client.Client
	rd client.Reader
}

func (u uncached) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return u.rd.Get(ctx, key, obj, opts...)
}

func (u uncached) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return u.rd.List(ctx, list, opts...)
}

// audit logs one change.
func (a *api) audit(msg string, kv ...any) {
	if a.Audit != nil {
		a.Audit.Info(msg, kv...)
	}
}

// clamp cuts s to at most n runes.
func clamp(s string, n int) string {
	if len(s) <= n {
		return s
	}
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}

// --- rills ---

type rillSummary struct {
	Name        string    `json:"name"`
	Registry    string    `json:"registry"`
	Title       string    `json:"title"`
	Description string    `json:"description"`
	Category    string    `json:"category"`
	Icon        string    `json:"icon,omitempty"`
	Versions    []string  `json:"versions"`
	Needs       []pl.Need `json:"needs"`
	Network     bool      `json:"network"`
	// Ports has one entry per installed version, in the order of Versions.
	Ports []rillPorts `json:"ports"`
}

// rillPorts is what the palette and node cards need of one version's
// descriptor; the full descriptor is at GET /api/rills/{name}/{version}.
type rillPorts struct {
	Version string `json:"version"`
	// Input is null for a source.
	Input           *portView    `json:"input"`
	Outputs         []outputView `json:"outputs"`
	DynamicOutputs  bool         `json:"dynamicOutputs"`
	HasConfigSchema bool         `json:"hasConfigSchema"`
}

type portView struct {
	MediaType string `json:"mediaType"`
}

type outputView struct {
	Name      string `json:"name"`
	MediaType string `json:"mediaType"`
}

// ports summarises the descriptor d of an installed version.
func ports(version string, d pl.Descriptor) rillPorts {
	p := rillPorts{Version: version, Outputs: []outputView{}, DynamicOutputs: d.DynamicOutputs}
	if d.Input != nil {
		p.Input = &portView{MediaType: d.Input.MediaType}
	}
	for _, o := range d.Outputs {
		if o.Invalid == "" { // checked at install
			p.Outputs = append(p.Outputs, outputView{Name: o.Name, MediaType: o.MediaType})
		}
	}
	schema := strings.TrimSpace(string(d.ConfigSchema))
	p.HasConfigSchema = schema != "" && schema != "null"
	return p
}

// descriptor decodes an installed version's descriptor; a zero one when it
// does not decode (it was checked at install).
func descriptor(v *v1alpha1.RillVersion) pl.Descriptor {
	var d pl.Descriptor
	_ = json.Unmarshal(v.Descriptor.Raw, &d)
	return d
}

func (a *api) listRills(w http.ResponseWriter, r *http.Request) {
	var list v1alpha1.RillList
	if err := a.Reader.List(r.Context(), &list); err != nil {
		writeAPIError(w, err)
		return
	}
	slices.SortFunc(list.Items, func(x, y v1alpha1.Rill) int { return strings.Compare(x.Name, y.Name) })
	out := make([]rillSummary, 0, len(list.Items))
	for _, rl := range list.Items {
		s := rillSummary{Name: rl.Name, Registry: rl.Spec.Registry, Versions: []string{}, Needs: []pl.Need{}, Ports: []rillPorts{}}
		for i := range rl.Spec.Versions {
			v := &rl.Spec.Versions[i]
			s.Versions = append(s.Versions, v.Version)
			s.Ports = append(s.Ports, ports(v.Version, descriptor(v)))
		}
		if n := len(rl.Spec.Versions); n > 0 {
			// The newest version (they are kept oldest first) presents it.
			d := descriptor(&rl.Spec.Versions[n-1])
			s.Title, s.Description = clamp(d.Title, maxListText), clamp(d.Description, maxListText)
			s.Category, s.Icon, s.Network = d.Category, clamp(d.Icon, maxListText), d.Network
			if d.Needs != nil {
				s.Needs = d.Needs
			}
		}
		out = append(out, s)
	}
	writeJSON(w, http.StatusOK, out)
}

// rillVersion finds the installed version the path names; it answers 404
// itself when it returns false.
func (a *api) rillVersion(w http.ResponseWriter, r *http.Request) (*v1alpha1.Rill, *v1alpha1.RillVersion, bool) {
	name, version := r.PathValue("name"), r.PathValue("version")
	if !isLabel(name) {
		writeError(w, http.StatusNotFound, "rill %s@%s is not installed", name, version)
		return nil, nil, false
	}
	var rl v1alpha1.Rill
	if err := a.Reader.Get(r.Context(), client.ObjectKey{Name: name}, &rl); err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "rill %s@%s is not installed", name, version)
			return nil, nil, false
		}
		writeAPIError(w, err)
		return nil, nil, false
	}
	i := slices.IndexFunc(rl.Spec.Versions, func(v v1alpha1.RillVersion) bool { return v.Version == version })
	if i < 0 {
		writeError(w, http.StatusNotFound, "rill %s@%s is not installed", name, version)
		return nil, nil, false
	}
	return &rl, &rl.Spec.Versions[i], true
}

func (a *api) getRill(w http.ResponseWriter, r *http.Request) {
	rl, v, ok := a.rillVersion(w, r)
	if !ok {
		return
	}
	users, err := rills.Users(r.Context(), a.Reader, rl.Name, v.Version)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "%v", err)
		return
	}
	if users == nil {
		users = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"name": rl.Name, "registry": rl.Spec.Registry, "version": v.Version, "image": v.Image,
		"entrypoint": v.Entrypoint, "cmd": v.Cmd, "installed": timestamp(&v.Installed),
		"descriptor": json.RawMessage(v.Descriptor.Raw), "usedBy": users,
	})
}

const (
	// maxConfigBody caps the body of a config validation: a little over
	// params.MaxConfigBytes, as a larger body holds a config that cannot
	// pass.
	maxConfigBody = 300 << 10
	// maxConfigErrors is how many errors a config validation answers; the
	// answer says "truncated" when it dropped some.
	maxConfigErrors = 100
)

// validateRillConfig answers POST /api/rills/{name}/{version}/validate:
// {"config": <JSON>} checked against the version's configSchema as the
// operator checks it at run start, with placeholders allowed (see
// params.ValidateConfig). An absent or null config is {}, as at run
// start. At most maxConfigErrors errors are answered, the first by path
// and message; "truncated" says more were dropped. A config over one of
// the limits of params.ValidateConfig (bytes, depth, values, key length,
// number size, and its cost against the schema) is answered 400 with a
// fixed message, not checked. Past params.ConfigCollectLimit errors, checking stops; a
// config that only a later anyOf or oneOf branch or contains item would
// excuse may then be refused, but none is called valid because of the
// cap.
// One validation runs at a time per console; a request waiting for its
// turn gives up when its context ends. It changes nothing and is
// not audited; the config may hold secret values, so neither an answer
// nor a log line quotes it.
func (a *api) validateRillConfig(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Config json.RawMessage `json:"config"`
	}
	if !decodeQuiet(w, r, maxConfigBody, &body) {
		return
	}
	rl, v, ok := a.rillVersion(w, r)
	if !ok {
		return
	}
	config := body.Config
	if len(config) == 0 || string(config) == "null" {
		config = json.RawMessage("{}")
	}
	select {
	case a.validating <- struct{}{}:
	case <-r.Context().Done():
		return
	}
	errs, err := func() ([]params.ConfigError, error) {
		defer func() { <-a.validating }() // also if it panics
		return a.validateConfig(descriptor(v).ConfigSchema, config)
	}()
	if errors.Is(err, params.ErrConfigTooLarge) || errors.Is(err, params.ErrConfigTooDeep) ||
		errors.Is(err, params.ErrConfigTooManyValues) || errors.Is(err, params.ErrConfigKeyTooLong) ||
		errors.Is(err, params.ErrConfigNumberTooLarge) || errors.Is(err, params.ErrConfigTooCostly) {
		writeError(w, http.StatusBadRequest, "%s", err.Error())
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "rill %s@%s: %v", rl.Name, v.Version, err)
		return
	}
	if errs == nil {
		errs = []params.ConfigError{}
	}
	answer := map[string]any{"valid": len(errs) == 0, "errors": errs}
	if len(errs) > maxConfigErrors {
		answer["errors"], answer["truncated"] = errs[:maxConfigErrors], true
	}
	writeJSON(w, http.StatusOK, answer)
}

// noImages answers 503 when the console has no registry resolver.
func (a *api) noImages(w http.ResponseWriter) bool {
	if a.Images == nil {
		writeError(w, http.StatusServiceUnavailable, "this console reads no registries")
		return true
	}
	return false
}

// getRegistry reads the RillRegistry name; it answers itself when it
// returns false.
func (a *api) getRegistry(w http.ResponseWriter, ctx context.Context, name string) (*v1alpha1.RillRegistry, bool) {
	if !isLabel(name) {
		writeError(w, http.StatusNotFound, "registry %s does not exist", name)
		return nil, false
	}
	var reg v1alpha1.RillRegistry
	if err := a.Reader.Get(ctx, client.ObjectKey{Name: name}, &reg); err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "registry %s does not exist", name)
			return nil, false
		}
		writeAPIError(w, err)
		return nil, false
	}
	return &reg, true
}

// writeRillError answers a failure of rills.Install, Scan or PullSecret:
// a registry's failure is 502, an unusable pull secret 409, an API
// server's error its own status, anything else 400.
func writeRillError(w http.ResponseWriter, err error) {
	var re *rills.RegistryError
	var pe *rills.PullSecretError
	var st apierrors.APIStatus
	switch {
	case errors.As(err, &pe):
		writeError(w, http.StatusConflict, "%s", err.Error())
	case errors.As(err, &re):
		writeError(w, http.StatusBadGateway, "%s", err.Error())
	case errors.As(err, &st):
		writeAPIError(w, err)
	default:
		writeError(w, http.StatusBadRequest, "%s", err.Error())
	}
}

func (a *api) installRill(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Registry   string `json:"registry"`
		Repository string `json:"repository"`
		Tag        string `json:"tag"`
	}
	if !decode(w, r, maxBody, &body) {
		return
	}
	if a.noImages(w) {
		return
	}
	ver, ok := rills.ParseVersion(body.Tag)
	if !ok {
		writeError(w, http.StatusBadRequest, "tag %q is not a semver tag (v1.2.3 or 1.2.3)", body.Tag)
		return
	}
	ctx := r.Context()
	if _, ok := a.getRegistry(w, ctx, body.Registry); !ok {
		return
	}
	rl, err := rills.Install(ctx, uncached{a.Client, a.Reader}, a.Images, body.Registry, body.Repository, body.Tag)
	if err != nil {
		writeRillError(w, err)
		return
	}
	i := slices.IndexFunc(rl.Spec.Versions, func(v v1alpha1.RillVersion) bool { return v.Version == ver.Raw })
	if i < 0 {
		writeError(w, http.StatusInternalServerError, "rill %s@%s missing after install", rl.Name, ver.Raw)
		return
	}
	ref := rl.Name + "@" + ver.Raw
	a.audit(fmt.Sprintf("rill install %s from %s", ref, body.Registry),
		"rill", ref, "registry", body.Registry, "repository", body.Repository, "image", rl.Spec.Versions[i].Image)
	writeJSON(w, http.StatusOK, map[string]string{"name": rl.Name, "version": ver.Raw,
		"registry": body.Registry, "image": rl.Spec.Versions[i].Image, "rill": ref})
}

func (a *api) removeRill(w http.ResponseWriter, r *http.Request) {
	rl, v, ok := a.rillVersion(w, r)
	if !ok {
		return
	}
	ref := rl.Name + "@" + v.Version
	err := rills.Remove(r.Context(), uncached{a.Client, a.Reader}, rl.Name, v.Version)
	var inUse *rills.InUseError
	switch {
	case errors.As(err, &inUse):
		writeJSON(w, http.StatusConflict, map[string]any{"error": inUse.Error(), "users": inUse.Users})
		return
	case errors.Is(err, rills.ErrNotInstalled):
		writeError(w, http.StatusNotFound, "%s", err.Error())
		return
	case err != nil:
		writeRillError(w, err)
		return
	}
	a.audit("rill remove "+ref, "rill", ref, "registry", rl.Spec.Registry)
	w.WriteHeader(http.StatusNoContent)
}

// --- registries ---

type registryView struct {
	Name         string   `json:"name"`
	URL          string   `json:"url"`
	Repositories []string `json:"repositories"`
	Hidden       []string `json:"hidden"`
	// Private says whether credentials are set; they are never returned.
	Private bool `json:"private"`
	// Insecure says the registry is read over plain HTTP.
	Insecure bool   `json:"insecure"`
	LastScan string `json:"lastScan,omitempty"`
	Outcome  string `json:"outcome,omitempty"`
}

func registrySummary(reg *v1alpha1.RillRegistry) registryView {
	v := registryView{Name: reg.Name, URL: reg.Spec.URL, Repositories: reg.Spec.Repositories, Hidden: reg.Spec.Hidden,
		Private: reg.Spec.PullSecretName != "", Insecure: reg.Spec.Insecure, LastScan: timestamp(reg.Status.LastScan), Outcome: reg.Status.Outcome}
	if v.Repositories == nil {
		v.Repositories = []string{}
	}
	if v.Hidden == nil {
		v.Hidden = []string{}
	}
	return v
}

func (a *api) listRegistries(w http.ResponseWriter, r *http.Request) {
	var list v1alpha1.RillRegistryList
	if err := a.Reader.List(r.Context(), &list); err != nil {
		writeAPIError(w, err)
		return
	}
	slices.SortFunc(list.Items, func(x, y v1alpha1.RillRegistry) int { return strings.Compare(x.Name, y.Name) })
	out := make([]registryView, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, registrySummary(&list.Items[i]))
	}
	writeJSON(w, http.StatusOK, out)
}

// putRegistry creates the registry or changes its repositories and hidden
// ones; its URL and insecure never change (its pull secret is for that
// host, and was sent over that scheme).
func (a *api) putRegistry(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var body struct {
		URL          string   `json:"url"`
		Repositories []string `json:"repositories,omitempty"`
		Hidden       []string `json:"hidden,omitempty"`
		Insecure     bool     `json:"insecure,omitempty"`
	}
	if !decode(w, r, maxBody, &body) {
		return
	}
	if !isLabel(name) {
		writeError(w, http.StatusBadRequest, "registry name %q is not a DNS label", name)
		return
	}
	if body.URL == "" {
		writeError(w, http.StatusBadRequest, "url is required, such as ghcr.io/runnel-stream")
		return
	}
	if err := registry.ValidateURL(body.URL); err != nil {
		writeError(w, http.StatusBadRequest, "url %q is not a registry host and path without a scheme, such as ghcr.io/runnel-stream", body.URL)
		return
	}
	for _, f := range []struct {
		field string
		repos []string
	}{{"repositories", body.Repositories}, {"hidden", body.Hidden}} {
		for _, repo := range f.repos {
			if !rills.ValidRepo(repo) {
				writeError(w, http.StatusBadRequest, "%s: %q is not a repository name under the url (no empty, \".\" or \"..\" segments)", f.field, repo)
				return
			}
		}
	}
	ctx := r.Context()
	var reg v1alpha1.RillRegistry
	err := a.Reader.Get(ctx, client.ObjectKey{Name: name}, &reg)
	code := http.StatusOK
	switch {
	case apierrors.IsNotFound(err):
		reg = v1alpha1.RillRegistry{ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: v1alpha1.RillRegistrySpec{URL: body.URL, Insecure: body.Insecure, Repositories: body.Repositories, Hidden: body.Hidden}}
		if err := a.Client.Create(ctx, &reg); err != nil {
			writeAPIError(w, err)
			return
		}
		code = http.StatusCreated
	case err != nil:
		writeAPIError(w, err)
		return
	default:
		if reg.Spec.URL != body.URL {
			writeError(w, http.StatusConflict, "registry %s has url %s: the url is immutable; add another registry instead", name, reg.Spec.URL)
			return
		}
		if reg.Spec.Insecure != body.Insecure {
			writeError(w, http.StatusConflict, "registry %s has insecure %t: insecure is immutable; add another registry instead", name, reg.Spec.Insecure)
			return
		}
		reg.Spec.Repositories, reg.Spec.Hidden = body.Repositories, body.Hidden
		if err := a.Client.Update(ctx, &reg); err != nil {
			if apierrors.IsConflict(err) {
				writeError(w, http.StatusConflict, "registry %s changed meanwhile; retry", name)
				return
			}
			writeAPIError(w, err)
			return
		}
	}
	a.audit("registry put "+name, "registry", name, "url", reg.Spec.URL, "insecure", reg.Spec.Insecure,
		"repositories", len(reg.Spec.Repositories), "hidden", len(reg.Spec.Hidden))
	writeJSON(w, code, registrySummary(&reg))
}

// dockerConfig reads a dockerconfigjson given as a JSON string or object:
// a JSON object with an auths object. Its error never quotes it.
func dockerConfig(raw json.RawMessage) ([]byte, error) {
	data := []byte(raw)
	var s string
	if json.Unmarshal(raw, &s) == nil {
		data = []byte(s)
	}
	var doc struct {
		Auths map[string]json.RawMessage `json:"auths"`
	}
	if err := json.Unmarshal(data, &doc); err != nil || doc.Auths == nil {
		return nil, errors.New(`dockerconfigjson must be a JSON object with an "auths" object, as in ~/.docker/config.json`)
	}
	return data, nil
}

// putCredentials writes the registry's pull secret and points the
// registry at it. The value is never returned or logged.
func (a *api) putCredentials(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var body struct {
		DockerConfigJSON json.RawMessage `json:"dockerconfigjson"`
	}
	if !decodeQuiet(w, r, maxSecretBody, &body) {
		return
	}
	data, err := dockerConfig(body.DockerConfigJSON)
	if err != nil {
		writeError(w, http.StatusBadRequest, "%s", err.Error())
		return
	}
	ctx := r.Context()
	reg, ok := a.getRegistry(w, ctx, name)
	if !ok {
		return
	}
	want := rills.NewPullSecret(reg, data)
	var cur corev1.Secret
	err = a.Reader.Get(ctx, client.ObjectKeyFromObject(want), &cur)
	switch {
	case apierrors.IsNotFound(err):
		err = a.Client.Create(ctx, want)
	case err != nil:
	case cur.Labels[names.LabelRillRegistry] != name || cur.Type != corev1.SecretTypeDockerConfigJson:
		writeError(w, http.StatusConflict, "Secret %s/%s exists and was not made by Runnel for registry %s: delete it first",
			names.RegistriesNamespace, want.Name, name)
		return
	default:
		cur.Labels, cur.Annotations, cur.Data, cur.StringData = want.Labels, want.Annotations, want.Data, nil
		err = a.Client.Update(ctx, &cur)
	}
	if err != nil {
		// The API server's message names the object, never the data.
		writeAPIError(w, err)
		return
	}
	if reg.Spec.PullSecretName != want.Name {
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var cur v1alpha1.RillRegistry
			if err := a.Reader.Get(ctx, client.ObjectKey{Name: name}, &cur); err != nil {
				return err
			}
			cur.Spec.PullSecretName = want.Name
			return a.Client.Update(ctx, &cur)
		})
		if err != nil {
			a.audit("registry credentials "+name+" written, registry not pointed at them", "registry", name,
				"secret", names.RegistriesNamespace+"/"+want.Name, "err", err.Error())
			writeAPIError(w, err)
			return
		}
	}
	a.audit("registry credentials "+name, "registry", name, "secret", names.RegistriesNamespace+"/"+want.Name, "host", rills.URLHost(reg.Spec.URL))
	w.WriteHeader(http.StatusNoContent)
}

// deleteRegistry deletes a registry no installed rill comes from, and its
// pull secret.
func (a *api) deleteRegistry(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	ctx := r.Context()
	reg, ok := a.getRegistry(w, ctx, name)
	if !ok {
		return
	}
	var list v1alpha1.RillList
	if err := a.Reader.List(ctx, &list); err != nil {
		writeAPIError(w, err)
		return
	}
	var from []string
	for _, rl := range list.Items {
		if rl.Spec.Registry == name {
			from = append(from, rl.Name)
		}
	}
	if len(from) > 0 {
		slices.Sort(from)
		writeError(w, http.StatusConflict, "registry %s has rills installed from it (%s): remove their versions first", name, strings.Join(from, ", "))
		return
	}
	if err := a.Client.Delete(ctx, reg, client.Preconditions{UID: &reg.UID}); err != nil {
		writeAPIError(w, err)
		return
	}
	left, err := a.deletePullSecret(ctx, name)
	if err != nil {
		a.audit("registry delete "+name, "registry", name, "url", reg.Spec.URL, "secretError", err.Error())
		writeError(w, http.StatusInternalServerError, "registry %s deleted, but not its pull secret %s/%s: %v",
			name, names.RegistriesNamespace, name+names.PullSecretSuffix, err)
		return
	}
	if left != "" {
		a.audit("registry delete "+name, "registry", name, "url", reg.Spec.URL, "secretLeft", left)
		writeJSON(w, http.StatusOK, map[string]string{"warning": left})
		return
	}
	a.audit("registry delete "+name, "registry", name, "url", reg.Spec.URL)
	w.WriteHeader(http.StatusNoContent)
}

// deletePullSecret deletes the pull secret of registry name, only when it
// is the one the console wrote for it (labelled with the registry's name,
// of type dockerconfigjson), with its UID as the precondition. A Secret of
// that name that is not is left; left then says so. A missing one is no
// error.
func (a *api) deletePullSecret(ctx context.Context, name string) (left string, err error) {
	key := client.ObjectKey{Namespace: names.RegistriesNamespace, Name: name + names.PullSecretSuffix}
	var s corev1.Secret
	switch err := a.Reader.Get(ctx, key, &s); {
	case apierrors.IsNotFound(err):
		return "", nil
	case err != nil:
		return "", err
	}
	if s.Labels[names.LabelRillRegistry] != name || s.Type != corev1.SecretTypeDockerConfigJson {
		return fmt.Sprintf("Secret %s/%s was not made by Runnel for registry %s and was left in place", key.Namespace, key.Name, name), nil
	}
	err = a.Client.Delete(ctx, &s, client.Preconditions{UID: &s.UID})
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	return "", err
}

// --- scan ---

type scanProgress struct {
	Repository string `json:"repository"`
	Tags       int    `json:"tags"`
	MS         int64  `json:"ms"`
	Error      string `json:"error"`
}

type scanCandidate struct {
	Repository  string `json:"repository"`
	Tag         string `json:"tag"`
	Version     string `json:"version"`
	Image       string `json:"image"`
	Name        string `json:"name,omitempty"`
	Title       string `json:"title,omitempty"`
	Description string `json:"description,omitempty"`
	Category    string `json:"category,omitempty"`
	Network     bool   `json:"network"`
	Size        int64  `json:"size"`
	Problem     string `json:"problem,omitempty"`
	Installed   bool   `json:"installed"`
}

type scanResult struct {
	Registry   string          `json:"registry"`
	Candidates []scanCandidate `json:"candidates"`
}

// scan answers POST /api/registries/{name}/scan: a text/event-stream of
// progress events, one per repository, then one result event; or with
// ?wait=1 the result alone as JSON. ?allTags=1 reads every semver tag. A
// failure of the whole scan (the repositories could not be listed, the
// deadline passed) is an error event, or with wait=1 an error answer.
func (a *api) scan(w http.ResponseWriter, r *http.Request) {
	if a.noImages(w) {
		return
	}
	q := r.URL.Query()
	wait, allTags := q.Get("wait") == "1", q.Get("allTags") == "1"
	ctx, cancel := context.WithTimeout(r.Context(), scanDeadline)
	defer cancel()
	reg, ok := a.getRegistry(w, ctx, r.PathValue("name"))
	if !ok {
		return
	}
	secret, err := rills.PullSecret(ctx, a.Reader, reg)
	if err != nil {
		writeRillError(w, err)
		return
	}

	var progress func(rills.Progress)
	var event func(name string, v any) error
	if !wait {
		rc := http.NewResponseController(w)
		hd := w.Header()
		hd.Set("Content-Type", "text/event-stream")
		hd.Set("Cache-Control", "no-cache")
		hd.Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		_ = rc.Flush()
		event = func(name string, v any) error {
			data, err := json.Marshal(v)
			if err != nil {
				return err
			}
			if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", name, data); err != nil {
				return err
			}
			return rc.Flush()
		}
		progress = func(p rills.Progress) {
			if event("progress", scanProgress{Repository: p.Repository, Tags: p.Tags, MS: p.Elapsed.Milliseconds(), Error: p.Err}) != nil {
				cancel() // the client is gone
			}
		}
	}

	cands, err := rills.Scan(ctx, a.Images, reg.Spec, secret, rills.ScanOptions{AllTags: allTags}, progress)
	if err != nil {
		code, msg := scanError(reg, err)
		a.audit("registry scan "+reg.Name, "registry", reg.Name, "allTags", allTags, "outcome", "error", "err", msg)
		if wait {
			writeError(w, code, "%s", msg)
		} else {
			_ = event("error", map[string]string{"error": msg})
		}
		return
	}
	problems := 0
	for _, c := range cands {
		if c.Problem != "" {
			problems++
		}
	}
	a.audit("registry scan "+reg.Name, "registry", reg.Name, "allTags", allTags, "outcome", "ok",
		"candidates", len(cands), "problems", problems)
	res, err := a.scanResult(ctx, reg.Name, cands)
	if err != nil {
		if wait {
			writeAPIError(w, err)
		} else {
			_ = event("error", map[string]string{"error": err.Error()})
		}
		return
	}
	if wait {
		writeJSON(w, http.StatusOK, res)
		return
	}
	_ = event("result", res)
}

// scanError is the status and message of a failed scan.
func scanError(reg *v1alpha1.RillRegistry, err error) (int, string) {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout, fmt.Sprintf("scan of registry %s did not finish within %s: name fewer repositories in its repositories, or hide some", reg.Name, scanDeadline)
	case len(reg.Spec.Repositories) == 0 && (errors.Is(err, registry.ErrCatalogUnsupported) || errors.Is(err, registry.ErrUnauthorized)):
		return http.StatusBadGateway, fmt.Sprintf("registry %s (%s) did not list its repositories (%v): name them in the registry's repositories (PUT /api/registries/%s with \"repositories\"), and check its credentials if it is private",
			reg.Name, reg.Spec.URL, err, reg.Name)
	}
	return http.StatusBadGateway, fmt.Sprintf("scan of registry %s: %v", reg.Name, err)
}

// scanResult is the result of a scan: each candidate, marked installed
// when its rill's version is.
func (a *api) scanResult(ctx context.Context, registryName string, cands []rills.Candidate) (*scanResult, error) {
	var list v1alpha1.RillList
	if err := a.Reader.List(ctx, &list); err != nil {
		return nil, err
	}
	installed := map[string]bool{}
	for _, rl := range list.Items {
		for _, v := range rl.Spec.Versions {
			installed[rl.Name+"@"+v.Version] = true
		}
	}
	out := &scanResult{Registry: registryName, Candidates: make([]scanCandidate, 0, len(cands))}
	for _, c := range cands {
		sc := scanCandidate{Repository: c.Repository, Tag: c.Tag, Version: c.Version, Image: c.Image, Size: c.Size, Problem: c.Problem}
		if d := c.Descriptor; d != nil {
			sc.Name = d.Name
			if sc.Name == "" {
				sc.Name = path.Base(c.Repository)
			}
			sc.Title, sc.Description = clamp(d.Title, maxListText), clamp(d.Description, maxListText)
			sc.Category, sc.Network = d.Category, d.Network
			sc.Installed = installed[sc.Name+"@"+c.Version]
		}
		out.Candidates = append(out.Candidates, sc)
	}
	return out, nil
}
