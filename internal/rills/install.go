package rills

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/registry"
)

const (
	// MaxRillBytes caps a Rill object's serialized size. etcd refuses
	// objects past about 1.5 MiB and each version carries a descriptor of
	// up to 256 KiB; Install refuses a version that would take the Rill
	// past this.
	MaxRillBytes = 1 << 20

	// The Rill CRD's limits on a version, checked before writing so that a
	// refusal names the field instead of quoting the API server.
	maxImageLen    = 512
	maxArgLen      = 255
	maxArgs        = 256
	maxRillVersion = 200
)

var pinnedImage = regexp.MustCompile(`^[^@\s]+@sha256:[a-f0-9]{64}$`)

// ErrInUse is the error Remove returns, wrapped in an *InUseError, for a
// version that a Bundle's Pipeline uses.
var ErrInUse = errors.New("rill version is in use")

// ErrNotInstalled is wrapped by the error Remove returns for a version
// that is not installed.
var ErrNotInstalled = errors.New("not installed")

// InUseError names the Pipelines that use a rill version, as
// <namespace>/<pipeline>.
type InUseError struct {
	Rill  string // <name>@<version>
	Users []string
}

func (e *InUseError) Error() string {
	return fmt.Sprintf("rill %s is in use by %s: change those Pipelines to another version first",
		e.Rill, strings.Join(e.Users, ", "))
}

func (e *InUseError) Is(target error) bool { return target == ErrInUse }

// Install installs the version tag of repo (relative to the URL of the
// RillRegistry registryName): it resolves the tag to a digest, reads the
// image config and its descriptor label, and adds the version to the Rill
// named by the descriptor's name, or by the repository's last path element
// when the descriptor has none. The Rill is created when it does not
// exist. Installing a version that is installed already changes nothing;
// installing one whose tag now points at another digest is refused (an
// installed version never changes). Concurrent installs are retried on
// conflict. It returns the Rill as written.
func Install(ctx context.Context, c client.Client, res registry.Resolver, registryName string, repo, tag string) (*v1alpha1.Rill, error) {
	var reg v1alpha1.RillRegistry
	if err := c.Get(ctx, types.NamespacedName{Name: registryName}, &reg); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("registry %s does not exist", registryName)
		}
		return nil, fmt.Errorf("read registry %s: %w", registryName, err)
	}
	if !ValidRepo(repo) {
		return nil, fmt.Errorf("repository %q is not a valid repository name", repo)
	}
	ver, ok := ParseVersion(tag)
	if !ok {
		return nil, fmt.Errorf("%s:%s: %q is not a semver tag (v1.2.3 or 1.2.3)", repo, tag, tag)
	}
	secret, err := PullSecret(ctx, c, &reg)
	if err != nil {
		return nil, err
	}

	ref := strings.TrimRight(reg.Spec.URL, "/") + "/" + repo + ":" + tag
	info, err := res.Resolve(PlainHTTP(ctx, reg.Spec), ref, secretList(secret))
	var de *registry.DescriptorError
	switch {
	case errors.As(err, &de):
		return nil, fmt.Errorf("%s:%s: %v", repo, tag, de.Err)
	case err != nil:
		return nil, &RegistryError{Err: err}
	}
	if info.Descriptor == nil {
		return nil, fmt.Errorf("%s:%s: not a rill: no %s label", repo, tag, names.DescriptorLabel)
	}
	if !registry.UnderURL(info.Pinned, reg.Spec.URL) {
		return nil, fmt.Errorf("%s:%s: image %s is not under registry %s (%s)", repo, tag, info.Pinned, reg.Name, reg.Spec.URL)
	}
	name := info.Descriptor.Name
	if name == "" {
		name = path.Base(repo)
	}
	if errs := validation.IsDNS1123Label(name); len(errs) > 0 {
		return nil, fmt.Errorf("%s:%s: rill name %q is not a DNS label: %s", repo, tag, name, strings.Join(errs, "; "))
	}
	if err := checkLimits(name, ver.Raw, info.Pinned, info.Entrypoint, info.Cmd); err != nil {
		return nil, err
	}
	desc, err := json.Marshal(info.Descriptor)
	if err != nil {
		return nil, fmt.Errorf("%s:%s: descriptor: %w", repo, tag, err)
	}
	entry := v1alpha1.RillVersion{
		Version:    ver.Raw,
		Image:      info.Pinned,
		Entrypoint: info.Entrypoint,
		Cmd:        info.Cmd,
		Descriptor: apiextensionsv1.JSON{Raw: desc},
		Installed:  metav1.Now(),
	}

	var out *v1alpha1.Rill
	err = retry.OnError(retry.DefaultRetry, func(err error) bool {
		return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err)
	}, func() error {
		var err error
		out, err = addVersion(ctx, c, name, registryName, entry)
		return err
	})
	return out, err
}

// addVersion writes entry into the Rill name, creating it when missing.
func addVersion(ctx context.Context, c client.Client, name, registryName string, entry v1alpha1.RillVersion) (*v1alpha1.Rill, error) {
	ref := name + "@" + entry.Version
	var r v1alpha1.Rill
	err := c.Get(ctx, types.NamespacedName{Name: name}, &r)
	switch {
	case apierrors.IsNotFound(err):
		r = v1alpha1.Rill{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       v1alpha1.RillSpec{Registry: registryName, Versions: []v1alpha1.RillVersion{entry}},
		}
		if err := checkSize(&r, ref); err != nil {
			return nil, err
		}
		if err := c.Create(ctx, &r); err != nil {
			return nil, err // AlreadyExists is retried as an update
		}
		return &r, nil
	case err != nil:
		return nil, fmt.Errorf("read rill %s: %w", name, err)
	}

	if r.Spec.Registry != registryName {
		return nil, fmt.Errorf("rill %s is installed from registry %s, not %s: remove it first", name, r.Spec.Registry, registryName)
	}
	if i := slices.IndexFunc(r.Spec.Versions, func(v v1alpha1.RillVersion) bool { return v.Version == entry.Version }); i >= 0 {
		if have := r.Spec.Versions[i].Image; have != entry.Image {
			return nil, fmt.Errorf("rill %s is installed as %s and its tag now points at %s: an installed version never changes; remove it and install again",
				ref, have, entry.Image)
		}
		return &r, nil
	}
	if len(r.Spec.Versions) >= maxRillVersion {
		return nil, fmt.Errorf("rill %s has %d versions installed, the most allowed: remove old versions first", name, len(r.Spec.Versions))
	}
	r.Spec.Versions = append(r.Spec.Versions, entry)
	sortVersions(r.Spec.Versions)
	if err := checkSize(&r, ref); err != nil {
		return nil, err
	}
	if err := c.Update(ctx, &r); err != nil {
		return nil, err // Conflict is retried
	}
	return &r, nil
}

// sortVersions orders versions by semver, oldest first.
func sortVersions(vs []v1alpha1.RillVersion) {
	slices.SortStableFunc(vs, func(a, b v1alpha1.RillVersion) int {
		va, _ := ParseVersion(a.Version)
		vb, _ := ParseVersion(b.Version)
		switch {
		case va.Less(vb):
			return -1
		case vb.Less(va):
			return 1
		}
		return strings.Compare(a.Version, b.Version)
	})
}

func checkSize(r *v1alpha1.Rill, ref string) error {
	b, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("rill %s: %w", ref, err)
	}
	if len(b) > MaxRillBytes {
		return fmt.Errorf("rill %s: the Rill would be %d bytes, more than the %d allowed: remove old versions of %s first",
			ref, len(b), MaxRillBytes, r.Name)
	}
	return nil
}

// checkLimits refuses what the Rill CRD, or a sane command line, would
// not take.
func checkLimits(name, version, image string, entrypoint, cmd []string) error {
	ref := name + "@" + version
	if len(image) > maxImageLen {
		return fmt.Errorf("rill %s: image %s is %d characters, more than the %d allowed", ref, image, len(image), maxImageLen)
	}
	if !pinnedImage.MatchString(image) {
		return fmt.Errorf("rill %s: image %s is not pinned to a sha256 digest", ref, image)
	}
	for _, f := range []struct {
		field string
		args  []string
	}{{"entrypoint", entrypoint}, {"cmd", cmd}} {
		if len(f.args) > maxArgs {
			return fmt.Errorf("rill %s: image config %s has %d items, more than the %d allowed", ref, f.field, len(f.args), maxArgs)
		}
		for i, a := range f.args {
			if len(a) > maxArgLen {
				return fmt.Errorf("rill %s: image config %s[%d] is %d characters, more than the %d allowed", ref, f.field, i, len(a), maxArgLen)
			}
		}
	}
	return nil
}

// PullSecretError is a registry's pull secret that cannot be used: missing,
// or not written for the registry's host.
type PullSecretError struct{ msg string }

func (e *PullSecretError) Error() string { return e.msg }

func pullSecretError(format string, a ...any) error {
	return &PullSecretError{msg: fmt.Sprintf(format, a...)}
}

// RegistryError is a failure of the registry Install read the image from;
// Err is the resolver's error (registry.ErrNotFound, ErrUnauthorized or a
// transient one).
type RegistryError struct{ Err error }

func (e *RegistryError) Error() string { return e.Err.Error() }
func (e *RegistryError) Unwrap() error { return e.Err }

// PullSecret reads the registry's .dockerconfigjson, or nil for a public
// registry. A Secret that was not written for the host of the registry's
// URL (names.AnnotationRegistryHost missing or another host: a leftover of
// a deleted registry of the same name) is refused, so that credentials of
// one host are never sent to another. A Secret that is missing or refused
// is a *PullSecretError.
func PullSecret(ctx context.Context, c client.Reader, reg *v1alpha1.RillRegistry) ([]byte, error) {
	if reg.Spec.PullSecretName == "" {
		return nil, nil
	}
	var s corev1.Secret
	err := c.Get(ctx, types.NamespacedName{Namespace: names.RegistriesNamespace, Name: reg.Spec.PullSecretName}, &s)
	switch {
	case apierrors.IsNotFound(err):
		return nil, pullSecretError("registry %s: pull secret %s not found in namespace %s: set the registry's credentials again",
			reg.Name, reg.Spec.PullSecretName, names.RegistriesNamespace)
	case err != nil:
		return nil, fmt.Errorf("registry %s: read pull secret %s: %w", reg.Name, reg.Spec.PullSecretName, err)
	}
	if err := CheckPullSecretHost(reg, &s); err != nil {
		return nil, err
	}
	return s.Data[corev1.DockerConfigJsonKey], nil
}

// CheckPullSecretHost refuses s, the pull secret of reg, unless it was
// written for the host of reg's URL (names.AnnotationRegistryHost), so
// that credentials of one host are never sent to, or copied for, another.
// The error is a *PullSecretError. The console checks it before a scan or
// an install, the operator before copying the secret for a Run.
func CheckPullSecretHost(reg *v1alpha1.RillRegistry, s *corev1.Secret) error {
	want := URLHost(reg.Spec.URL)
	host, ok := s.Annotations[names.AnnotationRegistryHost]
	switch {
	case !ok:
		return pullSecretError("registry %s: pull secret %s has no %s annotation: set the registry's credentials again",
			reg.Name, s.Name, names.AnnotationRegistryHost)
	case host != want:
		return pullSecretError("registry %s: pull secret %s was written for %s, not %s: set the registry's credentials again",
			reg.Name, s.Name, host, want)
	}
	return nil
}

// NewPullSecret is the pull secret of reg holding dockerconfigjson, as the
// console writes it: <registry>-pull in names.RegistriesNamespace, of type
// kubernetes.io/dockerconfigjson, labelled names.LabelRillRegistry with the
// registry's name and annotated names.AnnotationRegistryHost with the host
// of its URL.
func NewPullSecret(reg *v1alpha1.RillRegistry, dockerconfigjson []byte) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   names.RegistriesNamespace,
			Name:        reg.Name + names.PullSecretSuffix,
			Labels:      map[string]string{names.LabelRillRegistry: reg.Name},
			Annotations: map[string]string{names.AnnotationRegistryHost: URLHost(reg.Spec.URL)},
		},
		Type: corev1.SecretTypeDockerConfigJson,
		Data: map[string][]byte{corev1.DockerConfigJsonKey: dockerconfigjson},
	}
}

// URLHost is the host (with port) of a registry URL such as
// ghcr.io/runnel-stream, lowercased; a scheme is ignored.
func URLHost(url string) string {
	for _, scheme := range []string{"https://", "http://"} {
		url = strings.TrimPrefix(url, scheme)
	}
	host, _, _ := strings.Cut(url, "/")
	return strings.ToLower(host)
}

// Remove removes version from the Rill name, and deletes the Rill when it
// was the last. A version that a Pipeline of any Bundle, or any Pipeline
// object, uses is refused
// with an *InUseError (errors.Is ErrInUse) naming them; a version not
// installed with an error that errors.Is ErrNotInstalled.
func Remove(ctx context.Context, c client.Client, name, version string) error {
	ref := name + "@" + version
	users, err := Users(ctx, c, name, version)
	if err != nil {
		return err
	}
	if len(users) > 0 {
		return &InUseError{Rill: ref, Users: users}
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var r v1alpha1.Rill
		err := c.Get(ctx, types.NamespacedName{Name: name}, &r)
		switch {
		case apierrors.IsNotFound(err):
			return fmt.Errorf("rill %s is %w", ref, ErrNotInstalled)
		case err != nil:
			return fmt.Errorf("read rill %s: %w", name, err)
		}
		n := len(r.Spec.Versions)
		r.Spec.Versions = slices.DeleteFunc(r.Spec.Versions, func(v v1alpha1.RillVersion) bool { return v.Version == version })
		if len(r.Spec.Versions) == n {
			return fmt.Errorf("rill %s is %w", ref, ErrNotInstalled)
		}
		if len(r.Spec.Versions) > 0 {
			return c.Update(ctx, &r)
		}
		// The last version: delete the object as read, so that a version
		// installed meanwhile makes this a conflict, retried, not a loss.
		err = c.Delete(ctx, &r, client.Preconditions{UID: &r.UID, ResourceVersion: &r.ResourceVersion})
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("rill %s is %w", ref, ErrNotInstalled)
		}
		return err
	})
}

// bundlePipeline is the part of a Bundle object Users reads.
type bundlePipeline struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Metadata   struct {
		Name string `json:"name"`
	} `json:"metadata"`
	Spec struct {
		Nodes []bundleNode `json:"nodes"`
	} `json:"spec"`
}

type bundleNode struct {
	Rill string `json:"rill"`
}

// Users lists the Pipelines that have a node with rill <name>@<version>,
// as <namespace>/<pipeline>, sorted and without duplicates: those of every
// Bundle (desired) and every Pipeline object in the cluster (live, which
// may have been written around a Bundle or outlive its entry).
func Users(ctx context.Context, c client.Reader, name, version string) ([]string, error) {
	ref := name + "@" + version
	var out []string
	var pipelines v1alpha1.PipelineList
	if err := c.List(ctx, &pipelines); err != nil {
		return nil, fmt.Errorf("list pipelines: %w", err)
	}
	for _, p := range pipelines.Items {
		if slices.ContainsFunc(p.Spec.Nodes, func(n v1alpha1.Node) bool { return n.Rill == ref }) {
			out = append(out, p.Namespace+"/"+p.Name)
		}
	}
	var bundles v1alpha1.BundleList
	if err := c.List(ctx, &bundles); err != nil {
		return nil, fmt.Errorf("list bundles: %w", err)
	}
	for _, b := range bundles.Items {
		for _, o := range b.Spec.Objects {
			var p bundlePipeline
			if json.Unmarshal(o.Raw, &p) != nil || p.Kind != "Pipeline" || p.APIVersion != v1alpha1.GroupVersion.String() {
				continue
			}
			if slices.ContainsFunc(p.Spec.Nodes, func(n bundleNode) bool { return n.Rill == ref }) {
				out = append(out, b.Namespace+"/"+p.Metadata.Name)
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}
