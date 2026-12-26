package operator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/registry"
	"runnel.stream/runnel/internal/rills"
)

// rillImage resolves a rill node's ref, <name>@<version>, to what its
// installed Rill version carries: the pinned image, entrypoint, cmd and
// descriptor. No registry is called. It returns the name of the
// RillRegistry the rill came from. Messages name the rill, not the node:
// the caller prefixes the node.
func rillImage(ctx context.Context, c client.Reader, ref string, allow []string) (*pipeline.ImageInfo, string, *stepError) {
	info, reg, serr := resolveRill(ctx, c, ref, allow)
	if serr != nil {
		return nil, "", serr
	}
	return info, reg.Name, nil
}

// resolveRill is rillImage returning the RillRegistry itself. allow is the
// operator's registry allow list (registry.HostAllowed): a rill whose
// registry host is not on it fails, as an image node naming that host
// would.
func resolveRill(ctx context.Context, c client.Reader, ref string, allow []string) (*pipeline.ImageInfo, *v1alpha1.RillRegistry, *stepError) {
	name, version, ok := strings.Cut(ref, "@")
	if !ok || name == "" || version == "" {
		return nil, nil, failed("rill %s is not <name>@<version>", ref)
	}
	var rill v1alpha1.Rill
	err := c.Get(ctx, types.NamespacedName{Name: name}, &rill)
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil, failed("rill %s is not installed", ref)
	case err != nil:
		return nil, nil, waiting(err, "waiting to read rill %s", name)
	}
	i := slices.IndexFunc(rill.Spec.Versions, func(v v1alpha1.RillVersion) bool { return v.Version == version })
	if i < 0 {
		return nil, nil, failed("rill %s is not installed", ref)
	}
	v := rill.Spec.Versions[i]

	var reg v1alpha1.RillRegistry
	err = c.Get(ctx, types.NamespacedName{Name: rill.Spec.Registry}, &reg)
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil, failed("rill %s: its registry %s does not exist", ref, rill.Spec.Registry)
	case err != nil:
		return nil, nil, waiting(err, "waiting to read registry %s of rill %s", rill.Spec.Registry, name)
	}
	if host := registry.URLRegistryHost(reg.Spec.URL); !registry.HostAllowed(host, allow) {
		return nil, nil, failed("rill %s: registry host %s is not allowed", ref, host)
	}
	// Install refuses this too; checked again so that a Rill written
	// around the console cannot point a node at another registry.
	if !registry.UnderURL(v.Image, reg.Spec.URL) {
		return nil, nil, failed("rill %s: image %s is not under its registry %s (%s)", ref, v.Image, reg.Name, reg.Spec.URL)
	}
	desc, err := pipeline.ParseDescriptor(string(v.Descriptor.Raw))
	if err != nil {
		return nil, nil, failed("rill %s: %s", ref, oneLine(err))
	}
	return &pipeline.ImageInfo{
		Pinned:     v.Image,
		Entrypoint: slices.Clone(v.Entrypoint),
		Cmd:        slices.Clone(v.Cmd),
		Descriptor: desc,
	}, &reg, nil
}

// pullSecretName is the operator's copy of registry's pull secret in an
// environment namespace.
func pullSecretName(registry string) string { return names.PullSecretPrefix + registry }

// ensurePullSecret makes the copy of registry's pull secret in namespace
// current and returns its name; empty for a registry without one. The copy
// is created, or updated when the source changed, never patched: the
// admission policy names.OperatorPullSecretsPolicy lets the operator
// create only Secrets named with names.PullSecretPrefix and labelled
// names.LabelRillRegistry, and update only those labelled so before. A
// Secret of that name without the label is the project's own and is left
// alone. The error is a *stepError: permanent fails the run.
func ensurePullSecret(ctx context.Context, c client.Client, registry *v1alpha1.RillRegistry, namespace string) (string, error) {
	if registry.Spec.PullSecretName == "" {
		return "", nil
	}
	source := registry.Spec.PullSecretName
	var src corev1.Secret
	err := c.Get(ctx, types.NamespacedName{Namespace: names.RegistriesNamespace, Name: source}, &src)
	switch {
	case apierrors.IsNotFound(err):
		return "", failed("registry %s: pull secret %s not found in namespace %s", registry.Name, source, names.RegistriesNamespace)
	case apierrors.IsForbidden(err):
		return "", failed("registry %s: pull secret %s: the operator has no access to secrets in namespace %s",
			registry.Name, source, names.RegistriesNamespace)
	case err != nil:
		return "", waiting(err, "waiting to read pull secret %s of registry %s", source, registry.Name)
	}
	if src.Type != corev1.SecretTypeDockerConfigJson {
		return "", failed("registry %s: pull secret %s has type %q, not %q", registry.Name, source, src.Type, corev1.SecretTypeDockerConfigJson)
	}
	// The console refuses a secret not written for the registry's host
	// before it sends it anywhere; so does the operator before it copies
	// one for the pods of a Run.
	if err := rills.CheckPullSecretHost(registry, &src); err != nil {
		return "", failed("%s", err.Error())
	}
	data := src.Data[corev1.DockerConfigJsonKey]

	name := pullSecretName(registry.Name)
	var cur corev1.Secret
	err = c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &cur)
	switch {
	case apierrors.IsNotFound(err):
		cp := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace,
				Labels: map[string]string{names.LabelRillRegistry: registry.Name}},
			Type: corev1.SecretTypeDockerConfigJson,
			Data: map[string][]byte{corev1.DockerConfigJsonKey: data},
		}
		err := c.Create(ctx, cp)
		switch {
		case err == nil:
			return name, nil
		case apierrors.IsForbidden(err), apierrors.IsInvalid(err):
			return "", failed("secret %s could not be created in namespace %s: %s", name, namespace, oneLine(err))
		}
		return "", waiting(err, "waiting to create secret %s", name)
	case apierrors.IsForbidden(err):
		return "", failed("secret %s: the operator has no access to secrets in namespace %s", name, namespace)
	case err != nil:
		return "", waiting(err, "waiting to read secret %s", name)
	}
	if _, ours := cur.Labels[names.LabelRillRegistry]; !ours {
		return "", failed("secret %s exists and was not made by Runnel", name)
	}
	if cur.Type != corev1.SecretTypeDockerConfigJson {
		return "", failed("secret %s has type %q, not %q: delete it and start the run again", name, cur.Type, corev1.SecretTypeDockerConfigJson)
	}
	if cur.Labels[names.LabelRillRegistry] == registry.Name && len(cur.Data) == 1 &&
		bytes.Equal(cur.Data[corev1.DockerConfigJsonKey], data) && len(cur.StringData) == 0 {
		return name, nil
	}
	cur.Labels[names.LabelRillRegistry] = registry.Name
	cur.Data = map[string][]byte{corev1.DockerConfigJsonKey: data}
	err = c.Update(ctx, &cur)
	switch {
	case err == nil:
		return name, nil
	case apierrors.IsForbidden(err), apierrors.IsInvalid(err):
		return "", failed("secret %s could not be updated in namespace %s: %s", name, namespace, oneLine(err))
	}
	return "", waiting(err, "waiting to update secret %s", name)
}

// readThrough is a client whose reads go to rd, writes to the embedded
// client: the start sequence reads Secrets and Rills straight from the API
// server, never through a cache.
type readThrough struct {
	client.Client
	rd client.Reader
}

func (c readThrough) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return c.rd.Get(ctx, key, obj, opts...)
}

func (c readThrough) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return c.rd.List(ctx, list, opts...)
}

// ensurePullSecrets copies the pull secret of each registry in regs (by
// name) into the run's namespace, in name order.
func (r *RunReconciler) ensurePullSecrets(ctx context.Context, run *v1alpha1.Run, regs map[string]*v1alpha1.RillRegistry) *stepError {
	if len(regs) == 0 {
		return nil
	}
	c := readThrough{Client: r.Client, rd: r.reader()}
	for _, name := range slices.Sorted(maps.Keys(regs)) {
		if _, err := ensurePullSecret(ctx, c, regs[name], run.Namespace); err != nil {
			var serr *stepError
			if errors.As(err, &serr) {
				return serr
			}
			return waiting(err, "waiting to copy the pull secret of registry %s", name)
		}
	}
	return nil
}

// nodeStep prefixes the message of serr with node's id.
func nodeStep(node string, serr *stepError) *stepError {
	out := *serr
	out.msg = fmt.Sprintf("node %q: %s", node, serr.msg)
	return &out
}
