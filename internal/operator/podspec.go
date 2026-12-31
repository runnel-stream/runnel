// Package operator holds the Kubernetes operator's logic: building node pods
// and judging their state.
package operator

import (
	"bytes"
	"fmt"
	"maps"
	"path"
	"reflect"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/imagemirror"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/params"
)

const (
	// maxConfigBytes caps the rendered configs of one run, so the ConfigMap
	// stays under the API server's object size limit.
	maxConfigBytes = 1 << 20

	tokenExpirySeconds = 3600
	// uidChars is how many hex characters of the run UID a shortened name
	// carries.
	uidChars = 8

	sharedVolume = names.Product
	configVolume = "config"
	tokenVolume  = "token"
	caVolume     = "ca"
	// brokerTokenVolume holds the projected token a pod with credentials
	// proves itself to the broker with, at names.BrokerTokenPath.
	brokerTokenVolume = "broker-token"
	// tokensVolume and credentialsVolume hold the files the shim writes a
	// node's minted credentials to (names.TokensDir, names.CredentialsDir):
	// in memory, never on the node's disk, writable whatever the image's
	// root file system.
	tokensVolume      = "tokens"
	credentialsVolume = "credentials"
	// shmVolume is the memory volume at shmDir of a node with shared memory;
	// without it the container runtime gives the program 64 MiB there.
	shmVolume = "shm"
	shmDir    = "/dev/shm"

	configKeySuffix = ".json"
	configMapSuffix = "config"
)

var (
	runKind = reflect.TypeFor[v1alpha1.Run]().Name()

	initCPU    = resource.MustParse("10m")
	initMemory = resource.MustParse("32Mi")

	// A token file is a few KiB; a static credential's values come from one
	// Secret, at most 1 MiB.
	tokensSizeLimit      = resource.MustParse("1Mi")
	credentialsSizeLimit = resource.MustParse("2Mi")
)

// PodParams is everything one node attempt's pod is built from.
type PodParams struct {
	Run      *v1alpha1.Run
	Node     v1alpha1.Node
	Resolved v1alpha1.ResolvedNode
	Attempt  int
	// Params are the run's effective parameters.
	Params                     map[string]any
	ShimImage, CoordinatorAddr string
	// ImageMirrors rewrite the image of the node's container, never the
	// shim's.
	ImageMirrors imagemirror.Mirrors
	// TLS mounts the CA bundle ConfigMap and points the shim at it: the
	// shim then verifies the coordinator under its server name.
	TLS bool
	// RedirectAllow is the shim's EnvRedirectAllow.
	RedirectAllow string
	// BrokerAddr is the shim's EnvBrokerAddr, set only in the pod of a
	// node with credentials (Resolved.Credentials).
	BrokerAddr string
	// Slot is the replica slot of a parallel node's pod, whose Attempt is
	// then the slot's; nil: not a replica. Resolved.Parallel must be set for
	// a replica.
	Slot *int
}

// PodName is the name of a node attempt's pod:
// <run>-<uid>-<node>-<attempt>, see childName.
func PodName(run *v1alpha1.Run, node string, attempt int) string {
	return childName(run, node+"-"+strconv.Itoa(attempt))
}

// ReplicaPodName is the name of the pod of an attempt of a parallel node's
// replica slot: <run>-<uid>-<node>-r<slot>-<attempt>, see childName. With a
// node ID of at most 32 characters, a slot below 64 and an int32 attempt
// the part after the run name is at most 56 characters, so the run name is
// cut (to 6 characters at the least) and the name stays a DNS label.
func ReplicaPodName(run *v1alpha1.Run, node string, slot, attempt int) string {
	return childName(run, node+"-r"+strconv.Itoa(slot)+"-"+strconv.Itoa(attempt))
}

// ConfigMapName is the name of the run's config ConfigMap:
// <run>-<uid>-config, see childName.
func ConfigMapName(run *v1alpha1.Run) string {
	return childName(run, configMapSuffix)
}

// childName is <run>-<uid>-<suffix>: uid is the first characters of the run
// UID, so names differ between runs (also a run re-created under the same
// name); the run name, dots replaced, is cut so the whole is a DNS label.
// It panics on a run without a UID.
func childName(run *v1alpha1.Run, suffix string) string {
	if run.UID == "" {
		panic(fmt.Sprintf("operator: run %s/%s has no UID", run.Namespace, run.Name))
	}
	tail := shortUID(run) + "-" + suffix
	keep := validation.DNS1123LabelMaxLength - len(tail) - 1
	prefix := strings.ReplaceAll(run.Name, ".", "-")
	if keep < len(prefix) {
		prefix = prefix[:max(keep, 0)]
	}
	if prefix == "" {
		return tail
	}
	return prefix + "-" + tail
}

func shortUID(run *v1alpha1.Run) string {
	uid := strings.ToLower(strings.ReplaceAll(string(run.UID), "-", ""))
	return uid[:min(uidChars, len(uid))]
}

func ownerRef(run *v1alpha1.Run) metav1.OwnerReference {
	return *metav1.NewControllerRef(run, v1alpha1.GroupVersion.WithKind(runKind))
}

func hasConfig(n v1alpha1.Node) bool {
	return n.Config != nil && len(bytes.TrimSpace(n.Config.Raw)) > 0
}

func configKey(node string) string { return node + configKeySuffix }

// BuildPod builds the pod of one node attempt.
func BuildPod(p PodParams) *corev1.Pod {
	run, node := p.Run, p.Node

	command := append([]string{names.ShimPath, "--"}, renderArgv(p.Resolved.Argv, int(p.Resolved.ImageArgc), p.Params)...)

	volumes := []corev1.Volume{
		{Name: sharedVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: tokenVolume, VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
			Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
				Audience:          names.TokenAudience,
				ExpirationSeconds: ptr(int64(tokenExpirySeconds)),
				Path:              path.Base(names.TokenFile),
			}}},
		}}},
	}
	mounts := []corev1.VolumeMount{
		{Name: sharedVolume, MountPath: names.MountDir},
		{Name: tokenVolume, MountPath: names.TokenDir, ReadOnly: true},
	}
	if hasConfig(node) {
		volumes = append(volumes, corev1.Volume{Name: configVolume, VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: ConfigMapName(run)}},
		}})
		mounts = append(mounts, corev1.VolumeMount{
			Name: configVolume, MountPath: names.ConfigFile, SubPath: configKey(node.ID), ReadOnly: true,
		})
	}

	if p.TLS {
		// Without subPath: a renewed bundle reaches running pods.
		volumes = append(volumes, corev1.Volume{Name: caVolume, VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: names.CABundleConfigMap}},
		}})
		mounts = append(mounts, corev1.VolumeMount{Name: caVolume, MountPath: names.CADir, ReadOnly: true})
	}

	// A node with credentials proves itself to the broker with a token of
	// its own audience; its shim verifies the broker with the CA bundle
	// above (EnvCAFile), as it verifies the coordinator.
	if len(p.Resolved.Credentials) > 0 {
		volumes = append(volumes, corev1.Volume{Name: brokerTokenVolume, VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
			Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
				Audience:          names.BrokerAudience,
				ExpirationSeconds: ptr(int64(tokenExpirySeconds)),
				Path:              path.Base(names.BrokerTokenPath),
			}}},
		}}})
		mounts = append(mounts, corev1.VolumeMount{Name: brokerTokenVolume, MountPath: path.Dir(names.BrokerTokenPath), ReadOnly: true})
		for _, v := range []struct {
			name, dir string
			limit     resource.Quantity
		}{{tokensVolume, names.TokensDir, tokensSizeLimit}, {credentialsVolume, names.CredentialsDir, credentialsSizeLimit}} {
			volumes = append(volumes, corev1.Volume{Name: v.name, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{
				Medium: corev1.StorageMediumMemory, SizeLimit: ptr(v.limit.DeepCopy()),
			}}})
			mounts = append(mounts, corev1.VolumeMount{Name: v.name, MountPath: v.dir})
		}
	}

	// No size limit: what the program puts there counts against its
	// container's memory limit.
	if p.Resolved.SharedMemory {
		volumes = append(volumes, corev1.Volume{Name: shmVolume, VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory},
		}})
		mounts = append(mounts, corev1.VolumeMount{Name: shmVolume, MountPath: shmDir})
	}

	initResources := corev1.ResourceList{corev1.ResourceCPU: initCPU, corev1.ResourceMemory: initMemory}

	name := PodName(run, node.ID, p.Attempt)
	labels := map[string]string{
		names.LabelRun:     names.RunLabel(run.Name),
		names.LabelRunUID:  string(run.UID),
		names.LabelNode:    node.ID,
		names.LabelAttempt: strconv.Itoa(p.Attempt),
	}
	// A Run started by a queue names its queue and item; its pods do too.
	for _, key := range []string{names.LabelQueueUID, names.LabelQueueItem} {
		if v, ok := run.Labels[key]; ok {
			labels[key] = v
		}
	}
	if p.Slot != nil {
		name = ReplicaPodName(run, node.ID, *p.Slot, p.Attempt)
		labels[names.LabelReplica] = strconv.Itoa(*p.Slot)
	}

	// Here alone is a node's image rewritten: the run's status and history
	// keep the one its pipeline or rill names, which every check was made on.
	image, mirrored := p.ImageMirrors.Rewrite(p.Resolved.Image)
	var annotations map[string]string
	if mirrored {
		annotations = map[string]string{names.AnnotationMirrorOf: p.Resolved.Image}
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       run.Namespace,
			Labels:          labels,
			Annotations:     annotations,
			OwnerReferences: []metav1.OwnerReference{ownerRef(run)},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Volumes:       volumes,
			InitContainers: []corev1.Container{{
				Name:         names.ShimInitContainer,
				Image:        p.ShimImage,
				Command:      []string{names.ShimBinary, names.ShimInstallCommand, names.ShimPath},
				VolumeMounts: []corev1.VolumeMount{{Name: sharedVolume, MountPath: names.MountDir}},
				Resources:    corev1.ResourceRequirements{Requests: initResources, Limits: initResources.DeepCopy()},
				SecurityContext: &corev1.SecurityContext{
					AllowPrivilegeEscalation: ptr(false),
					Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
					RunAsNonRoot:             ptr(true),
					SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
				},
			}},
			Containers: []corev1.Container{{
				Name:         names.NodeContainer,
				Image:        image,
				Command:      command,
				Env:          nodeEnv(node.Env, p),
				EnvFrom:      copySlice(node.EnvFrom, func(e corev1.EnvFromSource) corev1.EnvFromSource { return *e.DeepCopy() }),
				Resources:    *node.Resources.DeepCopy(),
				VolumeMounts: mounts,
			}},
			NodeSelector:       maps.Clone(node.NodeSelector),
			Tolerations:        copySlice(node.Tolerations, func(t corev1.Toleration) corev1.Toleration { return *t.DeepCopy() }),
			ServiceAccountName: serviceAccount(node),
			ImagePullSecrets:   imagePullSecrets(node, p.Resolved),
		},
	}
	if p.Slot != nil {
		// A replica told to stop finishes its batch within its drain time,
		// and the shim's own end (a worker's shutdown, the session's close)
		// fits into the margin: no stop ends in SIGKILL. An ordinary node's
		// pod keeps the Kubernetes default.
		pod.Spec.TerminationGracePeriodSeconds = ptr(int64(drainSeconds(p)) + names.DrainMarginSeconds)
	}
	applyPlacement(pod, p.Resolved.Placement)
	return pod
}

// imagePullSecrets are the node's own pull secrets, then the copy of its
// rill registry's frozen at start, unless the node lists it already.
func imagePullSecrets(node v1alpha1.Node, resolved v1alpha1.ResolvedNode) []corev1.LocalObjectReference {
	out := slices.Clone(node.ImagePullSecrets)
	if resolved.PullSecret == "" {
		return out
	}
	ref := corev1.LocalObjectReference{Name: resolved.PullSecret}
	if !slices.Contains(out, ref) {
		out = append(out, ref)
	}
	return out
}

// applyPlacement merges the node class frozen into the run under what the
// node set itself: the class's nodeSelector keys the node lacks, its
// tolerations the node does not already have, and its resources for each
// resource name the node's main container sets in neither requests nor
// limits; the init container keeps its own. The pod is labelled with the
// class. nil: no class, the pod is left as it is.
func applyPlacement(pod *corev1.Pod, pl *v1alpha1.NodeClassPlacement) {
	if pl == nil {
		return
	}
	pod.Labels[names.LabelNodeClass] = pl.Class
	for k, v := range pl.NodeSelector {
		if _, ok := pod.Spec.NodeSelector[k]; ok {
			continue
		}
		if pod.Spec.NodeSelector == nil {
			pod.Spec.NodeSelector = map[string]string{}
		}
		pod.Spec.NodeSelector[k] = v
	}
	for _, t := range pl.Tolerations {
		if !slices.ContainsFunc(pod.Spec.Tolerations, func(have corev1.Toleration) bool { return equality.Semantic.DeepEqual(have, t) }) {
			pod.Spec.Tolerations = append(pod.Spec.Tolerations, *t.DeepCopy())
		}
	}
	res := &pod.Spec.Containers[0].Resources
	*res = placedResources(*res, pl)
}

// placedResources is own with the class's resources merged under it, per
// resource name across requests and limits: a name own sets in either
// belongs to the node and the class adds nothing for it; for any other name
// the class's request and limit both apply. own is not changed.
func placedResources(own corev1.ResourceRequirements, pl *v1alpha1.NodeClassPlacement) corev1.ResourceRequirements {
	out := *own.DeepCopy()
	if pl == nil {
		return out
	}
	nodeSets := func(name corev1.ResourceName) bool {
		_, inReq := own.Requests[name]
		_, inLim := own.Limits[name]
		return inReq || inLim
	}
	out.Requests = addResources(out.Requests, pl.Resources.Requests, nodeSets)
	out.Limits = addResources(out.Limits, pl.Resources.Limits, nodeSets)
	return out
}

// addResources is own with each entry of from added whose resource name
// skip does not report.
func addResources(own, from corev1.ResourceList, skip func(corev1.ResourceName) bool) corev1.ResourceList {
	for name, q := range from {
		if skip(name) {
			continue
		}
		if own == nil {
			own = corev1.ResourceList{}
		}
		own[name] = q.DeepCopy()
	}
	return own
}

// drainSeconds is the resolved drain time of a replica's node.
func drainSeconds(p PodParams) int32 {
	if p.Resolved.Parallel == nil {
		return 0
	}
	return p.Resolved.Parallel.DrainSeconds
}

// renderArgv renders each argument on its own: a value never splits into
// several arguments. The first imageArgc elements come from the image and
// are not the author's text: they are not rendered, and every $ in them is
// doubled, so that after the kubelet's expansion (which applies because the
// pod sets command) the process receives them exactly as the image declares
// them.
func renderArgv(argv []string, imageArgc int, p map[string]any) []string {
	out := make([]string, len(argv))
	for i, a := range argv {
		if i < imageArgc {
			out[i] = strings.ReplaceAll(a, "$", "$$")
			continue
		}
		out[i] = renderForKubelet(a, p)
	}
	return out
}

// renderForKubelet renders placeholders in a command, args or env value.
// The kubelet expands $(NAME) and collapses $$ in those fields, so every $
// in a substituted value is doubled: the process receives the parameter as
// it was, and a parameter cannot reach other variables. Text the author
// wrote is left as is, $(NAME) references included, with one exception: an
// unescaped author $ directly before a placeholder (an odd run of $) would
// join a value starting with "(" into a reference, so an extra $ is put in
// front of the value, which leaves the process seeing that $ literally,
// exactly as the kubelet would have passed it on before any value.
func renderForKubelet(s string, p map[string]any) string {
	return params.RenderTextWith(s, p, func(before, v string) string {
		v = strings.ReplaceAll(v, "$", "$$")
		if trailingDollars(before)%2 == 1 {
			v = "$" + v
		}
		return v
	})
}

// trailingDollars counts the $ characters that end s.
func trailingDollars(s string) int {
	return len(s) - len(strings.TrimRight(s, "$"))
}

// nodeEnv is the node's env with plain values rendered, followed by every
// variable the shim reads. User entries with the shim's prefix are dropped;
// since env beats envFrom, a prefixed envFrom entry cannot set them either.
func nodeEnv(env []corev1.EnvVar, pp PodParams) []corev1.EnvVar {
	p := pp.Params
	var caFile, serverName string
	if pp.TLS {
		caFile, serverName = names.CAFile, names.CoordinatorServerName
	}
	system := []corev1.EnvVar{
		{Name: names.EnvCoordinatorAddr, Value: pp.CoordinatorAddr},
		{Name: names.EnvTokenFile, Value: names.TokenFile},
		{Name: names.EnvToken, Value: ""},
		{Name: names.EnvStateFile, Value: ""},
		{Name: names.EnvRedirectAllow, Value: pp.RedirectAllow},
		{Name: names.EnvConnectDeadline, Value: names.DefaultConnectDeadline.String()},
		{Name: names.EnvCAFile, Value: caFile},
		{Name: names.EnvServerName, Value: serverName},
		{Name: names.EnvRunUID, Value: string(pp.Run.UID)},
		{Name: names.EnvNodeID, Value: pp.Node.ID},
		{Name: names.EnvWorkID, Value: ""},
	}
	if pp.Slot != nil {
		system = append(system, corev1.EnvVar{Name: names.EnvDrainSeconds, Value: strconv.Itoa(int(drainSeconds(pp)))})
		if par := pp.Resolved.Parallel; par != nil && par.AnnouncesReady {
			system = append(system, corev1.EnvVar{Name: names.EnvAnnouncesReady, Value: "1"})
		}
	}
	if pp.Resolved.StartAfterInput && pp.Slot == nil {
		system = append(system, corev1.EnvVar{Name: names.EnvStartAfterInput, Value: "1"})
	}
	if asksForGPU(placedResources(pp.Node.Resources, pp.Resolved.Placement)) {
		system = append(system, corev1.EnvVar{Name: names.EnvGPU, Value: "1"})
	}
	if creds := pp.Resolved.Credentials; len(creds) > 0 {
		system = append(system,
			corev1.EnvVar{Name: names.EnvBrokerAddr, Value: pp.BrokerAddr},
			corev1.EnvVar{Name: names.EnvCredentials, Value: credentialsEnv(creds)})
	}
	// A rill that is given a static credential is the installation's
	// program holding the operator's login: the Pipeline's author must not
	// change how it starts.
	guarded := holdsStaticCredential(pp.Resolved)
	if guarded {
		for _, name := range emptyForStaticRill {
			system = append(system, corev1.EnvVar{Name: name, Value: ""})
		}
	}
	out := make([]corev1.EnvVar, 0, len(env)+len(system))
	for _, e := range env {
		if strings.HasPrefix(e.Name, names.EnvPrefix) || guarded && slices.Contains(droppedForStaticRill, e.Name) {
			continue
		}
		e = *e.DeepCopy()
		if e.ValueFrom == nil {
			e.Value = renderForKubelet(e.Value, p)
		}
		out = append(out, e)
	}
	return append(out, system...)
}

// droppedForStaticRill are the variables a node's env may not set for a rill
// that holds a static credential: with them the Go runtime logs what a
// program sends (GODEBUG), dumps its memory (GOTRACEBACK), or trusts other
// certificate authorities (SSL_CERT_FILE, SSL_CERT_DIR). The rills drop them
// themselves at their start as well; this is the second lock.
var droppedForStaticRill = []string{"GODEBUG", "GOTRACEBACK", "SSL_CERT_FILE", "SSL_CERT_DIR"}

// emptyForStaticRill are those of them the pod sets to nothing, which for Go
// is the same as unset: env beats envFrom, so a ConfigMap or Secret of the
// author's cannot set them either. The certificate variables are not among
// them: empty, they would leave a program that is not Go without any
// authority, and against envFrom the rill's own clean start stands.
var emptyForStaticRill = []string{"GODEBUG", "GOTRACEBACK"}

// holdsStaticCredential reports whether n is a rill's node that is given a
// static credential.
func holdsStaticCredential(n v1alpha1.ResolvedNode) bool {
	return n.Rill != "" && slices.ContainsFunc(n.Credentials, func(c v1alpha1.ResolvedCredential) bool { return c.Kind == "static" })
}

// asksForGPU reports whether a container with resources res is given an
// NVIDIA GPU, or a part of one (nvidia.com/gpu, nvidia.com/mig-…). An
// extended resource's limit equals its request, and the API server fills
// the request from the limit, so the limit says it.
func asksForGPU(res corev1.ResourceRequirements) bool {
	for name, q := range res.Limits {
		if strings.HasPrefix(string(name), "nvidia.com/") && q.Sign() > 0 {
			return true
		}
	}
	return false
}

// serviceAccount is the node's service account, else
// names.DefaultServiceAccount: the pod always mounts a projected
// service-account token, which needs a name. Clusters fill it in by
// admission; set here, the pod does not depend on that.
func serviceAccount(node v1alpha1.Node) string {
	if node.ServiceAccountName == "" {
		return names.DefaultServiceAccount
	}
	return node.ServiceAccountName
}

func copySlice[T any](s []T, cp func(T) T) []T {
	if s == nil {
		return nil
	}
	out := make([]T, len(s))
	for i, v := range s {
		out[i] = cp(v)
	}
	return out
}

func ptr[T any](v T) *T { return &v }

// BuildConfigMap renders every node's config into the run's ConfigMap, one
// key <node>.json per node that has a config. It is an error when the
// rendered configs total more than 1 MiB.
func BuildConfigMap(run *v1alpha1.Run, spec v1alpha1.PipelineSpec, p map[string]any) (*corev1.ConfigMap, error) {
	data := map[string]string{}
	total := 0
	for _, n := range spec.Nodes {
		if !hasConfig(n) {
			continue
		}
		rendered, err := params.RenderConfig(n.Config.Raw, p)
		if err != nil {
			return nil, fmt.Errorf("node %s: %w", n.ID, err)
		}
		total += len(rendered)
		data[configKey(n.ID)] = string(rendered)
	}
	if total > maxConfigBytes {
		return nil, fmt.Errorf("node configs total %d bytes after rendering, more than the limit of %d", total, maxConfigBytes)
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ConfigMapName(run),
			Namespace: run.Namespace,
			Labels: map[string]string{
				names.LabelRun:    names.RunLabel(run.Name),
				names.LabelRunUID: string(run.UID),
			},
			OwnerReferences: []metav1.OwnerReference{ownerRef(run)},
		},
		Immutable: ptr(true),
		Data:      data,
	}, nil
}
