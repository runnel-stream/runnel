package deploy

import (
	"fmt"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

// The broker: two replicas as runnel-broker, serving TLS on 8443 with the
// serving certificate the operator issues for it (Secret runnel-broker-tls,
// its own key), metrics on 9090; a Service on 8443;
// a PodDisruptionBudget that keeps one replica up.
func TestBrokerDeployment(t *testing.T) {
	for _, dir := range []string{"base", "dev", filepath.Join("..", "test", "kind", "overlay")} {
		objs := render(t, dir)
		d := deployment(t, objs, names.BrokerName)
		require.Equal(t, ptr.To[int32](2), d.Spec.Replicas, dir)
		spec := d.Spec.Template.Spec
		require.Equal(t, names.BrokerName, spec.ServiceAccountName, dir)
		require.NotNil(t, spec.SecurityContext, dir)
		require.Equal(t, ptr.To(true), spec.SecurityContext.RunAsNonRoot, dir)
		// The projected coordinator token is 0440 root-owned: readable by the
		// image's user (65532) only through the pod's fsGroup.
		require.Equal(t, ptr.To[int64](65532), spec.SecurityContext.FSGroup, "%s: fsGroup", dir)
		require.Len(t, spec.Containers, 1, dir)
		c := spec.Containers[0]
		require.Equal(t, names.BrokerName, strings.Split(c.Image, ":")[0], dir)
		require.Subset(t, c.Args, []string{
			"--listen=:" + strconv.Itoa(names.BrokerPort),
			"--metrics=:" + strconv.Itoa(names.BrokerMetricsPort),
			"--tls-dir=" + names.CoordinatorTLSDir,
		}, dir)
		require.NotContains(t, c.Args, "--plaintext", dir)
		require.NotNil(t, c.SecurityContext, dir)
		require.Equal(t, ptr.To(false), c.SecurityContext.AllowPrivilegeEscalation, dir)
		require.Equal(t, ptr.To(true), c.SecurityContext.ReadOnlyRootFilesystem, dir)

		var mount *corev1.VolumeMount
		for i, m := range c.VolumeMounts {
			if m.MountPath == names.CoordinatorTLSDir {
				mount = &c.VolumeMounts[i]
			}
		}
		require.NotNil(t, mount, "%s: TLS Secret mount", dir)
		require.True(t, mount.ReadOnly, dir)
		require.Empty(t, mount.SubPath, "%s: a subPath mount would not see a renewed certificate", dir)
		i := slices.IndexFunc(spec.Volumes, func(v corev1.Volume) bool { return v.Name == mount.Name })
		require.GreaterOrEqual(t, i, 0, dir)
		require.NotNil(t, spec.Volumes[i].Secret, dir)
		require.Equal(t, names.BrokerTLSSecret, spec.Volumes[i].Secret.SecretName, dir)
		require.True(t, spec.Volumes[i].Secret.Optional == nil || !*spec.Volumes[i].Secret.Optional, "%s: the pod waits for the operator's Secret", dir)
		// Besides the TLS Secret, the coordinator's token and CA bundle for
		// the mint audits (the broker's Kubernetes client uses the
		// projected token Kubernetes mounts by default).
		require.Len(t, spec.Volumes, 2, dir)
		require.Subset(t, c.Args, []string{
			"--coordinator-url=" + names.BrokerCoordinatorURL,
			"--coordinator-token-file=" + names.BrokerCoordinatorTokenFile,
			"--ca-file=" + names.BrokerCAFile,
		}, dir)
		var cm *corev1.VolumeMount
		for i, m := range c.VolumeMounts {
			if m.MountPath == path.Dir(names.BrokerCoordinatorTokenFile) {
				cm = &c.VolumeMounts[i]
			}
		}
		require.NotNil(t, cm, "%s: coordinator token mount", dir)
		require.True(t, cm.ReadOnly, dir)
		require.Empty(t, cm.SubPath, "%s: a subPath mount would not see a renewed token", dir)
		j := slices.IndexFunc(spec.Volumes, func(v corev1.Volume) bool { return v.Name == cm.Name })
		require.GreaterOrEqual(t, j, 0, dir)
		pv := spec.Volumes[j].Projected
		require.NotNil(t, pv, dir)
		require.Len(t, pv.Sources, 2, dir)
		require.NotNil(t, pv.Sources[0].ServiceAccountToken, dir)
		require.Equal(t, names.TokenAudience, pv.Sources[0].ServiceAccountToken.Audience, dir)
		require.Equal(t, path.Base(names.BrokerCoordinatorTokenFile), pv.Sources[0].ServiceAccountToken.Path, dir)
		require.NotNil(t, pv.Sources[1].ConfigMap, dir)
		require.Equal(t, names.CABundleConfigMap, pv.Sources[1].ConfigMap.Name, dir)
		require.Equal(t, ptr.To(true), pv.Sources[1].ConfigMap.Optional, "%s: the pod starts before the operator's bundle", dir)
		require.Equal(t, []corev1.KeyToPath{{Key: names.CABundleKey, Path: "ca/" + names.CABundleKey}}, pv.Sources[1].ConfigMap.Items, dir)

		for _, p := range []*corev1.Probe{c.ReadinessProbe, c.LivenessProbe} {
			require.NotNil(t, p, dir)
			require.NotNil(t, p.HTTPGet, dir)
			require.Equal(t, "/healthz", p.HTTPGet.Path, dir)
			require.Equal(t, intstr.FromString("mint"), p.HTTPGet.Port, dir)
			require.Equal(t, corev1.URISchemeHTTPS, p.HTTPGet.Scheme, dir)
		}
		require.NotNil(t, d.Spec.Selector, dir)
		require.Equal(t, map[string]string{"app.kubernetes.io/name": names.BrokerName}, d.Spec.Selector.MatchLabels, dir)

		svcs := named(objs, "Service", names.BrokerName)
		require.Len(t, svcs, 1, dir)
		svc := convert[corev1.Service](t, svcs[0])
		require.Equal(t, names.SystemNamespace, svc.Namespace, dir)
		require.Equal(t, d.Spec.Selector.MatchLabels, svc.Spec.Selector, dir)
		require.Len(t, svc.Spec.Ports, 1, dir)
		require.Equal(t, int32(names.BrokerPort), svc.Spec.Ports[0].Port, dir)
		require.Equal(t, intstr.FromString("mint"), svc.Spec.Ports[0].TargetPort, dir)

		pdbs := named(objs, "PodDisruptionBudget", names.BrokerName)
		require.Len(t, pdbs, 1, dir)
		pdb := convert[policyv1.PodDisruptionBudget](t, pdbs[0])
		require.Equal(t, names.SystemNamespace, pdb.Namespace, dir)
		require.Equal(t, ptr.To(intstr.FromInt32(1)), pdb.Spec.MinAvailable, dir)
		require.Equal(t, d.Spec.Selector, pdb.Spec.Selector, dir)
	}
}

// Only the operator makes and changes pods of Runs in environment
// namespaces: see run-pods-policy.yaml for the rules. The kind overlay
// also exempts kind's admin user, whom the kind tests forge pods as.
func TestRunPodsPolicy(t *testing.T) {
	operatorOnly := ""
	for _, dir := range []string{"base", "dev", filepath.Join("..", "test", "kind", "overlay")} {
		objs := render(t, dir)
		ps := named(objs, "ValidatingAdmissionPolicy", names.RunPodsPolicy)
		require.Len(t, ps, 1, dir)
		p := convert[admissionregistrationv1.ValidatingAdmissionPolicy](t, ps[0])
		require.Equal(t, ptr.To(admissionregistrationv1.Fail), p.Spec.FailurePolicy, dir)
		mc := p.Spec.MatchConstraints
		require.Len(t, mc.ResourceRules, 1, dir)
		r := mc.ResourceRules[0]
		require.Equal(t, []string{""}, r.APIGroups, dir)
		require.Equal(t, []string{"pods", "pods/ephemeralcontainers"}, r.Resources, dir)
		require.ElementsMatch(t, []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update},
			r.Operations, dir)
		require.Equal(t, &metav1.LabelSelector{MatchLabels: map[string]string{names.LabelEnvironment: names.EnvironmentEnabled}},
			mc.NamespaceSelector, dir)

		sas := named(objs, "ServiceAccount", operatorName)
		require.Len(t, sas, 1, dir)
		user := "system:serviceaccount:" + sas[0].GetNamespace() + ":" + operatorName
		operatorOnly = "request.userInfo.username != '" + user + "'"
		require.Len(t, p.Spec.MatchConditions, 1, dir)
		want := operatorOnly
		if dir != "base" && dir != "dev" {
			want = operatorOnly + " && request.userInfo.username != 'kubernetes-admin'"
		}
		require.Equal(t, want, p.Spec.MatchConditions[0].Expression, dir)
		require.Len(t, p.Spec.Validations, 5, dir)
		for _, v := range p.Spec.Validations {
			require.Contains(t, v.Message, operatorName, dir)
		}
		requireDenyBinding(t, objs, names.RunPodsPolicy, dir)
	}
}

// With deploy/base's RBAC and policies, in an environment namespace: the
// operator creates and changes pods of Runs; anyone else (here the
// cluster's admin, whom RBAC does not stop) is refused a pod owned by a
// Run or labelled with a Run's uid, may not add or change either on an
// existing pod, nor change a marked pod's runnel.stream/* labels or
// images, nor add ephemeral containers to it; it may update a marked pod
// otherwise, drop its owner references (as the garbage collector does),
// and make and debug other pods. Outside environment namespaces the policy
// does not apply.
func TestRunPodsOnlyByOperator(t *testing.T) {
	t.Parallel()
	operatorUser := "system:serviceaccount:" + names.SystemNamespace + ":" + operatorName
	cfg, admin := envtest.StartAs(t, operatorUser, "system:serviceaccounts", "system:serviceaccounts:"+names.SystemNamespace)
	ctx := t.Context()
	for _, o := range render(t, "base") {
		if slices.Contains(installedKinds, o.GetKind()) {
			require.NoError(t, admin.Create(ctx, o), "%s %s", o.GetKind(), o.GetName())
		}
	}
	operator, err := client.New(cfg, client.Options{Scheme: envtest.Scheme})
	require.NoError(t, err)

	const env, plain = "cinelabs-dev", "elsewhere"
	require.NoError(t, admin.Create(ctx, ns(env, map[string]string{names.LabelEnvironment: names.EnvironmentEnabled})))
	require.NoError(t, admin.Create(ctx, ns(plain, nil)))
	role := names.EnvironmentOperatorRole
	require.NoError(t, admin.Create(ctx, roleBinding(env, names.ConsoleBinding(role), role, subjectOf(role, env))))
	// The operator's roles grant no pod update; this test grants it, to
	// show the policy lets the operator through.
	require.NoError(t, admin.Create(ctx, &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Namespace: env, Name: "test-pod-update"},
		Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"pods", "pods/ephemeralcontainers"}, Verbs: []string{"update"}}}}))
	require.NoError(t, admin.Create(ctx, &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Namespace: env, Name: "test-pod-update"},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "test-pod-update"},
		Subjects: []rbacv1.Subject{subjectOf(role, env)}}))
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: env, Name: "etl-1"},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"}}}
	require.NoError(t, admin.Create(ctx, run))

	owned := func(namespace, name string, ref, label bool) *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
			Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{{Name: "shim", Image: "example.com/shim:1"}},
				Containers:     []corev1.Container{{Name: names.NodeContainer, Image: "example.com/read:1"}},
			}}
		if label {
			p.Labels = map[string]string{names.LabelRunUID: string(run.UID), names.LabelNode: "read"}
		}
		if ref {
			p.OwnerReferences = []metav1.OwnerReference{{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Run",
				Name: run.Name, UID: run.UID, Controller: ptr.To(true)}}
		}
		return p
	}
	get := func(name string) *corev1.Pod {
		t.Helper()
		var p corev1.Pod
		require.NoError(t, admin.Get(ctx, types.NamespacedName{Namespace: env, Name: name}, &p))
		return &p
	}
	refused := func(err error, what string) {
		t.Helper()
		require.Error(t, err, what)
		require.True(t, apierrors.IsForbidden(err) || apierrors.IsInvalid(err), "%s: %v", what, err)
		require.Contains(t, err.Error(), names.RunPodsPolicy, what)
	}
	debug := func(p *corev1.Pod) *corev1.Pod {
		p = p.DeepCopy()
		p.Spec.EphemeralContainers = append(p.Spec.EphemeralContainers, corev1.EphemeralContainer{
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: fmt.Sprintf("debug-%d", len(p.Spec.EphemeralContainers)),
				Image: "example.com/debug:1", TerminationMessagePolicy: corev1.TerminationMessageReadFile, ImagePullPolicy: corev1.PullIfNotPresent}})
		return p
	}

	// The policy takes a moment to become active.
	i := 0
	require.Eventually(t, func() bool {
		i++
		err := admin.Create(ctx, owned(env, fmt.Sprintf("probe-%d", i), true, true))
		return err != nil && strings.Contains(err.Error(), names.RunPodsPolicy)
	}, guardWait, guardTick, "the run-pods policy never became active")

	refused(admin.Create(ctx, owned(env, "forged-ref", true, false)), "a pod owned by a Run")
	refused(admin.Create(ctx, owned(env, "forged-label", false, true)), "a pod labelled with a Run's uid")
	// Another group's kind Run is not a Run of Runnel.
	other := owned(env, "other-run", false, false)
	other.OwnerReferences = []metav1.OwnerReference{{APIVersion: "example.com/v1", Kind: "Run", Name: "x", UID: "u"}}
	require.NoError(t, admin.Create(ctx, other), "another group's Run")

	// The operator makes them, and may change them.
	require.NoError(t, operator.Create(ctx, owned(env, "etl-1-read-0", true, true)), "the operator's pod")
	pod := get("etl-1-read-0")
	pod.Labels[names.LabelAttempt] = "1"
	pod.Spec.Containers[0].Image = "example.com/read:2"
	require.NoError(t, operator.Update(ctx, pod), "the operator's update")
	require.NoError(t, operator.SubResource("ephemeralcontainers").Update(ctx, debug(get("etl-1-read-0"))), "the operator's ephemeral container")

	// Others may update it keeping its Run, its labels and images.
	pod = get("etl-1-read-0")
	pod.Labels["team"] = "a"
	pod.Annotations = map[string]string{"note": "x"}
	require.NoError(t, admin.Update(ctx, pod), "an update keeping its Run")

	for what, change := range map[string]func(p *corev1.Pod){
		"changing its run-uid label":    func(p *corev1.Pod) { p.Labels[names.LabelRunUID] = "another-uid" },
		"changing its node label":       func(p *corev1.Pod) { p.Labels[names.LabelNode] = "write" },
		"removing its node label":       func(p *corev1.Pod) { delete(p.Labels, names.LabelNode) },
		"adding a runnel.stream/ label": func(p *corev1.Pod) { p.Labels[names.APIGroup+"/replica"] = "3" },
		"changing its owner reference":  func(p *corev1.Pod) { p.OwnerReferences[0].UID = "another-uid" },
		"swapping a container's image":  func(p *corev1.Pod) { p.Spec.Containers[0].Image = "example.com/evil:1" },
		"swapping an init container's":  func(p *corev1.Pod) { p.Spec.InitContainers[0].Image = "example.com/evil:1" },
	} {
		p := get("etl-1-read-0")
		change(p)
		refused(admin.Update(ctx, p), what)
	}
	refused(admin.SubResource("ephemeralcontainers").Update(ctx, debug(get("etl-1-read-0"))), "an ephemeral container in a pod of a Run")

	// The garbage collector, orphaning it, drops its owner references.
	pod = get("etl-1-read-0")
	pod.OwnerReferences = nil
	require.NoError(t, admin.Update(ctx, pod), "dropping its owner reference")
	// Still marked by its label: its images stay.
	pod = get("etl-1-read-0")
	pod.Spec.Containers[0].Image = "example.com/evil:1"
	refused(admin.Update(ctx, pod), "swapping the image of a pod labelled with its Run")

	// A plain pod may not be made one of a Run after the fact; it may be
	// debugged and its images changed.
	require.NoError(t, admin.Create(ctx, owned(env, "plain", false, false)))
	forged := get("plain")
	forged.OwnerReferences = owned(env, "x", true, false).OwnerReferences
	refused(admin.Update(ctx, forged), "adding an owner reference to a Run")
	forged = get("plain")
	forged.Labels = map[string]string{names.LabelRunUID: string(run.UID)}
	refused(admin.Update(ctx, forged), "adding the run-uid label")
	plainPod := get("plain")
	plainPod.Spec.Containers[0].Image = "example.com/read:2"
	plainPod.Labels = map[string]string{names.APIGroup + "/whatever": "x"}
	require.NoError(t, admin.Update(ctx, plainPod), "a plain pod's image and labels")
	require.NoError(t, admin.SubResource("ephemeralcontainers").Update(ctx, debug(get("plain"))), "debugging a plain pod")

	// Outside environment namespaces the policy does not apply.
	require.NoError(t, admin.Create(ctx, owned(plain, "elsewhere", true, true)), "outside an environment namespace")
}
