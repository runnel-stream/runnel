// Package deploy holds the kustomize manifests; its test renders them.
package deploy

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/utils/ptr"

	"runnel.stream/runnel/internal/names"
)

var (
	operatorName    = names.OperatorName
	coordinatorName = names.Product + "-coordinator"
	pullSecretRole  = names.Product + "-pull-secret-reader"
	// The operator's and the console's Roles in names.RegistriesNamespace.
	operatorRegistriesRole = operatorName + "-registries"
	consoleRegistriesRole  = names.ConsoleName + "-registries"
	// The broker's and the console's Roles in names.CredentialsNamespace.
	brokerCredentialsRole  = names.BrokerName + "-credentials"
	consoleCredentialsRole = names.ConsoleName + "-credentials"
)

// render runs `kubectl kustomize dir`, a client-side command, and decodes
// its output. kubectl gets an empty home and a kubeconfig path that does
// not exist, so nothing could reach a cluster even by accident.
func render(t *testing.T, dir string) []*unstructured.Unstructured {
	t.Helper()
	kubectl, err := exec.LookPath("kubectl")
	require.NoError(t, err, "kubectl is required to render the manifests")
	home := t.TempDir()
	cmd := exec.Command(kubectl, "kustomize", dir)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "KUBECONFIG=" + filepath.Join(home, "none")}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(t, err, "kubectl kustomize %s: %s", dir, stderr.String())

	var objs []*unstructured.Unstructured
	dec := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(out), 4096)
	for {
		var m map[string]any
		err := dec.Decode(&m)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		if m != nil {
			objs = append(objs, &unstructured.Unstructured{Object: m})
		}
	}
	return objs
}

// of returns the objects of kind.
func of(objs []*unstructured.Unstructured, kind string) []*unstructured.Unstructured {
	var out []*unstructured.Unstructured
	for _, o := range objs {
		if o.GetKind() == kind {
			out = append(out, o)
		}
	}
	return out
}

func named(objs []*unstructured.Unstructured, kind, name string) []*unstructured.Unstructured {
	var out []*unstructured.Unstructured
	for _, o := range of(objs, kind) {
		if o.GetName() == name {
			out = append(out, o)
		}
	}
	return out
}

func convert[T any](t *testing.T, o *unstructured.Unstructured) *T {
	t.Helper()
	var v T
	require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(o.Object, &v))
	return &v
}

func deployment(t *testing.T, objs []*unstructured.Unstructured, name string) *appsv1.Deployment {
	t.Helper()
	ds := named(objs, "Deployment", name)
	require.Len(t, ds, 1, "Deployment %s", name)
	d := convert[appsv1.Deployment](t, ds[0])
	require.Equal(t, names.SystemNamespace, d.Namespace, name)
	return d
}

func TestManifestsRender(t *testing.T) {
	objs := render(t, "dev")

	require.Len(t, of(objs, "Deployment"), 5)
	deployment(t, objs, operatorName)
	deployment(t, objs, names.BrokerName)
	deployment(t, objs, names.ConsoleName)
	coordinator := deployment(t, objs, coordinatorName)
	deployment(t, objs, "minio")
	require.NotNil(t, coordinator.Spec.Replicas)
	require.Equal(t, int32(2), *coordinator.Spec.Replicas)
	// A new replica joins before an old one leaves; the membership moves
	// the runs between them.
	require.Equal(t, appsv1.RollingUpdateDeploymentStrategyType, coordinator.Spec.Strategy.Type)
	ru := coordinator.Spec.Strategy.RollingUpdate
	require.NotNil(t, ru)
	require.Equal(t, intstr.FromInt32(1), *ru.MaxSurge)
	require.Equal(t, intstr.FromInt32(0), *ru.MaxUnavailable)
	require.Equal(t, ptr.To[int64](30), coordinator.Spec.Template.Spec.TerminationGracePeriodSeconds)
	// Runnel's own pods go before pods without a priority, and after the
	// system's. Those of the Deployments evict none: a coordinator scaled up
	// on a full machine waits rather than cost pipeline pods an attempt. The
	// worker coordinators may evict; the value is the same, and the
	// scheduler evicts only pods of a lower priority, so never Runnel's own.
	pcs := map[string]*schedulingv1.PriorityClass{}
	for _, u := range of(objs, "PriorityClass") {
		pcs[u.GetName()] = convert[schedulingv1.PriorityClass](t, u)
	}
	require.Len(t, pcs, 2)
	for name, policy := range map[string]corev1.PreemptionPolicy{
		names.SystemPriorityClass: corev1.PreemptNever,
		names.WorkerPriorityClass: corev1.PreemptLowerPriority,
	} {
		pc, ok := pcs[name]
		require.True(t, ok, name)
		require.Equal(t, int32(1000000), pc.Value, name)
		require.False(t, pc.GlobalDefault, name)
		require.NotEmpty(t, pc.Description, name)
		require.Equal(t, ptr.To(policy), pc.PreemptionPolicy, name)
	}
	for _, d := range of(objs, "Deployment") {
		require.Equal(t, names.SystemPriorityClass, convert[appsv1.Deployment](t, d).Spec.Template.Spec.PriorityClassName, d.GetName())
	}
	env := map[string]string{}
	for _, e := range coordinator.Spec.Template.Spec.Containers[0].Env {
		if e.ValueFrom != nil && e.ValueFrom.FieldRef != nil {
			env[e.Name] = e.ValueFrom.FieldRef.FieldPath
		}
	}
	require.Equal(t, map[string]string{"POD_NAME": "metadata.name", "POD_UID": "metadata.uid", "POD_IP": "status.podIP"}, env,
		"the downward API gives the replica its Lease's name, owner and addresses")

	var crds []string
	for _, o := range of(objs, "CustomResourceDefinition") {
		crds = append(crds, o.GetName())
	}
	require.ElementsMatch(t, []string{"runs." + names.APIGroup, "pipelines." + names.APIGroup, "queues." + names.APIGroup, "schedules." + names.APIGroup, "notifiers." + names.APIGroup,
		"projects." + names.APIGroup, "bundles." + names.APIGroup, "nodeclasses." + names.APIGroup,
		"rillregistries." + names.APIGroup, "rills." + names.APIGroup, "credentials." + names.APIGroup, "pricelists." + names.APIGroup}, crds)

	svcs := named(objs, "Service", coordinatorName)
	require.Len(t, svcs, 1)
	svc := convert[corev1.Service](t, svcs[0])
	var ports []int32
	for _, p := range svc.Spec.Ports {
		ports = append(ports, p.Port)
	}
	require.ElementsMatch(t, []int32{8044, 8045}, ports)

	require.Empty(t, of(objs, "Job"), "the bucket is made by MinIO's init container")
	require.Len(t, named(objs, "ConfigMap", "runnel-storage"), 1)
	require.Len(t, named(objs, "Secret", "runnel-storage"), 1)
}

// deploy/base/crd is an exact copy of the generated deploy/crd.
func TestCRDCopyUpToDate(t *testing.T) {
	read := func(dir string) map[string]string {
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		files := map[string]string{}
		for _, e := range entries {
			b, err := os.ReadFile(filepath.Join(dir, e.Name()))
			require.NoError(t, err)
			files[e.Name()] = string(b)
		}
		return files
	}
	require.Equal(t, read("crd"), read(filepath.Join("base", "crd")), "run `make manifests`")
}

// The coordinator waits up to --store-wait for its object store before it
// opens the shim port; the startup probe must outlast that wait plus one
// probe attempt, or the kubelet kills the container mid-wait.
func TestCoordinatorStartupOutlastsStoreWait(t *testing.T) {
	d := deployment(t, render(t, "base"), coordinatorName)
	require.Len(t, d.Spec.Template.Spec.Containers, 1)
	c := d.Spec.Template.Spec.Containers[0]
	var storeWait time.Duration
	for _, a := range c.Args {
		if v, ok := strings.CutPrefix(a, "--store-wait="); ok {
			var err error
			storeWait, err = time.ParseDuration(v)
			require.NoError(t, err)
		}
	}
	require.Positive(t, storeWait, "the Deployment states --store-wait, so the probe budget below can be checked")

	p := c.StartupProbe
	require.NotNil(t, p, "startup probe")
	require.NotNil(t, p.TCPSocket)
	require.Equal(t, "shim", p.TCPSocket.Port.String())
	budget := time.Duration(p.PeriodSeconds*p.FailureThreshold) * time.Second
	require.GreaterOrEqual(t, budget, storeWait+30*time.Second)
	require.NotNil(t, c.LivenessProbe)
	require.NotNil(t, c.ReadinessProbe)
}

func TestBaseRendersWithoutDevParts(t *testing.T) {
	objs := render(t, "base")
	require.Len(t, of(objs, "Deployment"), 4)
	require.Empty(t, of(objs, "Job"))
	require.Empty(t, of(objs, "Secret"), "base ships no credentials")
	require.Len(t, named(objs, "Namespace", names.SystemNamespace), 1)
}

// rule is one (API group, resource, verb) a role grants.
type rule struct{ group, resource, verb string }

func rules(t *testing.T, rs []rbacv1.PolicyRule) []rule {
	t.Helper()
	var out []rule
	for _, r := range rs {
		require.Empty(t, r.NonResourceURLs)
		for _, g := range r.APIGroups {
			for _, res := range r.Resources {
				for _, v := range r.Verbs {
					out = append(out, rule{g, res, v})
				}
			}
		}
	}
	return out
}

func grant(group string, resources, verbs []string) []rule {
	var out []rule
	for _, r := range resources {
		for _, v := range verbs {
			out = append(out, rule{group, r, v})
		}
	}
	return out
}

// roleOf returns the rules of the ClusterRole or Role name.
func roleOf(t *testing.T, objs []*unstructured.Unstructured, kind, name string) []rule {
	t.Helper()
	rs := named(objs, kind, name)
	require.Len(t, rs, 1, "%s %s", kind, name)
	if kind == "ClusterRole" {
		return rules(t, convert[rbacv1.ClusterRole](t, rs[0]).Rules)
	}
	return rules(t, convert[rbacv1.Role](t, rs[0]).Rules)
}

// bound returns "<kind>/<name>" of every role bound to service account sa.
func bound(t *testing.T, objs []*unstructured.Unstructured, sa string) []string {
	t.Helper()
	var out []string
	add := func(subjects []rbacv1.Subject, ref rbacv1.RoleRef) {
		for _, s := range subjects {
			if s.Kind == rbacv1.ServiceAccountKind && s.Name == sa && s.Namespace == names.SystemNamespace {
				out = append(out, ref.Kind+"/"+ref.Name)
			}
		}
	}
	for _, o := range of(objs, "ClusterRoleBinding") {
		b := convert[rbacv1.ClusterRoleBinding](t, o)
		add(b.Subjects, b.RoleRef)
	}
	for _, o := range of(objs, "RoleBinding") {
		b := convert[rbacv1.RoleBinding](t, o)
		require.Contains(t, []string{names.SystemNamespace, names.RegistriesNamespace, names.CredentialsNamespace}, b.Namespace, b.Name)
		add(b.Subjects, b.RoleRef)
	}
	return out
}

func TestRBAC(t *testing.T) {
	objs := render(t, "dev")
	group := names.APIGroup

	var operator []rule
	operator = append(operator, grant(group, []string{"runs", "pipelines", "queues"}, []string{"get", "list", "watch", "update", "patch"})...)
	operator = append(operator, grant(group, []string{"schedules", "notifiers"}, []string{"get", "list", "watch"})...)
	operator = append(operator, grant(group, []string{"runs/status", "pipelines/status", "queues/status", "schedules/status", "notifiers/status"}, []string{"get", "update", "patch"})...)
	operator = append(operator, grant(group, []string{"runs/finalizers", "queues/finalizers"}, []string{"update"})...)
	operator = append(operator, grant(group, []string{"nodeclasses", "rills", "rillregistries", "credentials"}, []string{"get", "list", "watch"})...)
	operator = append(operator, grant("", []string{"namespaces"}, []string{"get", "list", "watch"})...)
	// The cost meter: the machines and their prices.
	operator = append(operator, grant("", []string{"nodes"}, []string{"get", "list", "watch"})...)
	operator = append(operator, grant(group, []string{"pricelists"}, []string{"get", "list", "watch"})...)
	require.ElementsMatch(t, operator, roleOf(t, objs, "ClusterRole", operatorName))

	// In its own namespace: leader election, which emits Events on its
	// Lease, the certificate authority's Secrets and bundle ConfigMap, and
	// the pods, which the cost meter reads.
	system := grant("coordination.k8s.io", []string{"leases"}, []string{"get", "create", "update"})
	system = append(system, grant("", []string{"events"}, []string{"create", "patch"})...)
	system = append(system, grant("events.k8s.io", []string{"events"}, []string{"create", "patch"})...)
	system = append(system, grant("", []string{"secrets", "configmaps"}, []string{"get", "create", "update"})...)
	system = append(system, grant("", []string{"pods"}, []string{"get", "list", "watch"})...)
	systemRoles := named(objs, "Role", operatorName)
	require.Len(t, systemRoles, 1)
	require.Equal(t, names.SystemNamespace, systemRoles[0].GetNamespace())
	require.ElementsMatch(t, system, roleOf(t, objs, "Role", operatorName))
	require.ElementsMatch(t, []string{"ClusterRole/" + operatorName, "Role/" + operatorName, "Role/" + operatorRegistriesRole},
		bound(t, objs, operatorName), "the pull-secret reader is bound per project, never here")

	// In runnel-registries: get of the registries' pull secrets, to copy
	// them; no list, no write.
	regRoles := named(objs, "Role", operatorRegistriesRole)
	require.Len(t, regRoles, 1)
	require.Equal(t, names.RegistriesNamespace, regRoles[0].GetNamespace())
	require.ElementsMatch(t, grant("", []string{"secrets"}, []string{"get"}), roleOf(t, objs, "Role", operatorRegistriesRole))

	// The broker: Credentials got and their status written; Runs, pods and
	// namespaces got cluster-wide (a pod's Run and node); TokenReviews of
	// the pods' projected tokens. It reads without a cache, one object at a
	// time: no list, no watch. In runnel-credentials: get of the
	// credentials' Secrets; no list, no write.
	var broker []rule
	broker = append(broker, grant(group, []string{"credentials", "runs"}, []string{"get"})...)
	broker = append(broker, grant(group, []string{"credentials/status"}, []string{"update"})...)
	broker = append(broker, grant("", []string{"pods", "namespaces"}, []string{"get"})...)
	broker = append(broker, grant("authentication.k8s.io", []string{"tokenreviews"}, []string{"create"})...)
	require.ElementsMatch(t, broker, roleOf(t, objs, "ClusterRole", names.BrokerName))
	brokerRoles := named(objs, "Role", brokerCredentialsRole)
	require.Len(t, brokerRoles, 1)
	require.Equal(t, names.CredentialsNamespace, brokerRoles[0].GetNamespace())
	require.ElementsMatch(t, grant("", []string{"secrets"}, []string{"get"}), roleOf(t, objs, "Role", brokerCredentialsRole))
	require.ElementsMatch(t, []string{"ClusterRole/" + names.BrokerName, "Role/" + brokerCredentialsRole}, bound(t, objs, names.BrokerName))
	brokerSAs := named(objs, "ServiceAccount", names.BrokerName)
	require.Len(t, brokerSAs, 1)
	require.Equal(t, names.SystemNamespace, brokerSAs[0].GetNamespace())

	var coordinator []rule
	coordinator = append(coordinator, grant(group, []string{"runs", "queues"}, []string{"get", "list", "watch"})...)
	coordinator = append(coordinator, grant("authentication.k8s.io", []string{"tokenreviews"}, []string{"create"})...)
	coordinator = append(coordinator, grant("authorization.k8s.io", []string{"subjectaccessreviews"}, []string{"create"})...)
	coordinator = append(coordinator, grant("", []string{"namespaces"}, []string{"get"})...)
	require.ElementsMatch(t, coordinator, roleOf(t, objs, "ClusterRole", coordinatorName))
	for _, r := range roleOf(t, objs, "ClusterRole", coordinatorName) {
		require.NotContains(t, []string{"pods", "leases"}, r.resource, "cluster-wide %+v", r)
	}
	// Its membership Lease in its own namespace; no watch.
	coordinatorRoles := named(objs, "Role", coordinatorName)
	require.Len(t, coordinatorRoles, 1)
	require.Equal(t, names.SystemNamespace, coordinatorRoles[0].GetNamespace())
	require.ElementsMatch(t, grant("coordination.k8s.io", []string{"leases"}, []string{"get", "list", "create", "update", "delete"}),
		roleOf(t, objs, "Role", coordinatorName))
	require.ElementsMatch(t, []string{"ClusterRole/" + coordinatorName, "Role/" + coordinatorName}, bound(t, objs, coordinatorName))

	require.ElementsMatch(t, grant("", []string{"secrets"}, []string{"get"}), roleOf(t, objs, "ClusterRole", pullSecretRole))
	// The writer creates and updates the operator's runnel-pull-* copies of
	// registry pull secrets (held to them by OperatorPullSecretsPolicy);
	// no get, delete or list.
	require.ElementsMatch(t, grant("", []string{"secrets"}, []string{"create", "update"}),
		roleOf(t, objs, "ClusterRole", names.PullSecretWriterRole))

	// No role but the pull-secret reader, the console's secrets role (both
	// bound per environment namespace only) and the operator's and the
	// console's Roles in their own namespace mentions secrets; none has
	// wildcards.
	for _, kind := range []string{"ClusterRole", "Role"} {
		for _, o := range of(objs, kind) {
			secretsAllowed := o.GetName() == pullSecretRole || o.GetName() == names.PullSecretWriterRole ||
				o.GetName() == names.ConsoleSecretsRole ||
				(kind == "Role" && (o.GetName() == operatorName || o.GetName() == names.ConsoleName ||
					o.GetName() == operatorRegistriesRole || o.GetName() == consoleRegistriesRole ||
					o.GetName() == brokerCredentialsRole || o.GetName() == consoleCredentialsRole))
			for _, r := range roleOf(t, objs, kind, o.GetName()) {
				if !secretsAllowed {
					require.NotEqual(t, "secrets", r.resource, "%s %s", kind, o.GetName())
				}
				require.NotContains(t, []string{r.group, r.resource, r.verb}, "*", "%s %s", kind, o.GetName())
			}
		}
	}
}

// The read API's ClusterRole grants reading streams of runs and nothing
// else, and Runnel binds it to nobody: a project grants it to whom it chooses.
func TestStreamReaderRole(t *testing.T) {
	for _, dir := range []string{"base", "dev", "project"} {
		objs := render(t, dir)
		if dir != "project" {
			require.ElementsMatch(t, grant(names.APIGroup, []string{names.RunResource + "/" + names.StreamsSubresource}, []string{"get"}),
				roleOf(t, objs, "ClusterRole", names.StreamReaderRole))
		}
		for _, o := range of(objs, "ClusterRoleBinding") {
			require.NotEqual(t, names.StreamReaderRole, convert[rbacv1.ClusterRoleBinding](t, o).RoleRef.Name, "%s: %s", dir, o.GetName())
		}
		for _, o := range of(objs, "RoleBinding") {
			require.NotEqual(t, names.StreamReaderRole, convert[rbacv1.RoleBinding](t, o).RoleRef.Name, "%s: %s", dir, o.GetName())
		}
	}
}

// The queue API's ClusterRoles grant the subresource queues/items and
// nothing else: the pusher create and get, the admin also update
// (requeue) and delete (drop). Runnel binds them to nobody.
func TestQueueRoles(t *testing.T) {
	items := []string{names.QueueResource + "/" + names.QueueItemsSubresource}
	for _, dir := range []string{"base", "dev", "project"} {
		objs := render(t, dir)
		if dir != "project" {
			require.ElementsMatch(t, grant(names.APIGroup, items, []string{"create", "get"}),
				roleOf(t, objs, "ClusterRole", names.QueuePusherRole))
			require.ElementsMatch(t, grant(names.APIGroup, items, []string{"create", "get", "update", "delete"}),
				roleOf(t, objs, "ClusterRole", names.QueueAdminRole))
		}
		for _, role := range []string{names.QueuePusherRole, names.QueueAdminRole} {
			for _, o := range of(objs, "ClusterRoleBinding") {
				require.NotEqual(t, role, convert[rbacv1.ClusterRoleBinding](t, o).RoleRef.Name, "%s: %s", dir, o.GetName())
			}
			for _, o := range of(objs, "RoleBinding") {
				require.NotEqual(t, role, convert[rbacv1.RoleBinding](t, o).RoleRef.Name, "%s: %s", dir, o.GetName())
			}
		}
	}
}

// In the system namespace the operator reaches only its own Secrets,
// ConfigMap and leader-election Lease: every rule on secrets, configmaps or
// leases but create names them, and none lists or watches. runnel-storage
// holds the object-store credentials, which only the coordinator may
// read; the coordinators' membership Leases are theirs alone.
func TestOperatorSystemRoleIsNamed(t *testing.T) {
	rs := named(render(t, "base"), "Role", operatorName)
	require.Len(t, rs, 1)
	role := convert[rbacv1.Role](t, rs[0])
	require.Equal(t, names.SystemNamespace, role.Namespace)
	allowed := map[string][]string{
		"secrets":    {names.CASecret, names.CoordinatorTLSSecret, names.BrokerTLSSecret},
		"configmaps": {names.CABundleConfigMap},
		"leases":     {names.OperatorLeaderLease},
	}
	got := map[string][]string{}
	for _, r := range role.Rules {
		for _, res := range r.Resources {
			if _, ok := allowed[res]; !ok {
				continue
			}
			require.NotContains(t, r.Verbs, "list", "%+v", r)
			require.NotContains(t, r.Verbs, "watch", "%+v", r)
			require.NotContains(t, r.Verbs, "*", "%+v", r)
			if slices.Equal(r.Verbs, []string{"create"}) {
				continue
			}
			require.NotEmpty(t, r.ResourceNames, "%s: %v without names", res, r.Verbs)
			got[res] = append(got[res], r.ResourceNames...)
		}
	}
	for res, want := range allowed {
		require.ElementsMatch(t, want, got[res], res)
	}
}

// The coordinator serves TLS with the Secret the operator writes; the
// operator reaches its API over https.
func TestCoordinatorTLS(t *testing.T) {
	objs := render(t, "base")
	d := deployment(t, objs, coordinatorName)
	spec := d.Spec.Template.Spec
	require.Len(t, spec.Containers, 1)
	c := spec.Containers[0]
	require.Contains(t, c.Args, "--tls-dir="+names.CoordinatorTLSDir)
	var mount *corev1.VolumeMount
	for i, m := range c.VolumeMounts {
		if m.MountPath == names.CoordinatorTLSDir {
			mount = &c.VolumeMounts[i]
		}
	}
	require.NotNil(t, mount, "TLS Secret mount")
	require.True(t, mount.ReadOnly)
	require.Empty(t, mount.SubPath, "a subPath mount would not see a renewed certificate")
	var vol *corev1.Volume
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == mount.Name {
			vol = &spec.Volumes[i]
		}
	}
	require.NotNil(t, vol)
	require.NotNil(t, vol.Secret)
	require.Equal(t, names.CoordinatorTLSSecret, vol.Secret.SecretName)
	require.True(t, vol.Secret.Optional == nil || !*vol.Secret.Optional, "the pod waits for the operator's Secret")
	require.NotNil(t, c.ReadinessProbe)
	require.NotNil(t, c.ReadinessProbe.HTTPGet)
	require.Equal(t, corev1.URISchemeHTTPS, c.ReadinessProbe.HTTPGet.Scheme)

	op := deployment(t, objs, operatorName).Spec.Template.Spec.Containers[0]
	require.Contains(t, op.Args, "--coordinator-url=https://"+names.CoordinatorServerName+":8045")

	for _, dir := range []string{"base", "dev", filepath.Join("..", "test", "kind", "overlay")} {
		for _, o := range of(render(t, dir), "Deployment") {
			for _, c := range convert[appsv1.Deployment](t, o).Spec.Template.Spec.Containers {
				require.NotContains(t, c.Args, "--plaintext", "%s: %s", dir, o.GetName())
				require.NotContains(t, c.Args, "--tls=false", "%s: %s", dir, o.GetName())
			}
		}
	}
}

// The operator's ClusterRole grants nothing on pods, ConfigMaps, Secrets or
// Events: those come per environment namespace, from the environment
// ClusterRoles bound there.
func TestOperatorClusterRoleIsNarrow(t *testing.T) {
	for _, r := range roleOf(t, render(t, "base"), "ClusterRole", operatorName) {
		require.NotContains(t, []string{"pods", "configmaps", "secrets", "events"}, r.resource, "%+v", r)
	}
}

// environmentOperatorRules and environmentCoordinatorRules are what the
// operator and the coordinator may do in an environment namespace: the
// operator node pods, the run ConfigMaps, Events (emitting them, and listing
// core ones for what the autoscaler said of a waiting pod), and creating and
// deleting Runs; the coordinator reading pods.
func environmentOperatorRules() []rule {
	operator := grant("", []string{"pods"}, []string{"get", "list", "watch", "create", "delete"})
	operator = append(operator, grant("", []string{"configmaps"}, []string{"get", "create", "update", "delete"})...)
	operator = append(operator, grant("", []string{"events"}, []string{"create", "patch", "list"})...)
	operator = append(operator, grant("events.k8s.io", []string{"events"}, []string{"create", "patch"})...)
	return append(operator, grant(names.APIGroup, []string{"runs"}, []string{"create", "delete"})...)
}

func environmentCoordinatorRules() []rule {
	return grant("", []string{"pods"}, []string{"get"})
}

// deploy/base ships the enrolment rules as ClusterRoles, bound to nobody:
// a RoleBinding in an environment namespace grants them there.
func TestEnvironmentClusterRoles(t *testing.T) {
	for _, dir := range []string{"base", "dev"} {
		objs := render(t, dir)
		require.ElementsMatch(t, environmentOperatorRules(), roleOf(t, objs, "ClusterRole", names.EnvironmentOperatorRole), dir)
		require.ElementsMatch(t, environmentCoordinatorRules(), roleOf(t, objs, "ClusterRole", names.EnvironmentCoordinatorRole), dir)
		for _, role := range []string{names.EnvironmentOperatorRole, names.EnvironmentCoordinatorRole} {
			for _, r := range roleOf(t, objs, "ClusterRole", role) {
				require.NotEqual(t, "secrets", r.resource, role)
				require.NotContains(t, []string{r.group, r.resource, r.verb}, "*", role)
			}
			for _, o := range of(objs, "ClusterRoleBinding") {
				require.NotEqual(t, role, convert[rbacv1.ClusterRoleBinding](t, o).RoleRef.Name, "%s: %s", dir, o.GetName())
			}
			for _, o := range of(objs, "RoleBinding") {
				require.NotEqual(t, role, convert[rbacv1.RoleBinding](t, o).RoleRef.Name, "%s: %s", dir, o.GetName())
			}
		}
	}
}

// deploy/project is applied with `kubectl apply -n <ns> -k deploy/project`
// for manual enrolment: two RoleBindings, without a namespace of their own,
// that grant the operator and the coordinator the environment ClusterRoles.
func TestProjectKustomizationBindsClusterRoles(t *testing.T) {
	objs := render(t, "project")
	require.Len(t, objs, 2)
	require.Len(t, of(objs, "RoleBinding"), 2)
	for _, o := range objs {
		require.Empty(t, o.GetNamespace(), "%s %s", o.GetKind(), o.GetName())
	}
	for sa, role := range map[string]string{operatorName: names.EnvironmentOperatorRole, coordinatorName: names.EnvironmentCoordinatorRole} {
		bs := named(objs, "RoleBinding", sa)
		require.Len(t, bs, 1, "RoleBinding %s", sa)
		b := convert[rbacv1.RoleBinding](t, bs[0])
		require.Equal(t, rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role}, b.RoleRef)
		require.Equal(t, []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: sa, Namespace: names.SystemNamespace}}, b.Subjects)
	}
}

// images returns every image a pod template refers to, including the
// operator's --shim-image and the console's --applier-image arguments.
func images(t *testing.T, objs []*unstructured.Unstructured) []string {
	t.Helper()
	var out []string
	add := func(spec corev1.PodSpec) {
		for _, c := range slices.Concat(spec.InitContainers, spec.Containers) {
			out = append(out, c.Image)
			for _, a := range c.Args {
				if v, ok := strings.CutPrefix(a, "--shim-image="); ok {
					out = append(out, v)
				}
				if v, ok := strings.CutPrefix(a, "--applier-image="); ok {
					out = append(out, v)
				}
			}
		}
	}
	for _, o := range of(objs, "Deployment") {
		add(convert[appsv1.Deployment](t, o).Spec.Template.Spec)
	}
	for _, o := range of(objs, "Job") {
		var j struct {
			Spec struct {
				Template corev1.PodTemplateSpec `json:"template"`
			} `json:"spec"`
		}
		require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(o.Object, &j))
		add(j.Spec.Template.Spec)
	}
	return out
}

func TestImages(t *testing.T) {
	refs := images(t, render(t, "dev"))
	var ours []string
	for _, ref := range refs {
		if strings.HasPrefix(ref, names.Product+"-") {
			ours = append(ours, ref)
			require.True(t, strings.HasSuffix(ref, ":dev"), ref)
			continue
		}
		// Third-party images name a fixed release: a digest, or a tag
		// other than latest.
		if _, digest, ok := strings.Cut(ref, "@sha256:"); ok {
			require.Len(t, digest, 64, ref)
			continue
		}
		_, tag, ok := strings.Cut(ref[strings.LastIndex(ref, "/")+1:], ":")
		require.True(t, ok && tag != "" && tag != "latest", ref)
	}
	require.ElementsMatch(t, []string{"runnel-operator:dev", "runnel-coordinator:dev", "runnel-shim:dev",
		"runnel-console:dev", "runnel-applier:dev", "runnel-broker:dev", "runnel-query:dev"}, ours)
}

// The dev MinIO is Chainguard's build pinned by digest (MinIO publishes no
// images of its own any more); the bucket is a directory made by an init
// container that runs as the user MinIO runs as, so MinIO can write to it.
func TestDevStorageImages(t *testing.T) {
	objs := render(t, "dev")
	spec := deployment(t, objs, "minio").Spec.Template.Spec
	require.Len(t, spec.Containers, 1)
	require.Equal(t,
		"cgr.dev/chainguard/minio@sha256:1ec745a06a986762f89e68e855fc189f403941eff8c0a5f94767e92c8e39d3f5",
		spec.Containers[0].Image)

	require.Len(t, spec.InitContainers, 1)
	bucket := spec.InitContainers[0]
	require.Equal(t, "busybox:1.36", bucket.Image)
	require.Equal(t, []string{"sh", "-c", `mkdir -p "/data/$S3_BUCKET"`}, bucket.Command)
	require.Len(t, bucket.Env, 1)
	require.Equal(t, "S3_BUCKET", bucket.Env[0].Name)
	ref := bucket.Env[0].ValueFrom.ConfigMapKeyRef
	require.Equal(t, "runnel-storage", ref.Name)
	require.Equal(t, "bucket", ref.Key)
	require.Equal(t, spec.Containers[0].VolumeMounts, bucket.VolumeMounts)

	require.NotNil(t, spec.SecurityContext)
	require.Equal(t, int64(65532), *spec.SecurityContext.RunAsUser)
	require.Equal(t, int64(65532), *spec.SecurityContext.FSGroup)
	require.Empty(t, of(objs, "Job"))
}

// The operator presents a projected token of the coordinator's audience at
// the path its --coordinator-token-file defaults to.
func TestOperatorToken(t *testing.T) {
	d := deployment(t, render(t, "base"), operatorName)
	spec := d.Spec.Template.Spec
	require.Equal(t, operatorName, spec.ServiceAccountName)
	require.Len(t, spec.Containers, 1)
	var mount *corev1.VolumeMount
	for i, m := range spec.Containers[0].VolumeMounts {
		if m.MountPath == "/var/run/secrets/"+names.Product {
			mount = &spec.Containers[0].VolumeMounts[i]
		}
	}
	require.NotNil(t, mount, "token mount")
	var vol *corev1.Volume
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == mount.Name {
			vol = &spec.Volumes[i]
		}
	}
	require.NotNil(t, vol)
	require.NotNil(t, vol.Projected)
	require.Len(t, vol.Projected.Sources, 1)
	tok := vol.Projected.Sources[0].ServiceAccountToken
	require.NotNil(t, tok)
	require.Equal(t, names.TokenAudience, tok.Audience)
	require.Equal(t, "token", tok.Path)
}

// dockerTargets maps each stage name of the Dockerfile to its lines.
func dockerTargets(t *testing.T) map[string][]string {
	t.Helper()
	f, err := os.Open(filepath.Join("..", "Dockerfile"))
	require.NoError(t, err)
	defer func() { _ = f.Close() }()
	targets := map[string][]string{}
	cur := ""
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if fields := strings.Fields(line); len(fields) >= 4 && strings.EqualFold(fields[0], "FROM") && strings.EqualFold(fields[len(fields)-2], "AS") {
			cur = fields[len(fields)-1]
		}
		targets[cur] = append(targets[cur], line)
	}
	require.NoError(t, sc.Err())
	return targets
}

func TestDockerfile(t *testing.T) {
	targets := dockerTargets(t)
	for _, name := range []string{"build", "coordinator", "operator", "applier", "console", "shim", "cli", "testprogs", "broker"} {
		require.Contains(t, targets, name)
	}
	build := strings.Join(targets["build"], "\n")
	require.Contains(t, build, "CGO_ENABLED=0")
	require.Contains(t, build, "GOOS=linux")
	require.Contains(t, build, "GOARCH=$TARGETARCH")

	// The init container runs with runAsNonRoot, which needs a numeric
	// user, and installs the binary from names.ShimBinary.
	shim := targets["shim"]
	require.Contains(t, shim, "USER 65532:65532")
	require.Contains(t, shim, "COPY --from=build /out/"+names.Product+"-shim "+names.ShimBinary)
	for _, name := range []string{"coordinator", "operator", "applier", "console", "cli", "broker"} {
		require.Contains(t, targets[name], "USER 65532:65532", name)
	}
	broker := targets["broker"]
	require.Contains(t, broker, "FROM gcr.io/distroless/static:nonroot AS broker")
	require.Contains(t, broker, "COPY --from=build /out/"+names.BrokerName+" /"+names.BrokerName)
	require.Contains(t, broker, `ENTRYPOINT ["/`+names.BrokerName+`"]`)
	// The fake minters (build tag brokerfake) are in the target
	// broker-fake only, for the compatibility matrix on kind: never in the
	// shared build stage nor the broker image.
	require.NotContains(t, build, "brokerfake")
	require.NotContains(t, strings.Join(broker, "\n"), "fake")
	require.Contains(t, strings.Join(targets["build-fake"], "\n"), "-tags brokerfake")
	require.Contains(t, targets["broker-fake"], "COPY --from=build-fake /out/"+names.BrokerName+"-fake /"+names.BrokerName)
	applier := targets["applier"]
	require.Contains(t, applier, "FROM gcr.io/distroless/static:nonroot AS applier")
	require.Contains(t, applier, "COPY --from=build /out/"+names.ApplierName+" /"+names.ApplierName)
	require.Contains(t, applier, `ENTRYPOINT ["/`+names.ApplierName+`"]`)
	console := targets["console"]
	require.Contains(t, console, "FROM gcr.io/distroless/static:nonroot AS console")
	require.Contains(t, console, "COPY --from=build /out/"+names.ConsoleName+" /"+names.ConsoleName)
	require.Contains(t, console, `ENTRYPOINT ["/`+names.ConsoleName+`"]`)
	cli := targets["cli"]
	require.Contains(t, cli, "FROM gcr.io/distroless/static:nonroot AS cli")
	// Not under names.MountDir, where a node pod's shared volume is
	// mounted: the image runs as a pipeline node.
	cliBinary := "/usr/local/bin/" + names.Product
	require.False(t, strings.HasPrefix(cliBinary+"/", names.MountDir+"/"), cliBinary)
	require.NotEqual(t, names.MountDir, cliBinary)
	require.Contains(t, cli, "COPY --from=build /out/"+names.Product+" "+cliBinary)
	require.Contains(t, cli, `ENTRYPOINT ["`+cliBinary+`"]`)
}

// The coordinator's writes in its namespace are confined to membership
// Leases by an admission policy, in the base and in every overlay.
func TestCoordinatorLeasePolicy(t *testing.T) {
	user := "system:serviceaccount:" + names.SystemNamespace + ":" + coordinatorName
	for _, dir := range []string{"base", "dev", filepath.Join("..", "test", "kind", "overlay")} {
		objs := render(t, dir)
		ps := named(objs, "ValidatingAdmissionPolicy", names.CoordinatorLeasePolicy)
		require.Len(t, ps, 1, dir)
		p := convert[admissionregistrationv1.ValidatingAdmissionPolicy](t, ps[0])
		require.Equal(t, ptr.To(admissionregistrationv1.Fail), p.Spec.FailurePolicy, dir)
		mc := p.Spec.MatchConstraints
		require.NotNil(t, mc, dir)
		require.Equal(t, map[string]string{"kubernetes.io/metadata.name": names.SystemNamespace}, mc.NamespaceSelector.MatchLabels, dir)
		require.Len(t, mc.ResourceRules, 1, dir)
		rule := mc.ResourceRules[0]
		require.Equal(t, []string{"coordination.k8s.io"}, rule.APIGroups, dir)
		require.Equal(t, []string{"v1"}, rule.APIVersions, dir)
		require.Equal(t, []string{"leases"}, rule.Resources, dir)
		require.ElementsMatch(t, []admissionregistrationv1.OperationType{
			admissionregistrationv1.Create, admissionregistrationv1.Update, admissionregistrationv1.Delete}, rule.Operations, dir)
		require.Len(t, p.Spec.MatchConditions, 1, dir)
		require.Equal(t, "request.userInfo.username == '"+user+"'", p.Spec.MatchConditions[0].Expression, dir)
		require.Len(t, p.Spec.Validations, 2, dir)
		for i, v := range p.Spec.Validations {
			obj := []string{"object", "oldObject"}[i]
			require.Contains(t, v.Expression, "'"+names.LabelMember+"' in "+obj+".metadata.labels", dir)
			require.Contains(t, v.Expression, obj+".metadata.labels['"+names.LabelMember+"'] == 'true'", dir)
			require.Contains(t, v.Expression, obj+".metadata.name.startsWith('"+names.CoordinatorPodPrefix+"')", dir)
		}
		require.Contains(t, p.Spec.Validations[0].Expression, "request.operation == 'DELETE'", "the new object on CREATE and UPDATE")
		require.Contains(t, p.Spec.Validations[1].Expression, "request.operation == 'CREATE'", "the old object on UPDATE and DELETE")

		bs := named(objs, "ValidatingAdmissionPolicyBinding", names.CoordinatorLeasePolicy)
		require.Len(t, bs, 1, dir)
		b := convert[admissionregistrationv1.ValidatingAdmissionPolicyBinding](t, bs[0])
		require.Equal(t, names.CoordinatorLeasePolicy, b.Spec.PolicyName, dir)
		require.Equal(t, []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}, b.Spec.ValidationActions, dir)
	}
}

// containerPort returns the port number of the container port named name
// in the pod template of Deployment deploy.
func containerPort(t *testing.T, objs []*unstructured.Unstructured, deploy, name string) int32 {
	t.Helper()
	for _, c := range deployment(t, objs, deploy).Spec.Template.Spec.Containers {
		for _, p := range c.Ports {
			if p.Name == name {
				return p.ContainerPort
			}
		}
	}
	require.Failf(t, "no container port", "%s: %s", deploy, name)
	return 0
}

// In runnel-system every pod is denied ingress but what the policies allow:
// project namespaces and the operator may reach the coordinator, namespaces
// labelled for scraping may reach the metrics ports of the coordinator and
// the operator, and in deploy/dev the coordinator may reach MinIO. Nothing
// else may reach the operator. Egress is not restricted. Ports are numbers,
// so that renaming a container port cannot open or close anything.
func TestNetworkPolicies(t *testing.T) {
	app := "app.kubernetes.io/name"
	tcp := ptr.To(corev1.ProtocolTCP)
	port := func(n int32) networkingv1.NetworkPolicyPort {
		return networkingv1.NetworkPolicyPort{Protocol: tcp, Port: ptr.To(intstr.FromInt32(n))}
	}
	pods := func(name string) *metav1.LabelSelector {
		return &metav1.LabelSelector{MatchLabels: map[string]string{app: name}}
	}
	ingressOnly := []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}

	for _, dir := range []string{"base", "dev", filepath.Join("..", "test", "kind", "overlay")} {
		objs := render(t, dir)
		policies := map[string]*networkingv1.NetworkPolicy{}
		for _, o := range of(objs, "NetworkPolicy") {
			p := convert[networkingv1.NetworkPolicy](t, o)
			require.Equal(t, names.SystemNamespace, p.Namespace, "%s: %s", dir, p.Name)
			require.NotContains(t, policies, p.Name, dir)
			policies[p.Name] = p
		}
		want := []string{names.DefaultDenyIngressPolicy, names.CoordinatorNetworkPolicy, names.OperatorNetworkPolicy, names.BrokerNetworkPolicy}
		if dir != "base" {
			want = append(want, names.DevStoreNetworkPolicy)
		}
		require.ElementsMatch(t, want, slices.Collect(maps.Keys(policies)), dir)

		deny := policies[names.DefaultDenyIngressPolicy]
		require.Equal(t, metav1.LabelSelector{}, deny.Spec.PodSelector, "%s: every pod", dir)
		require.Equal(t, ingressOnly, deny.Spec.PolicyTypes, "%s: egress stays open", dir)
		require.Empty(t, deny.Spec.Ingress, dir)
		require.Empty(t, deny.Spec.Egress, dir)

		// The policies state the ports by number; these are the numbers the
		// coordinator listens on.
		require.Equal(t, int32(8044), containerPort(t, objs, coordinatorName, "shim"), dir)
		require.Equal(t, int32(8045), containerPort(t, objs, coordinatorName, "api"), dir)
		require.Equal(t, int32(8046), containerPort(t, objs, coordinatorName, "metrics"), dir)
		require.Equal(t, int32(8080), containerPort(t, objs, operatorName, "metrics"), dir)
		scrapers := []networkingv1.NetworkPolicyPeer{{
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{names.LabelScrape: names.ScrapeEnabled}},
		}}
		coord := policies[names.CoordinatorNetworkPolicy]
		require.Equal(t, *pods(coordinatorName), coord.Spec.PodSelector, dir)
		require.Equal(t, ingressOnly, coord.Spec.PolicyTypes, dir)
		require.Empty(t, coord.Spec.Egress, dir)
		require.Equal(t, []networkingv1.NetworkPolicyIngressRule{
			{
				// Every pod of every project namespace: shims on 8044, and
				// 8045 for the read API.
				Ports: []networkingv1.NetworkPolicyPort{port(8044), port(8045)},
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{names.LabelEnvironment: names.EnvironmentEnabled}},
				}},
			},
			{
				// The operator, in the policy's own namespace, on the API.
				Ports: []networkingv1.NetworkPolicyPort{port(8045)},
				From:  []networkingv1.NetworkPolicyPeer{{PodSelector: pods(operatorName)}},
			},
			{
				// The console, in the same namespace, on the API (stream
				// samples and queue pushes).
				Ports: []networkingv1.NetworkPolicyPort{port(8045)},
				From:  []networkingv1.NetworkPolicyPeer{{PodSelector: pods(names.ConsoleName)}},
			},
			{
				// The broker, in the same namespace, on the API (mint
				// audits for the run history).
				Ports: []networkingv1.NetworkPolicyPort{port(8045)},
				From:  []networkingv1.NetworkPolicyPeer{{PodSelector: pods(names.BrokerName)}},
			},
			{
				// Scrapers, on the metrics port only.
				Ports: []networkingv1.NetworkPolicyPort{port(8046)},
				From:  scrapers,
			},
		}, coord.Spec.Ingress, dir)

		opPolicy := policies[names.OperatorNetworkPolicy]
		require.Equal(t, *pods(operatorName), opPolicy.Spec.PodSelector, dir)
		require.Equal(t, ingressOnly, opPolicy.Spec.PolicyTypes, dir)
		require.Empty(t, opPolicy.Spec.Egress, dir)
		require.Equal(t, []networkingv1.NetworkPolicyIngressRule{{
			Ports: []networkingv1.NetworkPolicyPort{port(8080)},
			From:  scrapers,
		}}, opPolicy.Spec.Ingress, dir)

		// The broker: every pod of an environment namespace on the mint
		// port only; scrapers on its metrics port only.
		require.Equal(t, int32(names.BrokerPort), containerPort(t, objs, names.BrokerName, "mint"), dir)
		require.Equal(t, int32(names.BrokerMetricsPort), containerPort(t, objs, names.BrokerName, "metrics"), dir)
		brokerPolicy := policies[names.BrokerNetworkPolicy]
		require.Equal(t, *pods(names.BrokerName), brokerPolicy.Spec.PodSelector, dir)
		require.Equal(t, ingressOnly, brokerPolicy.Spec.PolicyTypes, dir)
		require.Empty(t, brokerPolicy.Spec.Egress, dir)
		require.Equal(t, []networkingv1.NetworkPolicyIngressRule{
			{
				Ports: []networkingv1.NetworkPolicyPort{port(names.BrokerPort)},
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{names.LabelEnvironment: names.EnvironmentEnabled}},
				}},
			},
			{
				Ports: []networkingv1.NetworkPolicyPort{port(names.BrokerMetricsPort)},
				From:  scrapers,
			},
		}, brokerPolicy.Spec.Ingress, dir)
		// No other policy selects the broker's pods with any ingress.
		br := labels.Set(deployment(t, objs, names.BrokerName).Spec.Template.Labels)
		for _, p := range policies {
			sel, err := metav1.LabelSelectorAsSelector(&p.Spec.PodSelector)
			require.NoError(t, err)
			if sel.Matches(br) && p.Name != names.BrokerNetworkPolicy {
				require.Empty(t, p.Spec.Ingress, "%s: %s allows ingress to the broker", dir, p.Name)
			}
		}

		if dir != "base" {
			require.Equal(t, int32(9000), containerPort(t, objs, "minio", "s3"), dir)
			store := policies[names.DevStoreNetworkPolicy]
			require.Equal(t, *pods("minio"), store.Spec.PodSelector, dir)
			require.Equal(t, ingressOnly, store.Spec.PolicyTypes, dir)
			require.Empty(t, store.Spec.Egress, dir)
			require.Equal(t, []networkingv1.NetworkPolicyIngressRule{{
				Ports: []networkingv1.NetworkPolicyPort{port(9000)},
				From:  []networkingv1.NetworkPolicyPeer{{PodSelector: pods(coordinatorName)}},
			}}, store.Spec.Ingress, dir)
		}

		// No policy but its own that selects the operator's pods allows any
		// ingress; its own admits scrapers to the metrics port only.
		op := labels.Set(deployment(t, objs, operatorName).Spec.Template.Labels)
		for _, p := range policies {
			sel, err := metav1.LabelSelectorAsSelector(&p.Spec.PodSelector)
			require.NoError(t, err)
			if sel.Matches(op) && p.Name != names.OperatorNetworkPolicy {
				require.Empty(t, p.Spec.Ingress, "%s: %s allows ingress to the operator", dir, p.Name)
			}
		}
	}
}

// Both pod templates are annotated for Prometheus' usual pod discovery,
// pointing at their metrics port; the coordinator states its metrics
// address, which matches that port.
func TestMetricsScrapeAnnotations(t *testing.T) {
	objs := render(t, "base")
	for _, name := range []string{coordinatorName, operatorName, names.BrokerName} {
		d := deployment(t, objs, name)
		port := containerPort(t, objs, name, "metrics")
		ann := d.Spec.Template.Annotations
		require.Equal(t, "true", ann["prometheus.io/scrape"], name)
		require.Equal(t, strconv.Itoa(int(port)), ann["prometheus.io/port"], name)
		require.Equal(t, names.MetricsPath, ann["prometheus.io/path"], name)
	}
	c := deployment(t, objs, coordinatorName).Spec.Template.Spec.Containers[0]
	require.Contains(t, c.Args, "--metrics-listen=:8046")
	svc := convert[corev1.Service](t, named(objs, "Service", coordinatorName)[0])
	for _, p := range svc.Spec.Ports {
		require.NotEqual(t, int32(8046), p.Port, "the metrics port is scraped per pod, not through the Service")
	}
}

// deploy/gcs is an optional component: in an overlay over the base it runs
// the coordinator on a GCS bucket, named by the ConfigMap runnel-storage,
// with neither the S3 flags nor the S3 credentials.
func TestGCSComponent(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("gcs", "kustomization.yaml"))
	require.NoError(t, err)
	require.Contains(t, string(b), "kind: Component")

	// kustomize refuses absolute paths, so the overlay names the
	// directories relative to itself, symlinks resolved (on macOS the
	// temporary directory is under the symlink /var).
	overlay, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	rel := func(dir string) string {
		p, err := filepath.Abs(dir)
		require.NoError(t, err)
		p, err = filepath.EvalSymlinks(p)
		require.NoError(t, err)
		r, err := filepath.Rel(overlay, p)
		require.NoError(t, err)
		return filepath.ToSlash(r)
	}
	require.NoError(t, os.WriteFile(filepath.Join(overlay, "kustomization.yaml"), []byte(
		"apiVersion: kustomize.config.k8s.io/v1beta1\n"+
			"kind: Kustomization\n"+
			"resources:\n  - "+rel("base")+"\n"+
			"components:\n  - "+rel("gcs")+"\n"), 0o644))

	objs := render(t, overlay)
	base := deployment(t, render(t, "base"), coordinatorName)
	d := deployment(t, objs, coordinatorName)
	require.Len(t, d.Spec.Template.Spec.Containers, 1)
	c := d.Spec.Template.Spec.Containers[0]
	require.Equal(t, "coordinator", c.Name)

	require.Contains(t, c.Args, "--gcs-bucket=$(GCS_BUCKET)")
	var kept []string
	for _, a := range c.Args {
		require.False(t, strings.HasPrefix(a, "--s3-"), a)
		if a != "--gcs-bucket=$(GCS_BUCKET)" {
			kept = append(kept, a)
		}
	}
	var baseKept []string
	for _, a := range base.Spec.Template.Spec.Containers[0].Args {
		if !strings.HasPrefix(a, "--s3-") {
			baseKept = append(baseKept, a)
		}
	}
	require.Equal(t, baseKept, kept, "every other argument is kept, in order")

	env := map[string]corev1.EnvVar{}
	for _, e := range c.Env {
		env[e.Name] = e
	}
	for _, name := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "S3_ENDPOINT", "S3_BUCKET", "S3_REGION", "S3_PATH_STYLE"} {
		require.NotContains(t, env, name)
	}
	for _, e := range c.Env {
		if e.ValueFrom != nil {
			require.Nil(t, e.ValueFrom.SecretKeyRef, "%s: GCS needs no Secret", e.Name)
		}
	}
	bucket, ok := env["GCS_BUCKET"]
	require.True(t, ok, "GCS_BUCKET")
	require.NotNil(t, bucket.ValueFrom)
	require.Equal(t, &corev1.ConfigMapKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: "runnel-storage"},
		Key:                  "bucket",
	}, bucket.ValueFrom.ConfigMapKeyRef)
	for _, name := range []string{"POD_NAME", "POD_UID", "POD_IP", "MEMORY_LIMIT"} {
		require.Contains(t, env, name)
	}
	require.Equal(t, "runnel-coordinator", d.Spec.Template.Spec.ServiceAccountName,
		"Workload Identity binds the role to this service account")
}

// deploy/monitoring is an optional component, not part of the base: two
// PodMonitors, one per Deployment, on the metrics port of the pods they
// select.
func TestMonitoringComponent(t *testing.T) {
	for _, dir := range []string{"base", "dev"} {
		require.Empty(t, of(render(t, dir), "PodMonitor"), dir)
	}
	b, err := os.ReadFile(filepath.Join("monitoring", "kustomization.yaml"))
	require.NoError(t, err)
	require.Contains(t, string(b), "kind: Component")

	objs := render(t, "monitoring")
	require.Len(t, objs, 3)
	base := render(t, "base")
	for _, name := range []string{coordinatorName, operatorName, names.BrokerName} {
		ms := named(objs, "PodMonitor", name)
		require.Len(t, ms, 1, name)
		pm := ms[0]
		require.Equal(t, "monitoring.coreos.com/v1", pm.GetAPIVersion())
		require.Equal(t, names.SystemNamespace, pm.GetNamespace())
		sel, found, err := unstructured.NestedStringMap(pm.Object, "spec", "selector", "matchLabels")
		require.NoError(t, err)
		require.True(t, found, name)
		require.True(t, labels.SelectorFromSet(sel).Matches(labels.Set(deployment(t, base, name).Spec.Template.Labels)), name)
		eps, found, err := unstructured.NestedSlice(pm.Object, "spec", "podMetricsEndpoints")
		require.NoError(t, err)
		require.True(t, found, name)
		require.Len(t, eps, 1, name)
		ep := eps[0].(map[string]any)
		require.Equal(t, "metrics", ep["port"], name)
		require.Equal(t, names.MetricsPath, ep["path"], name)
	}
}

// consoleUser is the console's service account as the API server
// authenticates it.
const consoleUser = "system:serviceaccount:" + names.SystemNamespace + ":" + names.ConsoleName

// boundRoles are the ClusterRoles the console binds in an environment
// namespace; it holds bind on exactly these.
var boundRoles = []string{names.EnvironmentOperatorRole, names.EnvironmentCoordinatorRole,
	names.PullSecretReaderRole, names.PullSecretWriterRole, names.ApplierRole, names.ConsoleSecretsRole, names.ConsoleReaderRole,
	names.StreamReaderRole, names.QueuePusherRole}

// consoleRules are what the project controller calls cluster-wide: its
// cache and watches (get, list, watch), the finalizer and status of
// Projects, Bundles made, emptied and labelled, Runs and Queues listed
// before a namespace goes, Namespaces made, labelled and deleted, the
// applier's ServiceAccount and Deployment applied server-side, RoleBindings
// applied (and replaced when their roleRef differs), bind on the nine
// ClusterRoles, and reading the namespace guard. Its API (package
// internal/console/api) adds: Projects made and deleted, Pipelines, Queues
// and Runs read (cluster-wide, for live watches), Runs made and patched
// (stopped: spec.cancel), NodeClasses read, Nodes listed (the machines of
// each NodeClass; no get, no watch), Rills, RillRegistries and
// Credentials read and written, and the PriceList read, made and updated
// (never deleted). No Secret,
// pod, pod log or Event right here: those come from runnel-console-secrets
// and runnel-console-reader, bound per environment.
func consoleRules() []rule {
	g := names.APIGroup
	r := grant(g, []string{"projects"}, []string{"get", "list", "watch", "create", "update", "delete"})
	r = append(r, grant(g, []string{"projects/status"}, []string{"update"})...)
	r = append(r, grant(g, []string{"bundles"}, []string{"get", "list", "watch", "create", "update", "patch"})...)
	r = append(r, grant(g, []string{"runs"}, []string{"get", "list", "watch", "create", "patch"})...)
	r = append(r, grant(g, []string{"pipelines", "queues", "schedules"}, []string{"get", "list", "watch"})...)
	r = append(r, grant(g, []string{"notifiers"}, []string{"get", "list", "watch", "patch"})...)
	r = append(r, grant(g, []string{"nodeclasses"}, []string{"get", "list", "watch"})...)
	r = append(r, grant("", []string{"nodes"}, []string{"list"})...)
	r = append(r, grant(g, []string{"rills", "rillregistries", "credentials"}, []string{"get", "list", "watch", "create", "update", "patch", "delete"})...)
	r = append(r, grant(g, []string{"pricelists"}, []string{"get", "list", "watch", "create", "update"})...)
	r = append(r, grant("", []string{"namespaces"}, []string{"get", "list", "watch", "create", "patch", "delete"})...)
	r = append(r, grant("", []string{"serviceaccounts"}, []string{"create", "patch"})...)
	r = append(r, grant("apps", []string{"deployments"}, []string{"get", "list", "watch", "create", "patch"})...)
	r = append(r, grant(rbacv1.GroupName, []string{"rolebindings"}, []string{"get", "create", "patch", "delete"})...)
	r = append(r, grant(rbacv1.GroupName, []string{"clusterroles"}, []string{"bind"})...)
	return append(r, grant("admissionregistration.k8s.io",
		[]string{"validatingadmissionpolicies", "validatingadmissionpolicybindings"}, []string{"get"})...)
}

// resourceNamesOf returns, by resource, the resourceNames of the rules of
// the ClusterRole or Role name that state some.
func resourceNamesOf(t *testing.T, objs []*unstructured.Unstructured, kind, name string) map[string][]string {
	t.Helper()
	rs := named(objs, kind, name)
	require.Len(t, rs, 1, "%s %s", kind, name)
	var prs []rbacv1.PolicyRule
	if kind == "ClusterRole" {
		prs = convert[rbacv1.ClusterRole](t, rs[0]).Rules
	} else {
		prs = convert[rbacv1.Role](t, rs[0]).Rules
	}
	out := map[string][]string{}
	for _, r := range prs {
		if len(r.ResourceNames) == 0 {
			continue
		}
		for _, res := range r.Resources {
			out[res] = append(out[res], r.ResourceNames...)
		}
	}
	return out
}

func TestConsoleRBAC(t *testing.T) {
	for _, dir := range []string{"base", "dev", filepath.Join("..", "test", "kind", "overlay")} {
		objs := render(t, dir)
		require.ElementsMatch(t, consoleRules(), roleOf(t, objs, "ClusterRole", names.ConsoleName), dir)
		require.Equal(t, map[string][]string{
			"clusterroles":                      boundRoles,
			"validatingadmissionpolicies":       {names.ConsoleNamespaceGuard, names.ConsoleScopePolicy},
			"validatingadmissionpolicybindings": {names.ConsoleNamespaceGuard, names.ConsoleScopePolicy},
		}, resourceNamesOf(t, objs, "ClusterRole", names.ConsoleName), dir)
		// Every rule naming objects grants only that: bind, or get of the
		// namespace guard and the scope policy (and their bindings). Nothing
		// else in the ClusterRole is limited by name.
		for _, r := range convert[rbacv1.ClusterRole](t, named(objs, "ClusterRole", names.ConsoleName)[0]).Rules {
			if len(r.ResourceNames) > 0 {
				require.Contains(t, [][]string{{"bind"}, {"get"}}, r.Verbs, "%+v", r)
			} else {
				require.NotContains(t, r.Verbs, "bind", "%+v", r)
			}
		}

		// Leader election in its own namespace: its own Lease by name,
		// create (which cannot be limited by name), and the Events on it. Get
		// of the platform Secret and of the worker coordinators' DaemonSet.
		roles := named(objs, "Role", names.ConsoleName)
		require.Len(t, roles, 1, dir)
		require.Equal(t, names.SystemNamespace, roles[0].GetNamespace(), dir)
		system := grant("coordination.k8s.io", []string{"leases"}, []string{"get", "update", "create"})
		system = append(system, grant("", []string{"events"}, []string{"create", "patch"})...)
		system = append(system, grant("events.k8s.io", []string{"events"}, []string{"create", "patch"})...)
		system = append(system, grant("", []string{"secrets"}, []string{"get"})...)
		system = append(system, grant("apps", []string{"daemonsets"}, []string{"get"})...)
		require.ElementsMatch(t, system, roleOf(t, objs, "Role", names.ConsoleName), dir)
		require.Equal(t, map[string][]string{"leases": {names.ConsoleLeaderLease}, "secrets": {names.PlatformSecret},
			"daemonsets": {names.WorkerCoordinatorName}},
			resourceNamesOf(t, objs, "Role", names.ConsoleName), dir)

		require.ElementsMatch(t, []string{"ClusterRole/" + names.ConsoleName, "Role/" + names.ConsoleName, "Role/" + consoleRegistriesRole,
			"Role/" + consoleCredentialsRole},
			bound(t, objs, names.ConsoleName), "%s: the secrets role is bound per environment namespace, never here", dir)

		// In runnel-registries: the registries' pull secrets, written and
		// read by name; no list.
		regRoles := named(objs, "Role", consoleRegistriesRole)
		require.Len(t, regRoles, 1, dir)
		require.Equal(t, names.RegistriesNamespace, regRoles[0].GetNamespace(), dir)
		require.ElementsMatch(t, grant("", []string{"secrets"}, []string{"get", "create", "update", "delete"}),
			roleOf(t, objs, "Role", consoleRegistriesRole), dir)
		// In runnel-credentials: the credentials' Secrets written and
		// deleted by name, never read or listed.
		credRoles := named(objs, "Role", consoleCredentialsRole)
		require.Len(t, credRoles, 1, dir)
		require.Equal(t, names.CredentialsNamespace, credRoles[0].GetNamespace(), dir)
		require.ElementsMatch(t, grant("", []string{"secrets"}, []string{"create", "update", "delete"}),
			roleOf(t, objs, "Role", consoleCredentialsRole), dir)
		sas := named(objs, "ServiceAccount", names.ConsoleName)
		require.Len(t, sas, 1, dir)
		require.Equal(t, names.SystemNamespace, sas[0].GetNamespace(), dir)
	}
}

// The console reads the platform Secret that `runnel install` writes, by
// name, and no other Secret in its own namespace.
func TestConsoleRoleReadsPlatformSecret(t *testing.T) {
	roles := named(render(t, "base"), "Role", names.ConsoleName)
	require.Len(t, roles, 1)
	role := convert[rbacv1.Role](t, roles[0])
	require.Equal(t, names.SystemNamespace, role.Namespace)
	var secrets []rbacv1.PolicyRule
	for _, r := range role.Rules {
		if slices.Contains(r.Resources, "secrets") || slices.Contains(r.Resources, "*") {
			secrets = append(secrets, r)
		}
	}
	require.Equal(t, []rbacv1.PolicyRule{{
		APIGroups:     []string{""},
		Resources:     []string{"secrets"},
		ResourceNames: []string{names.PlatformSecret},
		Verbs:         []string{"get"},
	}}, secrets)
}

// The ClusterRoles the console binds per environment namespace, bound to
// nobody by the manifests: the applier writes the Pipelines and Queues it
// applies and reads its Bundle and writes its status; the console may
// write but never read the namespace's Secrets.
func TestApplierRoles(t *testing.T) {
	for _, dir := range []string{"base", "dev"} {
		objs := render(t, dir)
		applier := grant(names.APIGroup, []string{"pipelines", "queues", "schedules", "notifiers"}, []string{"get", "list", "watch", "create", "patch", "delete"})
		applier = append(applier, grant(names.APIGroup, []string{"bundles"}, []string{"get", "list", "watch"})...)
		applier = append(applier, grant(names.APIGroup, []string{"bundles/status"}, []string{"update"})...)
		require.ElementsMatch(t, applier, roleOf(t, objs, "ClusterRole", names.ApplierRole), dir)
		require.ElementsMatch(t, grant("", []string{"secrets"}, []string{"create", "update", "patch", "delete"}),
			roleOf(t, objs, "ClusterRole", names.ConsoleSecretsRole), dir)
		reader := grant("", []string{"pods"}, []string{"list"})
		reader = append(reader, grant("", []string{"pods/log"}, []string{"get"})...)
		require.ElementsMatch(t, reader, roleOf(t, objs, "ClusterRole", names.ConsoleReaderRole), dir)
		for _, role := range boundRoles {
			roleOf(t, objs, "ClusterRole", role) // shipped
			for _, o := range of(objs, "ClusterRoleBinding") {
				require.NotEqual(t, role, convert[rbacv1.ClusterRoleBinding](t, o).RoleRef.Name, "%s: %s", dir, o.GetName())
			}
			for _, o := range of(objs, "RoleBinding") {
				require.NotEqual(t, role, convert[rbacv1.RoleBinding](t, o).RoleRef.Name, "%s: %s", dir, o.GetName())
			}
		}
	}
}

func TestConsoleDeployment(t *testing.T) {
	for _, dir := range []string{"base", filepath.Join("..", "test", "kind", "overlay")} {
		objs := render(t, dir)
		d := deployment(t, objs, names.ConsoleName)
		require.Equal(t, ptr.To[int32](1), d.Spec.Replicas, dir)
		spec := d.Spec.Template.Spec
		require.Equal(t, names.ConsoleName, spec.ServiceAccountName, dir)
		require.NotNil(t, spec.SecurityContext, dir)
		require.Equal(t, ptr.To(true), spec.SecurityContext.RunAsNonRoot, dir)
		require.Equal(t, corev1.SeccompProfileTypeRuntimeDefault, spec.SecurityContext.SeccompProfile.Type, dir)
		require.Len(t, spec.Containers, 2, dir)
		c := spec.Containers[0]
		require.Equal(t, "runnel-console:dev", c.Image, dir)
		consoleQuerySidecar(t, dir, spec, spec.Containers[1])
		require.Contains(t, c.Args, "--applier-image=runnel-applier:dev", dir)
		sc := c.SecurityContext
		require.NotNil(t, sc, dir)
		require.Equal(t, ptr.To(true), sc.ReadOnlyRootFilesystem, dir)
		require.Equal(t, ptr.To(false), sc.AllowPrivilegeEscalation, dir)
		require.Equal(t, []corev1.Capability{"ALL"}, sc.Capabilities.Drop, dir)
		require.Equal(t, int32(8080), containerPort(t, objs, names.ConsoleName, "http"), dir)
		for path, p := range map[string]*corev1.Probe{"/healthz": c.LivenessProbe, "/readyz": c.ReadinessProbe} {
			require.NotNil(t, p, "%s: %s", dir, path)
			require.NotNil(t, p.HTTPGet, "%s: %s", dir, path)
			require.Equal(t, path, p.HTTPGet.Path, dir)
			require.Equal(t, "http", p.HTTPGet.Port.String(), dir)
		}
		require.False(t, c.Resources.Requests.Memory().IsZero(), dir)
		require.False(t, c.Resources.Limits.Memory().IsZero(), dir)
		// The UI listener's token: the Secret's one key mounted read-only
		// as the file --token-file names; the listener's loopback port is
		// no container port.
		require.Contains(t, c.Args, "--token-file="+names.ConsoleTokenFile, dir)
		for _, p := range c.Ports {
			require.NotEqual(t, int32(names.ConsoleUIPort), p.ContainerPort, dir)
		}
		// One projected volume, mounted read-only at the directory of all
		// three files (no subPath: the kubelet updates them in place):
		// - the UI listener's token, the Secret's one key, required;
		// - the console's own token for the coordinator, of its audience,
		//   rotated by the kubelet (an hour, renewed at 80 %);
		// - the operator's CA bundle from the system namespace, optional so
		//   that the console starts before the operator has published it.
		require.Contains(t, c.Args, "--coordinator-url="+names.ConsoleCoordinatorURL, dir)
		require.Contains(t, c.Args, "--coordinator-token-file="+names.ConsoleCoordinatorTokenFile, dir)
		require.Contains(t, c.Args, "--ca-file="+names.ConsoleCAFile, dir)
		require.Len(t, spec.Volumes, 3, dir) // and the sidecar's two
		v := spec.Volumes[0]
		require.NotNil(t, v.Projected, dir)
		dirOf := filepath.Dir(names.ConsoleTokenFile)
		require.Equal(t, dirOf, filepath.Dir(names.ConsoleCoordinatorTokenFile), dir)
		require.Equal(t, dirOf, filepath.Dir(filepath.Dir(names.ConsoleCAFile)), dir)
		rel := func(file string) string {
			r, err := filepath.Rel(dirOf, file)
			require.NoError(t, err)
			return r
		}
		require.Equal(t, []corev1.VolumeProjection{
			{Secret: &corev1.SecretProjection{
				LocalObjectReference: corev1.LocalObjectReference{Name: names.ConsoleTokenSecret},
				Items:                []corev1.KeyToPath{{Key: names.ConsoleTokenKey, Path: rel(names.ConsoleTokenFile)}},
				Optional:             ptr.To(false),
			}},
			{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
				Audience: names.TokenAudience, ExpirationSeconds: ptr.To[int64](3600), Path: rel(names.ConsoleCoordinatorTokenFile),
			}},
			{ConfigMap: &corev1.ConfigMapProjection{
				LocalObjectReference: corev1.LocalObjectReference{Name: names.CABundleConfigMap},
				Items:                []corev1.KeyToPath{{Key: names.CABundleKey, Path: rel(names.ConsoleCAFile)}},
				Optional:             ptr.To(true),
			}},
		}, v.Projected.Sources, dir)
		// Readable by the group fsGroup gives the volume: the image's
		// nonroot user (distroless 65532), not by others.
		require.Equal(t, ptr.To[int32](0o440), v.Projected.DefaultMode, dir)
		require.Equal(t, ptr.To[int64](65532), spec.SecurityContext.FSGroup, dir)
		require.Equal(t, []corev1.VolumeMount{{Name: v.Name, MountPath: dirOf, ReadOnly: true}},
			c.VolumeMounts, dir)
		if dir == "base" {
			require.Equal(t, corev1.PullIfNotPresent, c.ImagePullPolicy)
		} else {
			require.Equal(t, corev1.PullNever, c.ImagePullPolicy, "kind loads the image")
		}
	}
}

// consoleQuerySidecar checks the console's sidecar runnel-query: it
// listens on the loopback only (no container port), reaches the
// coordinator as the console's service account (the same projected token
// and CA bundle, in a volume without the UI token), and mirrors into the
// emptyDir history-cache.
func consoleQuerySidecar(t *testing.T, dir string, spec corev1.PodSpec, c corev1.Container) {
	t.Helper()
	require.Equal(t, "query", c.Name, dir)
	require.Equal(t, "runnel-query:dev", c.Image, dir)
	require.Equal(t, []string{
		"--listen=127.0.0.1:8091",
		"--coordinator-url=" + names.ConsoleCoordinatorURL,
		"--token-file=/var/run/runnel-query/coordinator-token",
		"--ca-file=/var/run/runnel-query/ca/ca.crt",
		"--cache-dir=/var/cache/runnel-history",
		"--memory-limit=512MB",
	}, c.Args, dir)
	require.Empty(t, c.Ports, dir)
	sc := c.SecurityContext
	require.NotNil(t, sc, dir)
	require.Equal(t, ptr.To(true), sc.ReadOnlyRootFilesystem, dir)
	require.Equal(t, ptr.To(false), sc.AllowPrivilegeEscalation, dir)
	require.Equal(t, []corev1.Capability{"ALL"}, sc.Capabilities.Drop, dir)
	require.False(t, c.Resources.Requests.Memory().IsZero(), dir)
	require.False(t, c.Resources.Limits.Memory().IsZero(), dir)
	require.Equal(t, []corev1.VolumeMount{
		{Name: "query", MountPath: "/var/run/runnel-query", ReadOnly: true},
		{Name: "history-cache", MountPath: "/var/cache/runnel-history"},
	}, c.VolumeMounts, dir)
	vols := map[string]corev1.Volume{}
	for _, v := range spec.Volumes {
		vols[v.Name] = v
	}
	q := vols["query"]
	require.NotNil(t, q.Projected, dir)
	require.Equal(t, ptr.To[int32](0o440), q.Projected.DefaultMode, dir)
	require.Equal(t, []corev1.VolumeProjection{
		{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
			Audience: names.TokenAudience, ExpirationSeconds: ptr.To[int64](3600), Path: "coordinator-token",
		}},
		{ConfigMap: &corev1.ConfigMapProjection{
			LocalObjectReference: corev1.LocalObjectReference{Name: names.CABundleConfigMap},
			Items:                []corev1.KeyToPath{{Key: names.CABundleKey, Path: "ca/ca.crt"}},
			Optional:             ptr.To(true),
		}},
	}, q.Projected.Sources, dir)
	cache := vols["history-cache"]
	require.NotNil(t, cache.EmptyDir, dir)
	wantCache := "10Gi"
	if dir != "base" {
		wantCache = "1Gi" // the kind overlay holds the cache to 1Gi
	}
	require.Equal(t, wantCache, cache.EmptyDir.SizeLimit.String(), dir)
	if dir == "base" {
		require.Equal(t, corev1.PullIfNotPresent, c.ImagePullPolicy)
	} else {
		require.Equal(t, corev1.PullNever, c.ImagePullPolicy, "kind loads the image")
	}
}

// The namespace guard: one policy, in the base and in every overlay, with
// a rule for the console's service account and one for everybody else, on
// the Namespace resource and, for updates, its status and finalize
// subresources; evaluated only for requests that involve it.
func TestNamespaceGuardPolicy(t *testing.T) {
	for _, dir := range []string{"base", "dev", filepath.Join("..", "test", "kind", "overlay")} {
		objs := render(t, dir)
		ps := named(objs, "ValidatingAdmissionPolicy", names.ConsoleNamespaceGuard)
		require.Len(t, ps, 1, dir)
		p := convert[admissionregistrationv1.ValidatingAdmissionPolicy](t, ps[0])
		require.Equal(t, ptr.To(admissionregistrationv1.Fail), p.Spec.FailurePolicy, dir)
		mc := p.Spec.MatchConstraints
		require.NotNil(t, mc, dir)
		require.Nil(t, mc.NamespaceSelector, dir)
		require.Len(t, mc.ResourceRules, 2, dir)
		main, sub := mc.ResourceRules[0], mc.ResourceRules[1]
		for _, r := range mc.ResourceRules {
			require.Equal(t, []string{""}, r.APIGroups, dir)
			require.Equal(t, []string{"v1"}, r.APIVersions, dir)
		}
		require.Equal(t, []string{"namespaces"}, main.Resources, dir)
		require.ElementsMatch(t, []admissionregistrationv1.OperationType{
			admissionregistrationv1.Create, admissionregistrationv1.Update, admissionregistrationv1.Delete}, main.Operations, dir)
		require.ElementsMatch(t, []string{"namespaces/status", "namespaces/finalize"}, sub.Resources, dir)
		require.Equal(t, []admissionregistrationv1.OperationType{admissionregistrationv1.Update}, sub.Operations, dir)

		// Only the console's requests and those whose new or old object
		// carries an owner label, null-safe (no object on DELETE, no old
		// object on CREATE).
		require.Len(t, p.Spec.MatchConditions, 1, dir)
		cond := p.Spec.MatchConditions[0].Expression
		require.Contains(t, cond, "request.userInfo.username == '"+consoleUserOf(t, objs)+"'", dir)
		for _, obj := range []string{"object", "oldObject"} {
			require.Contains(t, cond, obj+" != null", dir)
			for _, l := range []string{names.LabelOwnerProject, names.LabelOwnerEnvironment} {
				require.Contains(t, cond, obj+".metadata.?labels[?'"+l+"'].hasValue()", dir)
			}
		}

		require.Len(t, p.Spec.Validations, 4, dir)
		require.Contains(t, p.Spec.Validations[3].Expression, "'"+names.LabelPodSecurityEnforceVersion+"'", dir)
		require.Contains(t, p.Spec.Validations[2].Expression, names.LabelPodSecurityEnforce, dir)
		require.Contains(t, p.Spec.Validations[2].Expression, "['"+names.PodSecurityBaseline+"', '"+names.PodSecurityRestricted+"']", dir)
		joined := ""
		for _, v := range p.Spec.Validations {
			joined += v.Expression
		}
		for _, v := range p.Spec.Variables {
			joined += v.Expression
		}
		require.Contains(t, joined, "'"+consoleUserOf(t, objs)+"'", dir)
		require.Contains(t, joined, names.LabelOwnerProject, dir)
		require.Contains(t, joined, names.LabelOwnerEnvironment, dir)
		require.Equal(t, "the runnel.stream/owner-* labels of a namespace are reserved to runnel-console", p.Spec.Validations[1].Message, dir)
		requireDenyBinding(t, objs, names.ConsoleNamespaceGuard, dir)
	}
}

// consoleUserOf is the username of the console's service account as
// rendered: system:serviceaccount:<namespace>:<name>.
func consoleUserOf(t *testing.T, objs []*unstructured.Unstructured) string {
	t.Helper()
	sas := named(objs, "ServiceAccount", names.ConsoleName)
	require.Len(t, sas, 1)
	user := "system:serviceaccount:" + sas[0].GetNamespace() + ":" + sas[0].GetName()
	require.Equal(t, consoleUser, user)
	return user
}

// The operator's Secret writes outside its own namespace, which the
// writer role grants on every Secret of an environment namespace, are held
// to its runnel-pull-* copies labelled with their registry.
func TestOperatorPullSecretsPolicy(t *testing.T) {
	for _, dir := range []string{"base", "dev", filepath.Join("..", "test", "kind", "overlay")} {
		objs := render(t, dir)
		ps := named(objs, "ValidatingAdmissionPolicy", names.OperatorPullSecretsPolicy)
		require.Len(t, ps, 1, dir)
		p := convert[admissionregistrationv1.ValidatingAdmissionPolicy](t, ps[0])
		require.Equal(t, ptr.To(admissionregistrationv1.Fail), p.Spec.FailurePolicy, dir)
		require.Len(t, p.Spec.MatchConstraints.ResourceRules, 1, dir)
		r := p.Spec.MatchConstraints.ResourceRules[0]
		require.Equal(t, []string{""}, r.APIGroups, dir)
		require.Equal(t, []string{"secrets"}, r.Resources, dir)
		require.ElementsMatch(t, []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update},
			r.Operations, dir)

		sas := named(objs, "ServiceAccount", operatorName)
		require.Len(t, sas, 1, dir)
		user := "system:serviceaccount:" + sas[0].GetNamespace() + ":" + operatorName
		require.Len(t, p.Spec.MatchConditions, 2, dir)
		require.Equal(t, "request.userInfo.username == '"+user+"'", p.Spec.MatchConditions[0].Expression, dir)
		require.Equal(t, "request.namespace != '"+sas[0].GetNamespace()+"'", p.Spec.MatchConditions[1].Expression, dir)

		require.Len(t, p.Spec.Validations, 2, dir)
		label := "metadata.?labels[?'" + names.LabelRillRegistry + "'].hasValue()"
		create, update := p.Spec.Validations[0].Expression, p.Spec.Validations[1].Expression
		require.Contains(t, create, "request.operation != 'CREATE' ||", dir)
		require.Contains(t, create, "object.metadata.name.startsWith('"+names.PullSecretPrefix+"')", dir)
		require.Contains(t, create, "object."+label, dir)
		require.Contains(t, update, "request.operation != 'UPDATE' ||", dir)
		require.Contains(t, update, "oldObject.metadata.name.startsWith('"+names.PullSecretPrefix+"')", dir)
		require.Contains(t, update, "oldObject."+label, dir)
		require.Contains(t, update, "&& object."+label, dir)
		requireDenyBinding(t, objs, names.OperatorPullSecretsPolicy, dir)
	}
}

func requireDenyBinding(t *testing.T, objs []*unstructured.Unstructured, policy, dir string) {
	t.Helper()
	bs := named(objs, "ValidatingAdmissionPolicyBinding", policy)
	require.Len(t, bs, 1, dir)
	b := convert[admissionregistrationv1.ValidatingAdmissionPolicyBinding](t, bs[0])
	require.Equal(t, policy, b.Spec.PolicyName, dir)
	require.Equal(t, []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}, b.Spec.ValidationActions, dir)
	require.Nil(t, b.Spec.MatchResources, "%s: the binding narrows nothing", dir)
}

// The console's scope: for its username only, its writes of RoleBindings,
// ServiceAccounts, Deployments, Bundles and Secrets, and its creates of
// Runs, which RBAC grants cluster-wide (Secrets: per environment, but a
// RoleBinding made by hand could grant them elsewhere).
func TestConsoleScopePolicy(t *testing.T) {
	cud := []admissionregistrationv1.OperationType{
		admissionregistrationv1.Create, admissionregistrationv1.Update, admissionregistrationv1.Delete}
	for _, dir := range []string{"base", "dev", filepath.Join("..", "test", "kind", "overlay")} {
		objs := render(t, dir)
		ps := named(objs, "ValidatingAdmissionPolicy", names.ConsoleScopePolicy)
		require.Len(t, ps, 1, dir)
		p := convert[admissionregistrationv1.ValidatingAdmissionPolicy](t, ps[0])
		require.Equal(t, ptr.To(admissionregistrationv1.Fail), p.Spec.FailurePolicy, dir)
		got := map[string][]admissionregistrationv1.OperationType{}
		for _, r := range p.Spec.MatchConstraints.ResourceRules {
			for _, g := range r.APIGroups {
				for _, res := range r.Resources {
					got[g+"/"+res] = r.Operations
				}
			}
		}
		require.Equal(t, map[string][]admissionregistrationv1.OperationType{
			"rbac.authorization.k8s.io/rolebindings": cud,
			"/serviceaccounts":                       cud,
			"apps/deployments":                       cud,
			names.APIGroup + "/bundles":              cud,
			"/secrets":                               cud,
			names.APIGroup + "/runs":                 {admissionregistrationv1.Create, admissionregistrationv1.Update},
			names.APIGroup + "/notifiers":            {admissionregistrationv1.Update},
		}, got, dir)
		require.Len(t, p.Spec.MatchConditions, 1, dir)
		require.Equal(t, "request.userInfo.username == '"+consoleUserOf(t, objs)+"'", p.Spec.MatchConditions[0].Expression, dir)
		require.Len(t, p.Spec.Validations, 5, dir)
		for _, part := range []string{"request.resource.resource != 'notifiers' ||", "object.spec == oldObject.spec",
			"object.metadata.?labels.orValue({}) == oldObject.metadata.?labels.orValue({})",
			"object.metadata.?finalizers.orValue([]) == oldObject.metadata.?finalizers.orValue([])",
			"object.metadata.?ownerReferences.orValue([]) == oldObject.metadata.?ownerReferences.orValue([])",
			"k == '" + names.AnnotationTestDelivery + "'"} {
			require.Contains(t, p.Spec.Validations[4].Expression, part, dir)
		}
		require.Equal(t, notifierMarkRule+"; its spec, labels, other annotations, finalizers and owner references stay as they are",
			p.Spec.Validations[4].Message, dir)
		for _, field := range []string{"hostNetwork", "hostPID", "hostIPC", "volumes", "privileged", "allowPrivilegeEscalation",
			"capabilities", "initContainers", "ephemeralContainers", "serviceAccountName", "hostPort", "Unconfined", "procMount",
			"orValue(true) == false", "size(object.spec.template.spec.containers) == 1", "envFrom", "secretKeyRef",
			"imagePullSecrets"} {
			require.Contains(t, p.Spec.Validations[2].Expression, field, dir)
		}
		require.Contains(t, p.Spec.Validations[0].Expression, "namespaceObject.metadata.?labels[?'"+names.LabelOwnerProject+"'].hasValue()", dir)
		require.Contains(t, p.Spec.Validations[0].Expression,
			"(request.resource.resource == 'secrets' && request.namespace in ['"+names.RegistriesNamespace+"', '"+
				names.CredentialsNamespace+"'])", dir)
		// The exact table: each RoleBinding's name to its ClusterRole, in
		// the variable the validation reads, and no name of a person's.
		require.Len(t, p.Spec.Variables, 1, dir)
		require.Equal(t, "consoleBindings", p.Spec.Variables[0].Name, dir)
		for _, role := range boundRoles {
			require.Contains(t, p.Spec.Variables[0].Expression, "'"+names.ConsoleBinding(role)+"': '"+role+"'", dir)
			require.Contains(t, p.Spec.Validations[1].Expression, "'"+role+"'", dir)
		}
		require.Equal(t, len(boundRoles), strings.Count(p.Spec.Variables[0].Expression, names.ConsoleBindingSuffix+"'"), dir)
		require.Contains(t, p.Spec.Validations[1].Expression,
			"object.metadata.name in variables.consoleBindings && object.roleRef.name == variables.consoleBindings[object.metadata.name]", dir)
		require.NotContains(t, p.Spec.Validations[1].Expression, "object.metadata.name == object.roleRef.name", dir)
		requireDenyBinding(t, objs, names.ConsoleScopePolicy, dir)
	}
}
