//go:build kind

package kind

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
)

// The Project of TestProjectEnvironmentOnKind and its one environment.
const (
	e2eProject     = "cinelabs-e2e"
	e2eEnvironment = "dev"
	e2eNamespace   = e2eProject + "-" + e2eEnvironment
	e2ePipeline    = "gen-cat"
	e2eRun         = "gen-cat-1"
)

// What the e2e pipeline's gen writes: test/progs/gen with these flags, so
// that GenLines can say what cat's stream must hold.
const (
	e2eGenBytes = 1 << 20
	e2eGenSeed  = 7
	e2eGenLine  = 64
)

const (
	// environmentReadyWait bounds a new environment becoming Ready: the
	// console makes the namespace, the bindings and the applier, whose
	// pod must start.
	environmentReadyWait = 3 * time.Minute
	// bundleAppliedWait bounds the applier applying a Bundle revision and
	// the operator validating the Pipeline it applied.
	bundleAppliedWait = time.Minute
	// environmentGoneWait bounds removing an environment: the Bundle
	// emptied and pruned, then the namespace deleted (the console looks
	// again every 15 s).
	environmentGoneWait = 3 * time.Minute
	// projectLogTail is how many lines of the applier and the console a
	// failed test prints.
	projectLogTail = "100"
)

// TestProjectEnvironmentOnKind: a Project with one environment becomes an
// enrolled namespace with its own applier; a Bundle written there applies
// a Pipeline the operator finds valid; a Run of it, created by the test,
// succeeds with the expected output, its pods admitted under the Pod
// Security baseline the console enforces on the namespace; and removing
// the environment deletes the namespace and empties the Project's status.
func TestProjectEnvironmentOnKind(t *testing.T) {
	removeLeftoverProject(t)

	// 1. The Project.
	p := &v1.Project{
		ObjectMeta: metav1.ObjectMeta{Name: e2eProject},
		Spec:       v1.ProjectSpec{Environments: []v1.Environment{{Name: e2eEnvironment, Mode: v1.EnvironmentAuto}}},
	}
	require.NoError(t, cluster.c.Create(ctx(t), p))
	t.Logf("created project %s", e2eProject)
	t.Cleanup(func() {
		if t.Failed() {
			dumpProject(t)
		}
		deleteProject(t)
	})

	// 2. Ready.
	s := waitEnvironment(t, environmentReadyWait, "phase Ready", func(s *v1.EnvironmentStatus) bool {
		return s != nil && s.Phase == v1.EnvironmentReady
	})
	require.Equal(t, e2eNamespace, s.Namespace)

	// The namespace enforces Pod Security baseline.
	var ns corev1.Namespace
	require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Name: e2eNamespace}, &ns))
	require.Equal(t, names.PodSecurityBaseline, ns.Labels[names.LabelPodSecurityEnforce], "namespace %s labels %v", e2eNamespace, ns.Labels)
	require.Equal(t, names.EnvironmentEnabled, ns.Labels[names.LabelEnvironment], "namespace %s labels %v", e2eNamespace, ns.Labels)

	// 3. The Bundle at revision 1, holding the Pipeline gen → cat.
	writeBundle(t, 1, e2ePipelineObject(t))

	// 4. Applied, and the Pipeline valid.
	b := waitBundle(t, bundleAppliedWait, "appliedRevision 1", func(b *v1.Bundle) bool {
		return b.Status.AppliedRevision == 1
	})
	require.Len(t, b.Status.Objects, 1, "bundle status objects %+v", b.Status.Objects)
	require.True(t, b.Status.Objects[0].Applied, "bundle status objects %+v", b.Status.Objects)
	waitFor(t, bundleAppliedWait, "pipeline "+e2ePipeline+" to be Valid", func() bool {
		var pl v1.Pipeline
		err := cluster.c.Get(ctx(t), types.NamespacedName{Namespace: e2eNamespace, Name: e2ePipeline}, &pl)
		if err != nil {
			require.True(t, apierrors.IsNotFound(err), "get pipeline: %v", err)
			return false
		}
		return meta.IsStatusConditionTrue(pl.Status.Conditions, v1.ConditionValid)
	})
	waitEnvironment(t, bundleAppliedWait, "appliedRevision 1 in the project's status", func(s *v1.EnvironmentStatus) bool {
		return s != nil && s.AppliedRevision == 1
	})

	// 5. A Run of it, created by the test.
	require.NoError(t, WaitServiceAccount(ctx(t), cluster.c, e2eNamespace, names.DefaultServiceAccount, serviceAccountWait, pollEvery))
	run := &v1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: e2eRun, Namespace: e2eNamespace},
		Spec:       v1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: e2ePipeline}},
	}
	require.NoError(t, cluster.c.Create(ctx(t), run))
	t.Logf("started run %s/%s (uid %s)", e2eNamespace, e2eRun, run.UID)
	t.Cleanup(func() {
		// Registered after the project's cleanup, so it runs first: the
		// run's pods still exist.
		if t.Failed() {
			dump(t, run)
		}
	})
	r := waitFinished(t, run, 5*time.Minute)
	requirePhase(t, v1.RunSucceeded, r)
	want := GenLines(e2eGenBytes, e2eGenSeed, e2eGenLine)
	requireSameBytes(t, want, streamBytes(t, run, "cat", pipeline.DefaultPort), "cat's stream")
	requireSameBytes(t, want, streamBytes(t, run, "gen", pipeline.DefaultPort), "gen's stream")

	// Its pods passed Pod Security baseline admission: they exist and ran.
	pods := runPods(t, run)
	require.Len(t, pods, 2, "pods of the run")
	for _, pod := range pods {
		require.Equal(t, corev1.PodSucceeded, pod.Status.Phase, pod.Name)
	}

	// 6. The environment removed: the namespace goes, the status empties.
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur v1.Project
		if err := cluster.c.Get(ctx(t), types.NamespacedName{Name: e2eProject}, &cur); err != nil {
			return err
		}
		cur.Spec.Environments = nil
		return cluster.c.Update(ctx(t), &cur)
	}))
	t.Logf("removed environment %s from project %s", e2eEnvironment, e2eProject)
	waitFor(t, environmentGoneWait, "namespace "+e2eNamespace+" to be gone", func() bool {
		return namespaceGone(t, e2eNamespace)
	})
	waitFor(t, bundleAppliedWait, "project "+e2eProject+" to list no environments", func() bool {
		var cur v1.Project
		require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Name: e2eProject}, &cur))
		return len(cur.Status.Environments) == 0
	})
	require.NoError(t, cluster.c.Delete(ctx(t), &v1.Project{ObjectMeta: metav1.ObjectMeta{Name: e2eProject}}))
	waitFor(t, time.Minute, "project "+e2eProject+" to be deleted", func() bool {
		err := cluster.c.Get(ctx(t), types.NamespacedName{Name: e2eProject}, &v1.Project{})
		if err != nil {
			require.True(t, apierrors.IsNotFound(err), "get project: %v", err)
			return true
		}
		return false
	})
}

// e2ePipelineObject is the Bundle object of the Pipeline gen → cat: whole,
// with its apiVersion and kind, named and without a namespace.
func e2ePipelineObject(t *testing.T) runtime.RawExtension {
	t.Helper()
	gen := source("gen", testprogs, v1.RecoveryReplay, "gen",
		"-bytes", strconv.Itoa(e2eGenBytes), "-seed", strconv.Itoa(e2eGenSeed), "-line", strconv.Itoa(e2eGenLine))
	pl := v1.Pipeline{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: "Pipeline"},
		ObjectMeta: metav1.ObjectMeta{Name: e2ePipeline},
		Spec:       chain(nil, gen, sink("cat", testprogs, v1.RecoveryReplay, "cat")),
	}
	raw, err := json.Marshal(pl)
	require.NoError(t, err)
	return runtime.RawExtension{Raw: raw}
}

// writeBundle sets the environment's Bundle, which the console made, to
// revision rev holding objs. Only the spec is written; a conflict with the
// console's metadata patches is retried.
func writeBundle(t *testing.T, rev int64, objs ...runtime.RawExtension) {
	t.Helper()
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var b v1.Bundle
		if err := cluster.c.Get(ctx(t), types.NamespacedName{Namespace: e2eNamespace, Name: names.BundleName}, &b); err != nil {
			return err
		}
		b.Spec.Revision = rev
		b.Spec.Objects = objs
		return cluster.c.Update(ctx(t), &b)
	}))
	t.Logf("wrote bundle %s/%s revision %d with %d objects", e2eNamespace, names.BundleName, rev, len(objs))
}

// waitBundle polls the environment's Bundle until cond holds and returns
// it; it fails the test after timeout.
func waitBundle(t *testing.T, timeout time.Duration, what string, cond func(*v1.Bundle) bool) *v1.Bundle {
	t.Helper()
	var b v1.Bundle
	waitFor(t, timeout, "bundle "+e2eNamespace+"/"+names.BundleName+": "+what, func() bool {
		require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: e2eNamespace, Name: names.BundleName}, &b))
		return cond(&b)
	})
	return &b
}

// waitEnvironment polls the Project until cond holds of its environment's
// status (nil while the status lists none) and returns that status; it
// fails the test after timeout, printing the last status seen.
func waitEnvironment(t *testing.T, timeout time.Duration, what string, cond func(*v1.EnvironmentStatus) bool) *v1.EnvironmentStatus {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var p v1.Project
		require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Name: e2eProject}, &p))
		var s *v1.EnvironmentStatus
		for i := range p.Status.Environments {
			if p.Status.Environments[i].Name == e2eEnvironment {
				s = &p.Status.Environments[i]
			}
		}
		if cond(s) {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("project %s environment %s: timed out after %v waiting for %s; status %+v",
				e2eProject, e2eEnvironment, timeout, what, p.Status.Environments)
		}
		time.Sleep(pollEvery)
	}
}

// namespaceGone reports whether namespace ns no longer exists.
func namespaceGone(t *testing.T, ns string) bool {
	t.Helper()
	err := cluster.c.Get(ctx(t), types.NamespacedName{Name: ns}, &corev1.Namespace{})
	if apierrors.IsNotFound(err) {
		return true
	}
	require.NoError(t, err, "get namespace %s", ns)
	return false
}

// removeLeftoverProject deletes the Project a killed earlier run left
// behind, and waits until it and its namespace are gone: the console
// would otherwise find the namespace being deleted.
func removeLeftoverProject(t *testing.T) {
	t.Helper()
	err := cluster.c.Get(ctx(t), types.NamespacedName{Name: e2eProject}, &v1.Project{})
	if apierrors.IsNotFound(err) && namespaceGone(t, e2eNamespace) {
		return
	}
	t.Logf("removing project %s left by an earlier run", e2eProject)
	deleteProject(t)
	require.True(t, waitProjectGone(environmentGoneWait), "project %s or namespace %s still there after %v", e2eProject, e2eNamespace, environmentGoneWait)
}

// deleteProject deletes the Project and waits, up to environmentGoneWait,
// for the console to remove its namespace and the Project to go. It
// reports failures with t.Errorf: it runs at cleanup, where t's context has
// ended.
func deleteProject(t *testing.T) {
	err := cluster.c.Delete(context.Background(), &v1.Project{ObjectMeta: metav1.ObjectMeta{Name: e2eProject}})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Errorf("deleting project %s: %v", e2eProject, err)
		return
	}
	if !waitProjectGone(environmentGoneWait) {
		t.Errorf("project %s or namespace %s still there %v after deleting the project", e2eProject, e2eNamespace, environmentGoneWait)
	}
}

// waitProjectGone waits until neither the Project nor its namespace
// exists, false after timeout.
func waitProjectGone(timeout time.Duration) bool {
	bg := context.Background()
	deadline := time.Now().Add(timeout)
	for {
		perr := cluster.c.Get(bg, types.NamespacedName{Name: e2eProject}, &v1.Project{})
		nerr := cluster.c.Get(bg, types.NamespacedName{Name: e2eNamespace}, &corev1.Namespace{})
		if apierrors.IsNotFound(perr) && apierrors.IsNotFound(nerr) {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(pollEvery)
	}
}

// dumpProject prints what a failed project test needs: the Project and the
// Bundle with their statuses, the applier's and the console's last log
// lines, and the events in the environment namespace.
func dumpProject(t *testing.T) {
	section := func(title string, args ...string) {
		out, err := cluster.kubectlOutput(args...)
		if err != nil {
			out += "\n(" + err.Error() + ")"
		}
		t.Logf("==== %s ====\n%s", title, out)
	}
	section("project "+e2eProject, "get", "projects."+names.APIGroup, e2eProject, "-o", "yaml")
	section("bundle "+e2eNamespace+"/"+names.BundleName, "-n", e2eNamespace, "get", "bundles."+names.APIGroup, names.BundleName, "-o", "yaml")
	section("pipelines in "+e2eNamespace, "-n", e2eNamespace, "get", "pipelines."+names.APIGroup, "-o", "yaml")
	section("pods in "+e2eNamespace, "-n", e2eNamespace, "get", "pods", "-o", "wide", "--show-labels")
	section("logs of "+names.ApplierName, "-n", e2eNamespace, "logs", "-l", names.LabelAppName+"="+names.ApplierName,
		"--all-containers", "--prefix", "--tail", projectLogTail)
	section("logs of "+names.ConsoleName, "-n", names.SystemNamespace, "logs", "-l", names.LabelAppName+"="+names.ConsoleName,
		"--all-containers", "--prefix", "--tail", projectLogTail)
	section("events in "+e2eNamespace, "-n", e2eNamespace, "get", "events", "--sort-by=.lastTimestamp")
	section("namespace "+e2eNamespace, "get", "namespace", e2eNamespace, "-o", "yaml")
}
