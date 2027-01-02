package install

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/install/manifestgen"
	"runnel.stream/runnel/internal/install/rillsgen"
	"runnel.stream/runnel/internal/kube/placement"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/registry"
	"runnel.stream/runnel/test/envtest"
)

func baseOptions() Options {
	return Options{
		Registry: "registry.example.com/runnel",
		Tag:      "v0.2.0",
		Version:  "v0.2.0",
		DevMinIO: true,
	}
}

func install(t *testing.T, cfg *rest.Config, opt Options) string {
	t.Helper()
	var out bytes.Buffer
	require.NoError(t, Install(context.Background(), cfg, opt, &out), out.String())
	return out.String()
}

func getDeployment(t *testing.T, c client.Client, name string) *appsv1.Deployment {
	t.Helper()
	var d appsv1.Deployment
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: name}, &d))
	return &d
}

func token(t *testing.T, c client.Client) (string, types.UID) {
	t.Helper()
	var s corev1.Secret
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: consoleSecret}, &s))
	return string(s.Data["token"]), s.UID
}

func TestInstallAppliesAll(t *testing.T) {
	cfg, c := envtest.Start(t)
	out := install(t, cfg, baseOptions())

	objs, err := manifestgen.Decode(mustRead(t, "manifests/base.yaml"))
	require.NoError(t, err)
	dev, err := manifestgen.Decode(mustRead(t, "manifests/dev-minio.yaml"))
	require.NoError(t, err)
	for _, m := range append(objs, dev...) {
		u := &unstructured.Unstructured{Object: m}
		got := &unstructured.Unstructured{}
		got.SetGroupVersionKind(u.GroupVersionKind())
		require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: u.GetNamespace(), Name: u.GetName()}, got),
			"%s %s/%s", u.GetKind(), u.GetNamespace(), u.GetName())
	}

	images := map[string]string{
		names.OperatorName:    "registry.example.com/runnel/runnel-operator:v0.2.0",
		names.CoordinatorName: "registry.example.com/runnel/runnel-coordinator:v0.2.0",
		"runnel-console":      "registry.example.com/runnel/runnel-console:v0.2.0",
		names.BrokerName:      "registry.example.com/runnel/runnel-broker:v0.2.0",
	}
	for name, image := range images {
		d := getDeployment(t, c, name)
		require.Equal(t, image, d.Spec.Template.Spec.Containers[0].Image, name)
		require.Equal(t, "v0.2.0", d.Annotations[versionAnnotation], name)
		require.NotEmpty(t, d.Annotations[hashAnnotation], name)
	}
	require.Contains(t, getDeployment(t, c, names.OperatorName).Spec.Template.Spec.Containers[0].Args,
		"--shim-image=registry.example.com/runnel/runnel-shim:v0.2.0")
	console := getDeployment(t, c, "runnel-console")
	require.Contains(t, console.Spec.Template.Spec.Containers[0].Args,
		"--applier-image=registry.example.com/runnel/runnel-applier:v0.2.0")

	tok, uid := token(t, c)
	require.Len(t, tok, 64)
	_, err = hex.DecodeString(tok)
	require.NoError(t, err)
	require.Equal(t, string(uid), console.Spec.Template.Annotations[tokenUIDAnnotation])
	require.NotContains(t, out, tok, "the token is never printed")

	// Applied before the pods that name it (the API server refuses a pod of
	// an unknown class), and stored as written.
	var pc schedulingv1.PriorityClass
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: names.SystemPriorityClass}, &pc))
	require.EqualValues(t, 1000000, pc.Value)
	require.False(t, pc.GlobalDefault)
	require.NotNil(t, pc.PreemptionPolicy)
	require.Equal(t, corev1.PreemptNever, *pc.PreemptionPolicy)
	for _, name := range append([]string{minioName}, deployments...) {
		require.Equal(t, pc.Name, getDeployment(t, c, name).Spec.Template.Spec.PriorityClassName, name)
	}
	require.Less(t, strings.Index(out, "applied PriorityClass "+pc.Name), strings.Index(out, "applied Deployment "))
	require.Contains(t, out, "applied PriorityClass "+pc.Name)
	require.Less(t, strings.Index(out, "applied PriorityClass "+names.WorkerPriorityClass), strings.Index(out, "applied Deployment "))
	require.Contains(t, out, "applied PriorityClass "+names.WorkerPriorityClass)

	var minio appsv1.Deployment
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: "minio"}, &minio))
	require.Equal(t, "busybox:1.36", minio.Spec.Template.Spec.InitContainers[0].Image, "foreign images are left alone")
}

func TestInstallKeepsToken(t *testing.T) {
	cfg, c := envtest.Start(t)
	install(t, cfg, baseOptions())
	tok, uid := token(t, c)
	rv := getDeployment(t, c, "runnel-console").ResourceVersion

	out := install(t, cfg, baseOptions())
	require.Contains(t, out, "already up to date")
	tok2, uid2 := token(t, c)
	require.Equal(t, tok, tok2)
	require.Equal(t, uid, uid2)
	require.Equal(t, rv, getDeployment(t, c, "runnel-console").ResourceVersion)

	opt := baseOptions()
	opt.Reapply = true
	out = install(t, cfg, opt)
	require.NotContains(t, out, "already up to date")
	tok3, _ := token(t, c)
	require.Equal(t, tok, tok3)

	// A recreated Secret gets a new UID; the console's pod template follows.
	var s corev1.Secret
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: consoleSecret}, &s))
	require.NoError(t, c.Delete(context.Background(), &s))
	out = install(t, cfg, baseOptions())
	require.NotContains(t, out, "already up to date")
	_, uid4 := token(t, c)
	require.NotEqual(t, uid, uid4)
	require.Equal(t, string(uid4), getDeployment(t, c, "runnel-console").Spec.Template.Annotations[tokenUIDAnnotation])
}

// Review Focus 5: an older Runnel is upgraded in place; a newer one is
// refused with both versions named and nothing applied.
func TestInstallRefusesDowngrade(t *testing.T) {
	cfg, c := envtest.Start(t)
	newer := baseOptions()
	newer.Version, newer.Tag = "v0.3.0", "v0.3.0"
	install(t, cfg, newer)
	before := map[string]string{}
	for _, n := range []string{names.OperatorName, names.CoordinatorName, "runnel-console", "minio"} {
		before[n] = getDeployment(t, c, n).ResourceVersion
	}
	var cm corev1.ConfigMap
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: "runnel-storage"}, &cm))

	older := baseOptions()
	older.Reapply = true
	older.DevMinIO = false
	older.GCSBucket = "other"
	var out bytes.Buffer
	err := Install(context.Background(), cfg, older, &out)
	require.Error(t, err)
	require.Contains(t, err.Error(), "v0.3.0")
	require.Contains(t, err.Error(), "v0.2.0")
	for n, rv := range before {
		require.Equal(t, rv, getDeployment(t, c, n).ResourceVersion, n)
	}
	var cm2 corev1.ConfigMap
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: "runnel-storage"}, &cm2))
	require.Equal(t, cm.ResourceVersion, cm2.ResourceVersion)
}

func TestInstallUpgradesOlder(t *testing.T) {
	cfg, c := envtest.Start(t)
	old := baseOptions()
	old.Version, old.Tag = "v0.1.0", "v0.1.0"
	install(t, cfg, old)
	tok, _ := token(t, c)
	install(t, cfg, baseOptions())
	d := getDeployment(t, c, names.OperatorName)
	require.Equal(t, "v0.2.0", d.Annotations[versionAnnotation])
	require.Equal(t, "registry.example.com/runnel/runnel-operator:v0.2.0", d.Spec.Template.Spec.Containers[0].Image)
	tok2, _ := token(t, c)
	require.Equal(t, tok, tok2)

	// A development build never refuses, but says so.
	dev := baseOptions()
	dev.Version, dev.Tag = "dev", "dev"
	out := install(t, cfg, dev)
	require.Contains(t, out, "warning")
	require.Contains(t, out, "v0.2.0")
}

func TestInstallStorageGCS(t *testing.T) {
	cfg, c := envtest.Start(t)
	opt := baseOptions()
	opt.DevMinIO = false
	opt.GCSBucket = "my-bucket"
	install(t, cfg, opt)

	var cm corev1.ConfigMap
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: "runnel-storage"}, &cm))
	require.Equal(t, map[string]string{"bucket": "my-bucket"}, cm.Data)
	co := getDeployment(t, c, names.CoordinatorName).Spec.Template.Spec.Containers[0]
	require.Contains(t, co.Args, "--gcs-bucket=$(GCS_BUCKET)")
	for _, a := range co.Args {
		require.False(t, strings.HasPrefix(a, "--s3-"), a)
	}
	require.Equal(t, "registry.example.com/runnel/runnel-coordinator:v0.2.0", co.Image)
	var s corev1.Secret
	err := c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: "runnel-storage"}, &s)
	require.True(t, apierrors.IsNotFound(err), "GCS needs no storage Secret: %v", err)
	var minio appsv1.Deployment
	err = c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: "minio"}, &minio)
	require.True(t, apierrors.IsNotFound(err), "%v", err)
}

func TestInstallStorageS3(t *testing.T) {
	cfg, c := envtest.Start(t)
	opt := baseOptions()
	opt.DevMinIO = false
	opt.S3Bucket, opt.S3Region, opt.S3Endpoint, opt.S3PathStyle = "b", "eu-west-1", "https://s3.example.com", true
	opt.S3AccessKeyID, opt.S3SecretAccessKey = "AKIDEXAMPLE", "very-secret-key"
	out := install(t, cfg, opt)
	require.NotContains(t, out, "very-secret-key")
	require.NotContains(t, out, "AKIDEXAMPLE")

	var cm corev1.ConfigMap
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: "runnel-storage"}, &cm))
	require.Equal(t, map[string]string{"endpoint": "https://s3.example.com", "bucket": "b", "region": "eu-west-1", "pathStyle": "true"}, cm.Data)
	var s corev1.Secret
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: "runnel-storage"}, &s))
	require.Equal(t, "AKIDEXAMPLE", string(s.Data["accessKeyID"]))
	require.Equal(t, "very-secret-key", string(s.Data["secretAccessKey"]))
	require.Contains(t, getDeployment(t, c, names.CoordinatorName).Spec.Template.Spec.Containers[0].Args, "--s3-bucket=$(S3_BUCKET)")
}

func TestInstallRequiresExplicitContext(t *testing.T) {
	cfg, c := envtest.Start(t)
	kc := envtest.WriteKubeconfig(t, cfg)

	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"--kubeconfig", kc, "--dev-minio", "--wait", "0"},
		strings.NewReader("y\n"), &stdout, &stderr, noEnv, func(any) bool { return false })
	require.Equal(t, 1, code, "stdout: %s\nstderr: %s", stdout.String(), stderr.String())
	require.Contains(t, stdout.String(), "Installing into context envtest (cluster "+cfg.Host+")")
	require.Contains(t, stderr.String(), "--yes")
	var d appsv1.Deployment
	err := c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: names.OperatorName}, &d)
	require.True(t, apierrors.IsNotFound(err), "nothing is applied: %v", err)

	// On a terminal, anything but "y" refuses too.
	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{"--kubeconfig", kc, "--dev-minio", "--wait", "0"},
		strings.NewReader("n\n"), &stdout, &stderr, noEnv, func(any) bool { return true })
	require.Equal(t, 1, code, "stderr: %s", stderr.String())
	err = c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: names.OperatorName}, &d)
	require.True(t, apierrors.IsNotFound(err), "nothing is applied: %v", err)

	// "y" on a terminal installs.
	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{"--kubeconfig", kc, "--dev-minio", "--wait", "0"},
		strings.NewReader("y\n"), &stdout, &stderr, noEnv, func(any) bool { return true })
	require.Equal(t, 0, code, "stderr: %s", stderr.String())
	require.Contains(t, stdout.String(), "runnel console --context envtest")
}

func TestInstallCommandExplicitContext(t *testing.T) {
	cfg, c := envtest.Start(t)
	kc := envtest.WriteKubeconfig(t, cfg)
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"--kubeconfig", kc, "--context", "envtest", "--dev-minio", "--wait", "0", "--registry", "", "--tag", "t1"},
		strings.NewReader(""), &stdout, &stderr, noEnv, func(any) bool { return false })
	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout.String(), stderr.String())
	require.Equal(t, "runnel-operator:t1", getDeployment(t, c, names.OperatorName).Spec.Template.Spec.Containers[0].Image)
	require.Equal(t, "dev", getDeployment(t, c, names.OperatorName).Annotations[versionAnnotation], "a test binary is a development build")
	require.Contains(t, stdout.String(), "runnel console --context envtest")
}

func TestCommandUsageErrors(t *testing.T) {
	never := func(any) bool { t.Fatal("no terminal check before the flags are valid"); return false }
	cases := map[string][]string{
		"no storage":       {"--kubeconfig", "/nonexistent", "--context", "x"},
		"two storages":     {"--kubeconfig", "/nonexistent", "--context", "x", "--dev-minio", "--gcs-bucket", "b"},
		"s3 without creds": {"--kubeconfig", "/nonexistent", "--context", "x", "--s3-bucket", "b", "--s3-region", "r"},
		"s3 flag alone":    {"--kubeconfig", "/nonexistent", "--context", "x", "--dev-minio", "--s3-region", "r"},
		"bad pull policy":  {"--kubeconfig", "/nonexistent", "--context", "x", "--dev-minio", "--image-pull-policy", "Sometimes"},
		"bad tag":          {"--kubeconfig", "/nonexistent", "--context", "x", "--dev-minio", "--tag", "a b"},
		"persistent alone": {"--kubeconfig", "/nonexistent", "--context", "x", "--gcs-bucket", "b", "--dev-minio-persistent"},
		"stray argument":   {"--kubeconfig", "/nonexistent", "--context", "x", "--dev-minio", "extra"},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := run(context.Background(), args, strings.NewReader(""), &stdout, &stderr, noEnv, never)
			require.Equal(t, 2, code, "stderr: %s", stderr.String())
		})
	}
}

func TestCheckVersion(t *testing.T) {
	cases := []struct {
		installed, cli string
		refuse, warn   bool
	}{
		{"", "v0.1.0", false, false},
		{"v0.1.0", "v0.2.0", false, false},
		{"v0.2.0", "v0.2.0", false, false},
		{"v0.3.0", "v0.2.0", true, false},
		{"v0.2.1", "v0.2.0", true, false},
		{"v0.2.0", "v0.2.0-rc.1", true, false},
		{"v0.2.0", "dev", false, true},
		{"dev", "v0.2.0", false, false},
		{"dev", "dev", false, false},
	}
	for _, tc := range cases {
		var out bytes.Buffer
		err := checkVersion(tc.installed, tc.cli, &out)
		require.Equal(t, tc.refuse, err != nil, "%s over %s: %v", tc.cli, tc.installed, err)
		require.Equal(t, tc.warn, strings.Contains(out.String(), "warning"), "%s over %s: %s", tc.cli, tc.installed, out.String())
	}
}

func TestVersionOf(t *testing.T) {
	require.Equal(t, "v1.2.3", versionOf("v1.2.3"))
	require.Equal(t, "v1.2.3-rc.1", versionOf("v1.2.3-rc.1"))
	require.Equal(t, "dev", versionOf("(devel)"))
	require.Equal(t, "dev", versionOf(""))
	require.Equal(t, "dev", versionOf("v0.0.0-20261207105800-abcdefabcdef"))
	require.Equal(t, "dev", versionOf("v1.2.4-0.20261207105800-abcdefabcdef"))
	require.Equal(t, "dev", versionOf("v1.2.3+dirty"))
}

func TestImageTag(t *testing.T) {
	for _, tc := range []struct {
		version, tag string
		ok           bool
	}{
		{"v0.1.0", "0.1.0", true},
		{"v0.2.0-rc1", "0.2.0-rc1", true},
		{"dev", "", false},
		{"", "", false},
	} {
		tag, ok := ImageTag(tc.version)
		require.Equal(t, tc.tag, tag, "%q", tc.version)
		require.Equal(t, tc.ok, ok, "%q", tc.version)
	}
}

// The advice in errors names the user's own cluster, as it always has, unless
// the install is of the local one.
func TestLocalAdvice(t *testing.T) {
	u := &unstructured.Unstructured{Object: map[string]any{"kind": "Service", "metadata": map[string]any{"name": "s", "namespace": "n"}}}
	require.EqualError(t, conflictError(u, errors.New("conflict"), false),
		"apply Service n/s: conflict\nanother tool (kubectl apply?) owns these fields; run `runnel install --force-conflicts` once to take them over")
	err := conflictError(u, errors.New("conflict"), true)
	require.ErrorContains(t, err, "apply Service n/s: conflict\n")
	require.ErrorContains(t, err, "`runnel up`")
	require.NotContains(t, err.Error(), "runnel install")
	require.NotContains(t, err.Error(), "--force-conflicts")

	kube := fake.NewClientset()
	wait := func(local bool) error {
		return waitAvailable(context.Background(), kube, []string{"runnel-operator"}, time.Millisecond, local, io.Discard)
	}
	require.ErrorContains(t, wait(false), "Deployment runnel-system/runnel-operator is not available after 1ms: not found")
	require.True(t, strings.HasSuffix(wait(false).Error(), "; see `kubectl -n runnel-system get pods,events`"), wait(false))
	require.True(t, strings.HasSuffix(wait(true).Error(), "; see `runnel status`, and run `runnel up` again to go on waiting"), wait(true))
	require.NotContains(t, wait(true).Error(), "kubectl")

	require.Equal(t, "runnel install", InstallCommand(false))
	require.Equal(t, "runnel up", InstallCommand(true))
}

// The default of --tag names images that were published: 0.1.0 for v0.1.0.
func TestTagFlagDefault(t *testing.T) {
	require.Equal(t, "0.1.0", defaultTag("v0.1.0"))
	require.Equal(t, "dev", defaultTag("dev"))

	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"--help"}, strings.NewReader(""), &stdout, &stderr, noEnv, func(any) bool { return false })
	require.Equal(t, 0, code)
	require.Contains(t, stdout.String(), `without the leading v (default "dev")`)
}

func TestImageReference(t *testing.T) {
	require.Equal(t, "ghcr.io/runnel-stream/runnel-shim:v1", image("ghcr.io/runnel-stream", "runnel-shim", "v1"))
	require.Equal(t, "runnel-shim:v1", image("", "runnel-shim", "v1"))
	require.Equal(t, "localhost:5000/runnel-shim:v1", image("localhost:5000/", "runnel-shim", "v1"))
}

// The embedded manifests match deploy/ (also checked by make
// manifests-check); without kubectl the test cannot render them.
func TestEmbeddedManifestsFresh(t *testing.T) {
	if _, err := exec.LookPath("kubectl"); err != nil {
		t.Skip("kubectl not found: cannot render deploy/ to check internal/install/manifests")
	}
	root, err := envtest.RepoRoot()
	require.NoError(t, err)
	fresh, err := manifestgen.Render(root)
	require.NoError(t, err)
	stale, err := manifestgen.Stale(root, fresh)
	require.NoError(t, err)
	require.Empty(t, stale, "run `make install-manifests`")
}

func mustRead(t *testing.T, name string) []byte {
	t.Helper()
	b, err := manifests.ReadFile(name)
	require.NoError(t, err)
	return b
}

func noEnv(string) string { return "" }

func coordinatorStorage(t *testing.T, c client.Client) string {
	t.Helper()
	a := getDeployment(t, c, names.CoordinatorName).Spec.Template.Annotations[storageAnnotation]
	require.NotEmpty(t, a)
	return a
}

// The coordinator reads its storage at pod start: every change of the
// storage ConfigMap or Secret changes its pod template, so it rolls.
func TestInstallStorageChangeRollsCoordinator(t *testing.T) {
	cfg, c := envtest.Start(t)
	install(t, cfg, baseOptions())
	dev := coordinatorStorage(t, c)

	out := install(t, cfg, baseOptions())
	require.Contains(t, out, "already up to date")
	require.Equal(t, dev, coordinatorStorage(t, c))
	again := baseOptions()
	again.Reapply = true
	install(t, cfg, again)
	require.Equal(t, dev, coordinatorStorage(t, c), "an unchanged reapply does not roll the coordinator")

	s3 := baseOptions()
	s3.DevMinIO = false
	s3.S3Bucket, s3.S3Region, s3.S3Endpoint = "b", "eu-west-1", "https://s3.example.com"
	s3.S3AccessKeyID, s3.S3SecretAccessKey = "AKID1", "secret-1"
	install(t, cfg, s3)
	first := coordinatorStorage(t, c)
	require.NotEqual(t, dev, first)
	require.NotContains(t, first, "secret-1")

	// New credentials alone: the same manifests, so --reapply.
	s3.S3AccessKeyID, s3.S3SecretAccessKey = "AKID2", "secret-2"
	s3.Reapply = true
	install(t, cfg, s3)
	second := coordinatorStorage(t, c)
	require.NotEqual(t, first, second)

	s3.S3Region = "eu-central-1"
	s3.Reapply = false
	install(t, cfg, s3)
	require.NotEqual(t, second, coordinatorStorage(t, c))
	third := coordinatorStorage(t, c)

	gcs := baseOptions()
	gcs.DevMinIO = false
	gcs.GCSBucket = "g1"
	install(t, cfg, gcs)
	g1 := coordinatorStorage(t, c)
	require.NotEqual(t, third, g1)
	gcs.GCSBucket = "g2"
	install(t, cfg, gcs)
	require.NotEqual(t, g1, coordinatorStorage(t, c))
}

// One digest cannot name the seven images: a digest tag is refused.
func TestValidateRejectsDigestTag(t *testing.T) {
	opt := baseOptions()
	opt.Tag = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	err := opt.Validate()
	require.Error(t, err)
	require.Contains(t, err.Error(), "--tag must be a tag; one digest cannot name seven different images")
	opt.Tag = "sha256:abc"
	require.Error(t, opt.Validate())
	opt.Tag = "v1.2.3"
	require.NoError(t, opt.Validate())
}

// The downgrade guard reads every Deployment's version, not only the
// operator's.
func TestInstallRefusesDowngradeFromConsole(t *testing.T) {
	cfg, c := envtest.Start(t)
	ctx := context.Background()
	require.NoError(t, c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SystemNamespace}}))
	labels := map[string]string{"app": "x"}
	require.NoError(t, c.Create(ctx, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "runnel-console", Namespace: names.SystemNamespace,
			Annotations: map[string]string{versionAnnotation: "v0.9.0"}},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "x"}}},
			},
		},
	}))
	var out bytes.Buffer
	err := Install(ctx, cfg, baseOptions(), &out)
	require.Error(t, err)
	require.Contains(t, err.Error(), "v0.9.0")
	require.Contains(t, err.Error(), "v0.2.0")
	var d appsv1.Deployment
	err = c.Get(ctx, types.NamespacedName{Namespace: names.SystemNamespace, Name: names.OperatorName}, &d)
	require.True(t, apierrors.IsNotFound(err), "nothing is applied: %v", err)
}

func TestInstalledVersionIsHighest(t *testing.T) {
	dep := func(v string) *appsv1.Deployment {
		return &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{versionAnnotation: v}}}
	}
	require.Equal(t, "", installedVersion(map[string]*appsv1.Deployment{}))
	require.Equal(t, "v0.3.0", installedVersion(map[string]*appsv1.Deployment{
		names.OperatorName: dep("v0.1.0"), names.CoordinatorName: dep("v0.3.0"), "runnel-console": dep("dev"),
	}))
	require.Equal(t, "dev", installedVersion(map[string]*appsv1.Deployment{"runnel-console": dep("dev")}))
}

// podSpec is the pod template's spec of the Deployment name in objs.
func podSpec(t *testing.T, objs []*unstructured.Unstructured, name string) corev1.PodSpec {
	t.Helper()
	for _, u := range objs {
		if u.GetKind() != "Deployment" || u.GetName() != name {
			continue
		}
		var d appsv1.Deployment
		require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &d))
		return d.Spec.Template.Spec
	}
	t.Fatalf("no Deployment %s", name)
	return corev1.PodSpec{}
}

func TestRenderSystemPlacement(t *testing.T) {
	sel := map[string]string{"runnel.stream/system": "true"}
	tols := []corev1.Toleration{
		{Key: "runnel.stream/system", Operator: corev1.TolerationOpEqual, Value: "true", Effect: corev1.TaintEffectNoSchedule},
		{Key: "k", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
	}
	gcs := baseOptions()
	gcs.DevMinIO, gcs.GCSBucket = false, "b"
	for name, opt := range map[string]Options{"dev-minio": baseOptions(), "gcs": gcs} {
		t.Run(name, func(t *testing.T) {
			opt.SystemNodeSelector = []string{"runnel.stream/system=true"}
			opt.SystemTolerations = []string{"runnel.stream/system=true:NoSchedule", "k:NoExecute"}
			require.NoError(t, opt.Validate())
			objs, err := render(opt)
			require.NoError(t, err)
			placed := []string{names.OperatorName, names.CoordinatorName, consoleName}
			if opt.DevMinIO {
				placed = append(placed, "minio")
			}
			for _, d := range placed {
				ps := podSpec(t, objs, d)
				require.Equal(t, sel, ps.NodeSelector, d)
				require.Equal(t, tols, ps.Tolerations, d)
			}
			args := podSpec(t, objs, consoleName).Containers[0].Args
			require.Contains(t, args, "--applier-node-selector=runnel.stream/system=true")
			require.Contains(t, args, "--applier-toleration=runnel.stream/system=true:NoSchedule")
			require.Contains(t, args, "--applier-toleration=k:NoExecute")
		})
	}
}

// No placement flags: the rendered objects are exactly the embedded ones
// with the images rewritten.
func TestRenderNoPlacement(t *testing.T) {
	objs, err := render(baseOptions())
	require.NoError(t, err)
	for _, d := range []string{names.OperatorName, names.CoordinatorName, consoleName, "minio"} {
		ps := podSpec(t, objs, d)
		require.Nil(t, ps.NodeSelector, d)
		require.Nil(t, ps.Tolerations, d)
		for _, a := range ps.Containers[0].Args {
			require.NotContains(t, a, "--applier-node-selector", d)
			require.NotContains(t, a, "--applier-toleration", d)
		}
	}
}

func TestValidateSystemPlacement(t *testing.T) {
	for _, c := range []struct{ sel, tol []string }{
		{sel: []string{"novalue"}},
		{sel: []string{"bad key!=x"}},
		{sel: []string{"k=a", "k=b"}},
		{tol: []string{"a=b:Sometimes"}},
		{tol: []string{"k:NoSchedule", "k:NoSchedule"}},
	} {
		opt := baseOptions()
		opt.SystemNodeSelector, opt.SystemTolerations = c.sel, c.tol
		err := opt.Validate()
		require.Error(t, err, "%q %q", c.sel, c.tol)
		if c.sel != nil {
			require.Contains(t, err.Error(), "--system-node-selector")
			require.Contains(t, err.Error(), c.sel[len(c.sel)-1])
		} else {
			require.Contains(t, err.Error(), "--system-toleration")
			require.Contains(t, err.Error(), c.tol[len(c.tol)-1])
		}
	}
	opt := baseOptions()
	opt.SystemNodeSelector = []string{"a.b/c=d"}
	opt.SystemTolerations = []string{"k:NoSchedule"}
	require.NoError(t, opt.Validate())
}

func TestCommandPlacementFlags(t *testing.T) {
	never := func(any) bool { t.Fatal("no terminal check before the flags are valid"); return false }
	for name, args := range map[string][]string{
		"bad selector":   {"--system-node-selector", "novalue"},
		"bad toleration": {"--system-toleration", "a=b:Sometimes"},
	} {
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), append([]string{"--kubeconfig", "/nonexistent", "--context", "x", "--dev-minio"}, args...),
			strings.NewReader(""), &stdout, &stderr, noEnv, never)
		require.Equal(t, 2, code, name)
		require.Contains(t, stderr.String(), args[0], name)
		require.Contains(t, stderr.String(), args[1], name)
	}
}

// The console's args that install renders, parsed as the console parses
// its flags, give back the system placement: sorted, canonical, complete.
func TestRenderedApplierArgsParse(t *testing.T) {
	opt := baseOptions()
	opt.SystemNodeSelector = []string{"z=1", "runnel.stream/system=true"}
	opt.SystemTolerations = []string{"runnel.stream/system=true:NoSchedule", "k:NoExecute"}
	objs, err := render(opt)
	require.NoError(t, err)
	var placed []string
	for _, a := range podSpec(t, objs, consoleName).Containers[0].Args {
		if strings.HasPrefix(a, "--"+placement.ApplierSelectorFlag+"=") || strings.HasPrefix(a, "--"+placement.ApplierTolerationFlag+"=") {
			placed = append(placed, a)
		}
	}
	require.Equal(t, []string{
		"--applier-node-selector=runnel.stream/system=true",
		"--applier-node-selector=z=1",
		"--applier-toleration=runnel.stream/system=true:NoSchedule",
		"--applier-toleration=k:NoExecute",
	}, placed)
	fs := flag.NewFlagSet("console", flag.ContinueOnError)
	f := placement.AddFlags(fs, placement.ApplierSelectorFlag, placement.ApplierTolerationFlag, "the applier")
	require.NoError(t, fs.Parse(placed))
	sel, tols, err := f.Parse()
	require.NoError(t, err)
	require.Equal(t, map[string]string{"z": "1", "runnel.stream/system": "true"}, sel)
	require.Equal(t, []corev1.Toleration{
		{Key: "runnel.stream/system", Operator: corev1.TolerationOpEqual, Value: "true", Effect: corev1.TaintEffectNoSchedule},
		{Key: "k", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
	}, tols)
}

func coordinatorReplicas(t *testing.T, objs []*unstructured.Unstructured) int64 {
	t.Helper()
	for _, u := range objs {
		if u.GetKind() == "Deployment" && u.GetName() == names.CoordinatorName {
			v, ok, err := unstructured.NestedFieldNoCopy(u.Object, "spec", "replicas")
			require.NoError(t, err)
			require.True(t, ok, "no spec.replicas")
			switch n := v.(type) {
			case int64:
				return n
			case float64:
				return int64(n)
			}
			t.Fatalf("spec.replicas is %T", v)
		}
	}
	t.Fatal("no coordinator Deployment")
	return 0
}

func TestRenderCoordinatorReplicas(t *testing.T) {
	gcs := baseOptions()
	gcs.DevMinIO, gcs.GCSBucket = false, "b"
	for name, opt := range map[string]Options{"base": baseOptions(), "gcs": gcs} {
		t.Run(name, func(t *testing.T) {
			unset, err := render(opt)
			require.NoError(t, err)
			require.Equal(t, int64(2), coordinatorReplicas(t, unset))

			opt.CoordinatorReplicas = 1
			require.NoError(t, opt.Validate())
			objs, err := render(opt)
			require.NoError(t, err)
			require.Equal(t, int64(1), coordinatorReplicas(t, objs))
			// Only the coordinator changes.
			for i, u := range objs {
				if u.GetKind() == "Deployment" && u.GetName() == names.CoordinatorName {
					continue
				}
				require.Equal(t, unset[i].Object, u.Object, u.GetName())
			}
		})
	}
}

// Without the flag the rendered objects are byte-for-byte those of an
// install that never had it.
func TestRenderCoordinatorReplicasUnsetUnchanged(t *testing.T) {
	objs, err := render(baseOptions())
	require.NoError(t, err)
	opt := baseOptions()
	opt.CoordinatorReplicas = 0
	again, err := render(opt)
	require.NoError(t, err)
	h1, err := manifestHash(objs)
	require.NoError(t, err)
	h2, err := manifestHash(again)
	require.NoError(t, err)
	require.Equal(t, h1, h2)
	require.Equal(t, int64(2), coordinatorReplicas(t, again))
}

// coordinatorStrategy is spec.strategy of the coordinator Deployment in
// objs.
func coordinatorStrategy(t *testing.T, objs []*unstructured.Unstructured) map[string]any {
	t.Helper()
	for _, u := range objs {
		if u.GetKind() == "Deployment" && u.GetName() == names.CoordinatorName {
			s, ok, err := unstructured.NestedMap(u.Object, "spec", "strategy")
			require.NoError(t, err)
			require.True(t, ok, "no spec.strategy")
			return s
		}
	}
	t.Fatal("no coordinator Deployment")
	return nil
}

// With one replica the coordinator is replaced, not surged: a single small
// node has no room for a second pod while it rolls. Any other number keeps
// the manifest's strategy.
func TestRenderCoordinatorStrategy(t *testing.T) {
	gcs := baseOptions()
	gcs.DevMinIO, gcs.GCSBucket = false, "b"
	for name, opt := range map[string]Options{"base": baseOptions(), "gcs": gcs} {
		t.Run(name, func(t *testing.T) {
			unset, err := render(opt)
			require.NoError(t, err)
			manifest := coordinatorStrategy(t, unset)
			require.Equal(t, "RollingUpdate", manifest["type"])
			ru := manifest["rollingUpdate"].(map[string]any)
			require.EqualValues(t, 1, ru["maxSurge"])
			require.EqualValues(t, 0, ru["maxUnavailable"])

			one := opt
			one.CoordinatorReplicas = 1
			objs, err := render(one)
			require.NoError(t, err)
			s := coordinatorStrategy(t, objs)
			require.Equal(t, "RollingUpdate", s["type"])
			ru = s["rollingUpdate"].(map[string]any)
			require.EqualValues(t, 0, ru["maxSurge"])
			require.EqualValues(t, 1, ru["maxUnavailable"])
			require.Len(t, ru, 2)

			for _, n := range []int{2, 3, 10} {
				more := opt
				more.CoordinatorReplicas = n
				objs, err := render(more)
				require.NoError(t, err)
				require.Equal(t, manifest, coordinatorStrategy(t, objs), n)
			}
		})
	}
}

func TestValidateCoordinatorReplicas(t *testing.T) {
	for _, n := range []int{-1, 11} {
		opt := baseOptions()
		opt.CoordinatorReplicas = n
		err := opt.Validate()
		require.Error(t, err, n)
		require.Contains(t, err.Error(), "--coordinator-replicas")
	}
	for _, n := range []int{0, 1, 10} {
		opt := baseOptions()
		opt.CoordinatorReplicas = n
		require.NoError(t, opt.Validate(), n)
	}
}

func TestCommandCoordinatorReplicasFlag(t *testing.T) {
	never := func(any) bool { t.Fatal("no terminal check before the flags are valid"); return false }
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"--kubeconfig", "/nonexistent", "--context", "x", "--dev-minio", "--coordinator-replicas", "11"},
		strings.NewReader(""), &stdout, &stderr, noEnv, never)
	require.Equal(t, 2, code)
	require.Contains(t, stderr.String(), "--coordinator-replicas")
}

// The flag reaches the cluster, and a later install without it puts the
// manifest's 2 back: the flag must be given on every install.
func TestInstallCoordinatorReplicas(t *testing.T) {
	cfg, c := envtest.Start(t)
	opt := baseOptions()
	opt.CoordinatorReplicas = 1
	install(t, cfg, opt)
	d := getDeployment(t, c, names.CoordinatorName)
	require.Equal(t, int32(1), *d.Spec.Replicas)
	require.Equal(t, "0", d.Spec.Strategy.RollingUpdate.MaxSurge.String())
	require.Equal(t, "1", d.Spec.Strategy.RollingUpdate.MaxUnavailable.String())
	install(t, cfg, baseOptions())
	d = getDeployment(t, c, names.CoordinatorName)
	require.Equal(t, int32(2), *d.Spec.Replicas)
	require.Equal(t, "1", d.Spec.Strategy.RollingUpdate.MaxSurge.String())
	require.Equal(t, "0", d.Spec.Strategy.RollingUpdate.MaxUnavailable.String())
}

// coordinatorContainer is the container "coordinator" of the coordinator
// Deployment in objs.
func coordinatorContainer(t *testing.T, objs []*unstructured.Unstructured) corev1.Container {
	t.Helper()
	for _, c := range podSpec(t, objs, names.CoordinatorName).Containers {
		if c.Name == "coordinator" {
			return c
		}
	}
	t.Fatal("no container coordinator")
	return corev1.Container{}
}

// requireMemoryLimitFollowsContainer checks that the coordinator's
// --memory-limit still comes from the container's own limits.memory, so a
// changed limit reaches the Go collector.
func requireMemoryLimitFollowsContainer(t *testing.T, c corev1.Container) {
	t.Helper()
	require.Contains(t, c.Args, "--memory-limit=$(MEMORY_LIMIT)")
	for _, e := range c.Env {
		if e.Name == "MEMORY_LIMIT" {
			require.NotNil(t, e.ValueFrom)
			require.NotNil(t, e.ValueFrom.ResourceFieldRef)
			require.Equal(t, "limits.memory", e.ValueFrom.ResourceFieldRef.Resource)
			require.Empty(t, e.ValueFrom.ResourceFieldRef.ContainerName)
			return
		}
	}
	t.Fatal("no MEMORY_LIMIT")
}

func TestRenderCoordinatorMemory(t *testing.T) {
	gcs := baseOptions()
	gcs.DevMinIO, gcs.GCSBucket = false, "b"
	for name, opt := range map[string]Options{"base": baseOptions(), "gcs": gcs} {
		t.Run(name, func(t *testing.T) {
			unset, err := render(opt)
			require.NoError(t, err)
			c := coordinatorContainer(t, unset)
			require.Equal(t, "768Mi", c.Resources.Requests.Memory().String())
			require.Equal(t, "2Gi", c.Resources.Limits.Memory().String())
			requireMemoryLimitFollowsContainer(t, c)

			opt.CoordinatorMemoryRequest, opt.CoordinatorMemoryLimit = "256Mi", "1Gi"
			require.NoError(t, opt.Validate())
			objs, err := render(opt)
			require.NoError(t, err)
			c = coordinatorContainer(t, objs)
			require.Equal(t, "256Mi", c.Resources.Requests.Memory().String())
			require.Equal(t, "1Gi", c.Resources.Limits.Memory().String())
			// The CPU request is kept.
			require.Equal(t, "250m", c.Resources.Requests.Cpu().String())
			requireMemoryLimitFollowsContainer(t, c)
			// Only the coordinator changes.
			for i, u := range objs {
				if u.GetKind() == "Deployment" && u.GetName() == names.CoordinatorName {
					continue
				}
				require.Equal(t, unset[i].Object, u.Object, u.GetName())
			}
		})
	}
}

// Each flag alone changes only its own value.
func TestRenderCoordinatorMemoryOne(t *testing.T) {
	opt := baseOptions()
	opt.CoordinatorMemoryRequest = "512Mi"
	require.NoError(t, opt.Validate())
	objs, err := render(opt)
	require.NoError(t, err)
	c := coordinatorContainer(t, objs)
	require.Equal(t, "512Mi", c.Resources.Requests.Memory().String())
	require.Equal(t, "2Gi", c.Resources.Limits.Memory().String())

	opt = baseOptions()
	opt.CoordinatorMemoryLimit = "3Gi"
	require.NoError(t, opt.Validate())
	objs, err = render(opt)
	require.NoError(t, err)
	c = coordinatorContainer(t, objs)
	require.Equal(t, "768Mi", c.Resources.Requests.Memory().String())
	require.Equal(t, "3Gi", c.Resources.Limits.Memory().String())
}

// Without the flags the rendered objects are byte-for-byte those of an
// install that never had them.
func TestRenderCoordinatorMemoryUnsetUnchanged(t *testing.T) {
	objs, err := render(baseOptions())
	require.NoError(t, err)
	opt := baseOptions()
	opt.CoordinatorMemoryRequest, opt.CoordinatorMemoryLimit = "", ""
	again, err := render(opt)
	require.NoError(t, err)
	h1, err := manifestHash(objs)
	require.NoError(t, err)
	h2, err := manifestHash(again)
	require.NoError(t, err)
	require.Equal(t, h1, h2)
	b1, err := json.Marshal(objs)
	require.NoError(t, err)
	b2, err := json.Marshal(again)
	require.NoError(t, err)
	require.Equal(t, string(b1), string(b2))
}

func TestValidateCoordinatorMemory(t *testing.T) {
	for _, c := range []struct{ req, lim, want string }{
		{req: "lots", want: "--coordinator-memory-request"},
		{lim: "lots", want: "--coordinator-memory-limit"},
		{req: "-1Mi", want: "--coordinator-memory-request"},
		{req: "0", want: "--coordinator-memory-request"},
		{lim: "63Mi", req: "32Mi", want: "64Mi"},
		{req: "2Gi", lim: "1Gi", want: "above"},
		// Only the request: compared with the default limit, 2Gi.
		{req: "3Gi", want: "2Gi"},
		// Only a limit below the default request, 768Mi.
		{lim: "512Mi", want: "--coordinator-memory-request"},
	} {
		opt := baseOptions()
		opt.CoordinatorMemoryRequest, opt.CoordinatorMemoryLimit = c.req, c.lim
		err := opt.Validate()
		require.Error(t, err, c)
		require.Contains(t, err.Error(), c.want, c)
	}
	// The request-below-default-request case tells the user what to do.
	opt := baseOptions()
	opt.CoordinatorMemoryLimit = "512Mi"
	err := opt.Validate()
	require.Error(t, err)
	require.Contains(t, err.Error(), "768Mi")
	require.Contains(t, err.Error(), "also")

	for _, c := range []struct{ req, lim string }{
		{},
		{req: "256Mi", lim: "1Gi"},
		{req: "1Gi", lim: "1Gi"},
		{req: "2Gi"},
		{lim: "768Mi"},
		{lim: "4Gi"},
		{req: "64Mi", lim: "64Mi"},
		{req: "100M", lim: "1G"},
	} {
		opt := baseOptions()
		opt.CoordinatorMemoryRequest, opt.CoordinatorMemoryLimit = c.req, c.lim
		require.NoError(t, opt.Validate(), c)
	}
}

func TestCommandCoordinatorMemoryFlags(t *testing.T) {
	never := func(any) bool { t.Fatal("no terminal check before the flags are valid"); return false }
	for _, args := range [][]string{
		{"--coordinator-memory-request", "lots"},
		{"--coordinator-memory-limit", "1Gi", "--coordinator-memory-request", "2Gi"},
	} {
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), append([]string{"--kubeconfig", "/nonexistent", "--context", "x", "--dev-minio"}, args...),
			strings.NewReader(""), &stdout, &stderr, noEnv, never)
		require.Equal(t, 2, code, args)
		require.Contains(t, stderr.String(), "--coordinator-memory-", args)
	}
}

// The flags reach the cluster, and a later install without them puts the
// manifest's values back.
func TestInstallCoordinatorMemory(t *testing.T) {
	cfg, c := envtest.Start(t)
	opt := baseOptions()
	opt.CoordinatorMemoryRequest, opt.CoordinatorMemoryLimit = "256Mi", "1Gi"
	install(t, cfg, opt)
	res := getDeployment(t, c, names.CoordinatorName).Spec.Template.Spec.Containers[0].Resources
	require.Equal(t, "256Mi", res.Requests.Memory().String())
	require.Equal(t, "1Gi", res.Limits.Memory().String())
	install(t, cfg, baseOptions())
	res = getDeployment(t, c, names.CoordinatorName).Spec.Template.Spec.Containers[0].Resources
	require.Equal(t, "768Mi", res.Requests.Memory().String())
	require.Equal(t, "2Gi", res.Limits.Memory().String())
}

// operatorArgs are the arguments of the operator's container.
func operatorArgs(t *testing.T, objs []*unstructured.Unstructured) []string {
	t.Helper()
	for _, u := range objs {
		if u.GetKind() != "Deployment" || u.GetName() != names.OperatorName {
			continue
		}
		var d appsv1.Deployment
		require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &d))
		require.Len(t, d.Spec.Template.Spec.Containers, 1)
		return d.Spec.Template.Spec.Containers[0].Args
	}
	t.Fatal("no operator Deployment")
	return nil
}

func TestRenderPullDeadline(t *testing.T) {
	gcs := baseOptions()
	gcs.DevMinIO, gcs.GCSBucket = false, "b"
	for name, opt := range map[string]Options{"base": baseOptions(), "gcs": gcs} {
		t.Run(name, func(t *testing.T) {
			// Without the flag the arguments are the manifest's.
			base, err := decodeFile("manifests/base.yaml")
			require.NoError(t, err)
			want := operatorArgs(t, base)
			for i, a := range want {
				want[i] = strings.Replace(a, "runnel-shim:dev", "registry.example.com/runnel/runnel-shim:v0.2.0", 1)
			}
			unset, err := render(opt)
			require.NoError(t, err)
			require.Equal(t, want, operatorArgs(t, unset))
			require.NotContains(t, strings.Join(want, " "), "--pull-deadline")

			opt.PullDeadline = "30m"
			require.NoError(t, opt.Validate())
			objs, err := render(opt)
			require.NoError(t, err)
			require.Equal(t, append(want, "--pull-deadline=30m"), operatorArgs(t, objs))
			// Only the operator changes.
			require.Len(t, objs, len(unset))
			for i, u := range objs {
				if u.GetKind() == "Deployment" && u.GetName() == names.OperatorName {
					continue
				}
				require.Equal(t, unset[i].Object, u.Object, u.GetName())
			}
		})
	}
}

func TestValidatePullDeadline(t *testing.T) {
	for _, d := range []string{"soon", "10", "0", "0s", "-5m", "59s", " 5m"} {
		opt := baseOptions()
		opt.PullDeadline = d
		require.ErrorContains(t, opt.Validate(), "--pull-deadline", d)
	}
	for _, d := range []string{"", "1m", "60s", "1h30m"} {
		opt := baseOptions()
		opt.PullDeadline = d
		require.NoError(t, opt.Validate(), d)
	}
}

func TestCommandPullDeadlineFlag(t *testing.T) {
	never := func(any) bool { t.Fatal("no terminal check before the flags are valid"); return false }
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"--kubeconfig", "/nonexistent", "--context", "x", "--dev-minio", "--pull-deadline", "30s"},
		strings.NewReader(""), &stdout, &stderr, noEnv, never)
	require.Equal(t, 2, code)
	require.Contains(t, stderr.String(), "--pull-deadline 30s: give at least 1m")
}

// The flag reaches the cluster, and a later install without it puts the
// operator's own default back.
func TestInstallPullDeadline(t *testing.T) {
	cfg, c := envtest.Start(t)
	args := func() []string {
		return getDeployment(t, c, names.OperatorName).Spec.Template.Spec.Containers[0].Args
	}
	opt := baseOptions()
	opt.PullDeadline = "30m"
	install(t, cfg, opt)
	require.Contains(t, args(), "--pull-deadline=30m")
	install(t, cfg, baseOptions())
	require.NotContains(t, strings.Join(args(), " "), "--pull-deadline")
}

func TestRenderImageMirror(t *testing.T) {
	gcs := baseOptions()
	gcs.DevMinIO, gcs.GCSBucket = false, "b"
	for name, opt := range map[string]Options{"base": baseOptions(), "gcs": gcs} {
		t.Run(name, func(t *testing.T) {
			unset, err := render(opt)
			require.NoError(t, err)
			want := operatorArgs(t, unset)
			require.NotContains(t, strings.Join(want, " "), "--image-mirror")

			opt.PullDeadline = "30m"
			opt.ImageMirrors = []string{"ghcr.io/runnel-stream=mirror.test/rills", "quay.io=mirror.test/quay"}
			require.NoError(t, opt.Validate())
			objs, err := render(opt)
			require.NoError(t, err)
			require.Equal(t, append(want, "--pull-deadline=30m", "--image-mirror=ghcr.io/runnel-stream=mirror.test/rills",
				"--image-mirror=quay.io=mirror.test/quay"), operatorArgs(t, objs))
			// Only the operator changes.
			require.Len(t, objs, len(unset))
			for i, u := range objs {
				if u.GetKind() == "Deployment" && u.GetName() == names.OperatorName {
					continue
				}
				require.Equal(t, unset[i].Object, u.Object, u.GetName())
			}
		})
	}
}

func TestCommandImageMirrorFlag(t *testing.T) {
	never := func(any) bool { t.Fatal("no terminal check before the flags are valid"); return false }
	for _, bad := range [][]string{{""}, {"ghcr.io/a"}, {"ghcr.io/a="}, {"ghcr.io/a:1=mirror.test/a"}, {"ghcr.io/a=https://mirror.test/a"},
		{"ghcr.io/a=mirror.test/a", "ghcr.io/a=mirror.test/b"}} {
		args := []string{"--kubeconfig", "/nonexistent", "--context", "x", "--dev-minio"}
		for _, v := range bad {
			args = append(args, "--image-mirror", v)
		}
		var stdout, stderr bytes.Buffer
		require.Equal(t, 2, run(context.Background(), args, strings.NewReader(""), &stdout, &stderr, noEnv, never), bad)
		require.Contains(t, stderr.String(), "--image-mirror", bad)
	}
}

// The flag reaches the cluster, and a later install without it leaves the
// operator without a mirror.
func TestInstallImageMirror(t *testing.T) {
	cfg, c := envtest.Start(t)
	args := func() []string {
		return getDeployment(t, c, names.OperatorName).Spec.Template.Spec.Containers[0].Args
	}
	opt := baseOptions()
	opt.ImageMirrors = []string{"ghcr.io/runnel-stream=mirror.test/rills"}
	install(t, cfg, opt)
	require.Contains(t, args(), "--image-mirror=ghcr.io/runnel-stream=mirror.test/rills")
	install(t, cfg, baseOptions())
	require.NotContains(t, strings.Join(args(), " "), "--image-mirror")
}

// fakeRills is a registry.Resolver for the starter rills: every
// reference under the starter URL resolves to an image whose descriptor
// names the repository and the tag, unless err is set, which every call
// returns.
type fakeRills struct {
	err error

	mu   sync.Mutex
	refs []string
}

func (f *fakeRills) Resolve(_ context.Context, ref string, _ [][]byte) (*pipeline.ImageInfo, error) {
	f.mu.Lock()
	f.refs = append(f.refs, ref)
	f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	repo, tag, ok := strings.Cut(strings.TrimPrefix(ref, StarterURL+"/"), ":")
	if !ok {
		return nil, fmt.Errorf("unexpected reference %s", ref)
	}
	sum := sha256.Sum256([]byte(ref))
	return &pipeline.ImageInfo{
		Pinned:     StarterURL + "/" + repo + "@sha256:" + hex.EncodeToString(sum[:]),
		Entrypoint: []string{"/" + repo},
		Descriptor: &pipeline.Descriptor{Name: repo, Version: tag, Category: "transform"},
	}, nil
}

func (f *fakeRills) Repositories(context.Context, string, []byte) ([]string, error) {
	return nil, errors.New("fakeRills: Repositories not expected")
}

func (f *fakeRills) Tags(context.Context, string, []byte) ([]string, error) {
	return nil, errors.New("fakeRills: Tags not expected")
}

// Tests never reach a real registry: the starter-rill step of every
// Install resolves with a fake that fails, unless the test calls useRills.
func init() {
	rillResolver = func() registry.Resolver { return &fakeRills{err: errors.New("no registry in tests")} }
}

// useRills makes Install resolve the starter rills with f for the test.
func useRills(t *testing.T, f *fakeRills) {
	t.Helper()
	old := rillResolver
	rillResolver = func() registry.Resolver { return f }
	t.Cleanup(func() { rillResolver = old })
}

func embeddedRills(t *testing.T) map[string]string {
	t.Helper()
	var m map[string]string
	require.NoError(t, json.Unmarshal(rillsJSON, &m))
	return m
}

func TestInstallStarterRills(t *testing.T) {
	cfg, c := envtest.Start(t)
	f := &fakeRills{}
	useRills(t, f)
	out := install(t, cfg, baseOptions())

	want := embeddedRills(t)
	var reg v1alpha1.RillRegistry
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: StarterRegistry}, &reg))
	require.Equal(t, "ghcr.io/runnel-stream", reg.Spec.URL)
	repos := slices.Sorted(maps.Keys(want))
	require.Equal(t, repos, reg.Spec.Repositories)
	require.Len(t, repos, 44)

	var list v1alpha1.RillList
	require.NoError(t, c.List(context.Background(), &list))
	got := map[string]string{}
	for _, r := range list.Items {
		require.Len(t, r.Spec.Versions, 1, r.Name)
		require.Equal(t, StarterRegistry, r.Spec.Registry, r.Name)
		got[r.Name] = r.Spec.Versions[0].Version
	}
	basics := []string{"router", "devnull", "random", "inline", "mock"}
	require.Len(t, got, len(basics), "only the basics are installed: %v", got)
	for _, name := range basics {
		require.Equal(t, want[name], got[name], "rill %s", name)
		require.Contains(t, out, "installed rill "+name+"@"+want[name])
	}
	require.NotContains(t, out, "not installed")

	// Again (the fast path): nothing changes, no error.
	out = install(t, cfg, baseOptions())
	require.Contains(t, out, "already up to date")
	require.NotContains(t, out, "not installed")
	require.NoError(t, c.List(context.Background(), &list))
	require.Len(t, list.Items, len(basics))
}

func TestInstallRillsUnreachable(t *testing.T) {
	cfg, c := envtest.Start(t)
	kc := envtest.WriteKubeconfig(t, cfg)
	useRills(t, &fakeRills{err: errors.New("GET https://ghcr.io/v2/: dial tcp: lookup ghcr.io: no such host")})

	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"--kubeconfig", kc, "--context", "envtest", "--dev-minio", "--wait", "0"},
		strings.NewReader(""), &stdout, &stderr, noEnv, func(any) bool { return false })
	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout.String(), stderr.String())
	const line = "starter rills not installed: GET https://ghcr.io/v2/: dial tcp: lookup ghcr.io: no such host; " +
		"run 'runnel install' again later or install them from the console\n"
	require.Contains(t, stdout.String(), line)
	require.Equal(t, 1, strings.Count(stdout.String()+stderr.String(), "not installed"), "one warning line")
	require.Contains(t, stdout.String(), "runnel console --context envtest")

	var reg v1alpha1.RillRegistry
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: StarterRegistry}, &reg), "the registry is created all the same")
	require.Equal(t, StarterURL, reg.Spec.URL)
	var list v1alpha1.RillList
	require.NoError(t, c.List(context.Background(), &list))
	require.Empty(t, list.Items)
}

func TestInstallNoRills(t *testing.T) {
	cfg, c := envtest.Start(t)
	kc := envtest.WriteKubeconfig(t, cfg)
	f := &fakeRills{}
	useRills(t, f)

	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"--kubeconfig", kc, "--context", "envtest", "--dev-minio", "--wait", "0", "--no-rills"},
		strings.NewReader(""), &stdout, &stderr, noEnv, func(any) bool { return false })
	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout.String(), stderr.String())
	require.NotContains(t, stdout.String(), "installed rill")
	require.NotContains(t, stdout.String(), "starter rills")

	var regs v1alpha1.RillRegistryList
	require.NoError(t, c.List(context.Background(), &regs))
	require.Empty(t, regs.Items)
	var list v1alpha1.RillList
	require.NoError(t, c.List(context.Background(), &list))
	require.Empty(t, list.Items)
	require.Empty(t, f.refs, "no registry is contacted")
}

// TestStarterRillsFresh fails when rills.json differs from the descriptors
// under rills/: run `go generate ./internal/install`.
func TestStarterRillsFresh(t *testing.T) {
	root, err := envtest.RepoRoot()
	require.NoError(t, err)
	fresh, err := rillsgen.Render(root)
	require.NoError(t, err)
	stale, err := rillsgen.Stale(root, fresh)
	require.NoError(t, err)
	require.False(t, stale, "internal/install/rills.json is stale: run `go generate ./internal/install`")
	require.Equal(t, string(fresh), string(rillsJSON), "the embedded file is the one on disk")
	for _, name := range starterBasics {
		require.Contains(t, embeddedRills(t), name, "a basic rill is a starter rill")
	}
}

// TestStarterRegistryKeepsUserRepositories: a repository a user added to
// the starter registry stays when a newer CLI adds its own.
func TestStarterRegistryKeepsUserRepositories(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()
	require.NoError(t, c.Create(ctx, &v1alpha1.RillRegistry{
		ObjectMeta: metav1.ObjectMeta{Name: StarterRegistry},
		Spec:       v1alpha1.RillRegistrySpec{URL: StarterURL, Repositories: []string{"router", "zz-mine", "a-mine"}},
	}))
	reg, err := ensureStarterRegistry(ctx, c, []string{"devnull", "router"})
	require.NoError(t, err)
	want := []string{"a-mine", "devnull", "router", "zz-mine"}
	require.Equal(t, want, reg.Spec.Repositories)
	var got v1alpha1.RillRegistry
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: StarterRegistry}, &got))
	require.Equal(t, want, got.Spec.Repositories)

	before := got.ResourceVersion
	_, err = ensureStarterRegistry(ctx, c, []string{"router"})
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, types.NamespacedName{Name: StarterRegistry}, &got))
	require.Equal(t, before, got.ResourceVersion, "nothing new: no write")
}

// TestRenderNeverSetsNotifyTestFlag: `runnel install` has no free-form
// operator arguments, and with every option that changes the operator
// (placement, storage, registry, tag, pull policy) no object it renders
// carries the test-only flag that lifts the notifiers' address rules, in
// an arg, an env value or anywhere else.
func TestRenderNeverSetsNotifyTestFlag(t *testing.T) {
	gcs := baseOptions()
	gcs.DevMinIO, gcs.GCSBucket = false, "b"
	s3 := baseOptions()
	s3.DevMinIO, s3.S3Bucket, s3.S3Endpoint, s3.S3Region = false, "b", "https://s3.example.com", "eu-west-1"
	s3.S3AccessKeyID, s3.S3SecretAccessKey = "id", "secret"
	for name, opt := range map[string]Options{"dev-minio": baseOptions(), "gcs": gcs, "s3": s3} {
		opt.Registry, opt.Tag, opt.Version, opt.PullPolicy = "ghcr.io/example", "v9.9.9", "v9.9.9", "Always"
		opt.SystemNodeSelector = []string{"runnel.stream/system=true"}
		opt.SystemTolerations = []string{"runnel.stream/system=true:NoSchedule"}
		opt.CoordinatorReplicas = 3
		opt.CoordinatorMemoryRequest, opt.CoordinatorMemoryLimit = "1Gi", "3Gi"
		require.NoError(t, opt.Validate(), name)
		objs, err := render(opt)
		require.NoError(t, err, name)
		ops := 0
		for _, o := range objs {
			b, err := json.Marshal(o.Object)
			require.NoError(t, err)
			require.NotContains(t, string(b), names.NotifyAnyAddressFlag, "%s: %s %s", name, o.GetKind(), o.GetName())
			if o.GetKind() == "Deployment" && o.GetName() == names.OperatorName {
				ops++
			}
		}
		require.Equal(t, 1, ops, name)
	}
}

// minioObjects are the objects of objs that --dev-minio adds: all but
// those of the base.
func minioObjects(t *testing.T, objs []*unstructured.Unstructured) []*unstructured.Unstructured {
	t.Helper()
	base, err := decodeFile("manifests/base.yaml")
	require.NoError(t, err)
	require.Greater(t, len(objs), len(base))
	return objs[len(base):]
}

// Without the option the MinIO objects are exactly the embedded ones.
func TestRenderDevMinIODefaultUnchanged(t *testing.T) {
	objs, err := render(baseOptions())
	require.NoError(t, err)
	want, err := decodeFile("manifests/dev-minio.yaml")
	require.NoError(t, err)
	require.Equal(t, want, minioObjects(t, objs))
}

func TestRenderDevMinIOPersistent(t *testing.T) {
	opt := baseOptions()
	opt.DevMinIOPersistent = true
	require.NoError(t, opt.Validate())
	objs, err := render(opt)
	require.NoError(t, err)

	var claims []corev1.PersistentVolumeClaim
	var minio *appsv1.Deployment
	var others []*unstructured.Unstructured
	for _, u := range minioObjects(t, objs) {
		switch u.GetKind() {
		case "PersistentVolumeClaim":
			var c corev1.PersistentVolumeClaim
			require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &c))
			claims = append(claims, c)
		case "Deployment":
			minio = &appsv1.Deployment{}
			require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, minio))
		default:
			others = append(others, u)
		}
	}
	require.Len(t, claims, 1)
	require.Equal(t, "runnel-minio-data", claims[0].Name)
	require.Equal(t, names.SystemNamespace, claims[0].Namespace)
	require.Equal(t, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, claims[0].Spec.AccessModes)
	require.Equal(t, "10Gi", claims[0].Spec.Resources.Requests.Storage().String())
	require.Nil(t, claims[0].Spec.StorageClassName, "the cluster's default storage class")

	require.NotNil(t, minio)
	require.Equal(t, claims[0].Namespace, minio.Namespace)
	require.Equal(t, appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType}, minio.Spec.Strategy)
	require.Equal(t, []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{
		PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "runnel-minio-data"},
	}}}, minio.Spec.Template.Spec.Volumes)
	require.Equal(t, []corev1.VolumeMount{{Name: "data", MountPath: "/data"}}, minio.Spec.Template.Spec.Containers[0].VolumeMounts)

	// Everything else is as without the option.
	var plain []*unstructured.Unstructured
	def, err := decodeFile("manifests/dev-minio.yaml")
	require.NoError(t, err)
	for _, u := range def {
		if u.GetKind() != "Deployment" {
			plain = append(plain, u)
		}
	}
	require.Equal(t, plain, others)
}

func TestValidateDevMinIOPersistent(t *testing.T) {
	opt := baseOptions()
	opt.DevMinIO, opt.GCSBucket, opt.DevMinIOPersistent = false, "b", true
	require.ErrorContains(t, opt.Validate(), "--dev-minio-persistent goes with --dev-minio")
}

// Turning the option on over an install without it replaces the volume,
// turning it off again keeps the claim, and neither trips over fields the
// other left. The flag reaches the options through the command.
func TestInstallDevMinIOPersistent(t *testing.T) {
	cfg, c := envtest.Start(t)
	kc := envtest.WriteKubeconfig(t, cfg)
	claim := func() error {
		return c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: "runnel-minio-data"}, &corev1.PersistentVolumeClaim{})
	}
	volume := func(extra ...string) corev1.VolumeSource {
		t.Helper()
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), append([]string{"--kubeconfig", kc, "--context", "envtest", "--dev-minio", "--wait", "0", "--no-rills"}, extra...),
			strings.NewReader(""), &stdout, &stderr, noEnv, func(any) bool { return false })
		require.Equal(t, 0, code, stderr.String())
		vols := getDeployment(t, c, "minio").Spec.Template.Spec.Volumes
		require.Len(t, vols, 1)
		return vols[0].VolumeSource
	}

	require.NotNil(t, volume().EmptyDir)
	require.True(t, apierrors.IsNotFound(claim()))

	v := volume("--dev-minio-persistent")
	require.Nil(t, v.EmptyDir)
	require.Equal(t, "runnel-minio-data", v.PersistentVolumeClaim.ClaimName)
	require.NoError(t, claim())
	volume("--dev-minio-persistent", "--reapply")

	v = volume()
	require.NotNil(t, v.EmptyDir)
	require.Nil(t, v.PersistentVolumeClaim)
	require.NoError(t, claim(), "an install deletes nothing")
}

// --worker-node-selector: a DaemonSet of coordinators on the machines
// pipelines run on, each with a memory request equal to its limit, and the
// coordinator Deployment as the one base replica beside the operator.
func TestRenderWorkerCoordinators(t *testing.T) {
	gcs := baseOptions()
	gcs.DevMinIO, gcs.GCSBucket = false, "b"
	for name, opt := range map[string]Options{"dev-minio": baseOptions(), "gcs": gcs} {
		t.Run(name, func(t *testing.T) {
			opt.SystemNodeSelector = []string{"runnel.stream/system=true"}
			opt.SystemTolerations = []string{"runnel.stream/system=true:NoSchedule"}
			opt.WorkerNodeSelector = []string{"pool=spot"}
			opt.WorkerTolerations = []string{"spot=true:NoSchedule"}
			opt.CoordinatorMemoryLimit = "3Gi"
			opt.CoordinatorReplicas = 4 // the workers' number is the machines'
			require.NoError(t, opt.Validate())
			objs, err := render(opt)
			require.NoError(t, err)

			var ds appsv1.DaemonSet
			found := false
			for _, u := range objs {
				if u.GetKind() == "DaemonSet" {
					require.False(t, found, "one DaemonSet")
					found = true
					require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &ds))
				}
			}
			require.True(t, found)
			require.Equal(t, names.WorkerCoordinatorName, ds.Name)
			require.True(t, strings.HasPrefix(ds.Name+"-x", names.CoordinatorPodPrefix), "the Leases' policy wants the pods' names to begin so")
			require.Equal(t, names.SystemNamespace, ds.Namespace)
			require.Equal(t, opt.Version, ds.Annotations[versionAnnotation])
			sel := map[string]string{"app.kubernetes.io/name": names.CoordinatorName, names.LabelCoordinatorRole: "worker"}
			require.Equal(t, sel, ds.Spec.Selector.MatchLabels)
			for k, v := range sel {
				require.Equal(t, v, ds.Spec.Template.Labels[k], k)
			}
			require.Equal(t, 0, ds.Spec.UpdateStrategy.RollingUpdate.MaxSurge.IntValue(), "a full machine has no room for a second one")
			require.Equal(t, 1, ds.Spec.UpdateStrategy.RollingUpdate.MaxUnavailable.IntValue())
			ps := ds.Spec.Template.Spec
			require.Equal(t, map[string]string{"pool": "spot"}, ps.NodeSelector, "the workers' placement, not the system's")
			require.Equal(t, []corev1.Toleration{{Key: "spot", Operator: corev1.TolerationOpEqual, Value: "true", Effect: corev1.TaintEffectNoSchedule}}, ps.Tolerations)
			require.Equal(t, names.WorkerPriorityClass, ps.PriorityClassName, "it may evict pipeline pods")
			c := ps.Containers[0]
			require.Equal(t, "coordinator", c.Name)
			require.Equal(t, "3Gi", c.Resources.Limits.Memory().String())
			require.Equal(t, "3Gi", c.Resources.Requests.Memory().String(), "the request is the limit")
			require.NotContains(t, c.Args, "--base")
			require.Equal(t, opt.GCSBucket != "", slices.Contains(c.Args, "--gcs-bucket=$(GCS_BUCKET)"), "the same pod as the Deployment's")

			// The Deployment: the base replica, where the system pods are.
			var dep appsv1.Deployment
			for _, u := range objs {
				if u.GetKind() == "Deployment" && u.GetName() == names.CoordinatorName {
					require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &dep))
				}
			}
			require.EqualValues(t, 1, *dep.Spec.Replicas)
			require.Equal(t, 0, dep.Spec.Strategy.RollingUpdate.MaxSurge.IntValue())
			base := dep.Spec.Template.Spec
			require.Equal(t, map[string]string{"runnel.stream/system": "true"}, base.NodeSelector)
			require.Equal(t, names.SystemPriorityClass, base.PriorityClassName)
			require.NotContains(t, dep.Spec.Template.Labels, names.LabelCoordinatorRole, "the Deployment's selector is as it was")
			bc := base.Containers[0]
			require.Equal(t, "--base", bc.Args[len(bc.Args)-1])
			require.Contains(t, bc.Args, "--segment-cache-bytes="+baseCoordinatorCache)
			require.Less(t, slices.Index(bc.Args, "--segment-cache-bytes=256Mi"), slices.Index(bc.Args, "--segment-cache-bytes="+baseCoordinatorCache), "the later one wins")
			require.Contains(t, bc.Args, "--queue-requests=8")
			require.NotContains(t, strings.Join(c.Args, " "), "--queue-requests", "a worker keeps the default")
			// Pushes of 3 x 8 MiB each, the cache, 35 MiB idle and the run
			// history's two buffers of 64 MiB fit under the collector's 90%.
			cache := resource.MustParse(baseCoordinatorCache)
			require.Less(t, baseCoordinatorQueueRequests*24<<20+cache.Value()+(35+2*64)<<20, baseCoordinatorMemory.Value()/100*90)
			require.Equal(t, baseCoordinatorMemory.String(), bc.Resources.Limits.Memory().String())
			require.Equal(t, baseCoordinatorMemory.String(), bc.Resources.Requests.Memory().String())
		})
	}
}

func TestWorkerCoordinatorsDefaultsAndRefusals(t *testing.T) {
	opt := baseOptions()
	opt.WorkerNodeSelector = []string{"pool=spot"}
	require.NoError(t, opt.Validate())
	objs, err := render(opt)
	require.NoError(t, err)
	for _, u := range objs {
		if u.GetKind() != "DaemonSet" {
			continue
		}
		var ds appsv1.DaemonSet
		require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &ds))
		r := ds.Spec.Template.Spec.Containers[0].Resources
		require.Equal(t, "2Gi", r.Limits.Memory().String())
		require.Equal(t, "2Gi", r.Requests.Memory().String())
		require.Empty(t, ds.Spec.Template.Spec.Tolerations)
	}

	// Without the flag nothing of it is rendered.
	objs, err = render(baseOptions())
	require.NoError(t, err)
	for _, u := range objs {
		require.NotEqual(t, "DaemonSet", u.GetKind())
	}

	bad := baseOptions()
	bad.WorkerTolerations = []string{"spot=true:NoSchedule"}
	require.ErrorContains(t, bad.Validate(), "--worker-toleration needs --worker-node-selector")
	bad = baseOptions()
	bad.WorkerNodeSelector = []string{"nope"}
	require.ErrorContains(t, bad.Validate(), "--worker-node-selector")
}

// key=a,b,c: several pools of machines, told apart by one label. A single
// value stays in the node selector, and every flag must hold.
func TestRenderWorkerPools(t *testing.T) {
	placed := func(terms ...string) corev1.PodSpec {
		t.Helper()
		opt := baseOptions()
		opt.WorkerNodeSelector = terms
		require.NoError(t, opt.Validate())
		objs, err := render(opt)
		require.NoError(t, err)
		i := slices.IndexFunc(objs, func(u *unstructured.Unstructured) bool { return u.GetKind() == "DaemonSet" })
		require.GreaterOrEqual(t, i, 0)
		var ds appsv1.DaemonSet
		require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(objs[i].Object, &ds))
		return ds.Spec.Template.Spec
	}
	oneOf := func(rs ...corev1.NodeSelectorRequirement) *corev1.Affinity {
		return &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: rs}}, // one term: its expressions are ANDed
		}}}
	}
	in := func(key string, values ...string) corev1.NodeSelectorRequirement {
		return corev1.NodeSelectorRequirement{Key: key, Operator: corev1.NodeSelectorOpIn, Values: values}
	}

	ps := placed("pool=a")
	require.Equal(t, map[string]string{"pool": "a"}, ps.NodeSelector)
	require.Nil(t, ps.Affinity, "one value renders as it did before lists")

	ps = placed("pool=a,b,c")
	require.Empty(t, ps.NodeSelector)
	require.Equal(t, oneOf(in("pool", "a", "b", "c")), ps.Affinity)

	ps = placed("pool=a,b", "arch=amd64", "example.com/zone=x,y")
	require.Equal(t, map[string]string{"arch": "amd64"}, ps.NodeSelector)
	require.Equal(t, oneOf(in("pool", "a", "b"), in("example.com/zone", "x", "y")), ps.Affinity)

	for term, want := range map[string]string{
		"pool=a,,b":     "an empty value",
		"pool=a,":       "an empty value",
		"pool=,":        "an empty value",
		"pool=a,b c":    "pool=a,b c",
		"pool=a,a":      "given twice",
		"=a,b":          "=a,b",
		"bad key!=a,b":  "bad key!=a,b",
		"pool=a,b=c":    "pool=a,b=c",
		"pool,other=ab": "pool,other=ab",
	} {
		opt := baseOptions()
		opt.WorkerNodeSelector = []string{term}
		err := opt.Validate()
		require.ErrorContains(t, err, "--worker-node-selector", term)
		require.ErrorContains(t, err, want, term)
	}
	for _, terms := range [][]string{{"pool=a", "pool=b,c"}, {"pool=b,c", "pool=a"}, {"pool=a,b", "pool=c,d"}} {
		opt := baseOptions()
		opt.WorkerNodeSelector = terms
		require.ErrorContains(t, opt.Validate(), "key pool given twice", "%q", terms)
	}

	// A list is enough for what needs the selector.
	opt := baseOptions()
	opt.WorkerNodeSelector, opt.WorkerTolerations = []string{"pool=a,b"}, []string{"spot=true:NoSchedule"}
	require.NoError(t, opt.Validate())
	// The flags of Runnel's own pods take no lists.
	opt = baseOptions()
	opt.SystemNodeSelector = []string{"pool=a,b"}
	require.ErrorContains(t, opt.Validate(), "--system-node-selector")
}

// The options that worker coordinators make meaningless are said, one line
// each, and do not fail the install.
func TestWorkerCoordinatorsWarnIgnored(t *testing.T) {
	warned := func(opt Options) string {
		t.Helper()
		require.NoError(t, opt.Validate())
		var out bytes.Buffer
		opt.warnIgnored(&out)
		return out.String()
	}
	opt := baseOptions()
	opt.CoordinatorReplicas, opt.CoordinatorMemoryRequest = 3, "512Mi"
	require.Empty(t, warned(opt), "both count without worker coordinators")
	opt.WorkerNodeSelector = []string{"pool=spot"}
	lines := strings.Split(strings.TrimSpace(warned(opt)), "\n")
	require.Len(t, lines, 2)
	require.Contains(t, lines[0], "warning: --coordinator-replicas 3 is ignored with --worker-node-selector")
	require.Contains(t, lines[1], "warning: --coordinator-memory-request 512Mi is ignored with --worker-node-selector")
	opt.CoordinatorReplicas, opt.CoordinatorMemoryRequest = 0, ""
	require.Empty(t, warned(opt))

	// The manifest's request (768Mi) is not a worker's: a limit below it
	// needs no request beside it, and an ignored request above the limit is
	// no error.
	opt.CoordinatorMemoryLimit = "512Mi"
	require.NoError(t, opt.Validate())
	opt.CoordinatorMemoryRequest = "4Gi"
	require.NoError(t, opt.Validate())
	opt.CoordinatorMemoryRequest = "much"
	require.ErrorContains(t, opt.Validate(), "--coordinator-memory-request")
}

// The workers are applied before the Deployment becomes the base replica.
func TestRenderWorkersBeforeBase(t *testing.T) {
	opt := baseOptions()
	opt.WorkerNodeSelector = []string{"pool=spot"}
	objs, err := render(opt)
	require.NoError(t, err)
	at := func(kind, name string) int {
		i := slices.IndexFunc(objs, func(u *unstructured.Unstructured) bool { return u.GetKind() == kind && u.GetName() == name })
		require.GreaterOrEqual(t, i, 0, "%s %s", kind, name)
		return i
	}
	require.Less(t, at("DaemonSet", names.WorkerCoordinatorName), at("Deployment", names.CoordinatorName))
}

func TestCarriesRuns(t *testing.T) {
	dep := func(available int32, args ...string) *appsv1.Deployment {
		d := &appsv1.Deployment{}
		d.Spec.Template.Spec.Containers = []corev1.Container{{Args: args}}
		d.Status.AvailableReplicas = available
		return d
	}
	require.False(t, carriesRuns(nil))
	require.False(t, carriesRuns(dep(0, "--kube")), "none is up")
	require.False(t, carriesRuns(dep(1, "--kube", "--base")))
	require.True(t, carriesRuns(dep(2, "--kube")))
}

func TestWaitWorkers(t *testing.T) {
	ds := func(desired, updated, available int32) *appsv1.DaemonSet {
		return &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Namespace: names.SystemNamespace, Name: names.WorkerCoordinatorName},
			Status: appsv1.DaemonSetStatus{DesiredNumberScheduled: desired, UpdatedNumberScheduled: updated, NumberAvailable: available}}
	}
	for name, tc := range map[string]struct {
		ds        *appsv1.DaemonSet
		out, fail string
	}{
		"available":  {ds(3, 3, 3), "is available on 3 machines", ""},
		"no machine": {ds(0, 0, 0), "no machine matches", ""},
		"old pods":   {ds(3, 1, 3), "", "3 of 3 available, 1 updated"},
		// Mid-upgrade: one machine's old pod has stopped, its new one is not
		// up yet.
		"replacing": {ds(3, 2, 2), "", "2 of 3 available, 2 updated"},
		"last one":  {ds(3, 3, 2), "", "2 of 3 available, 3 updated"},
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			err := waitWorkers(context.Background(), fake.NewClientset(tc.ds), -1, &out)
			if tc.fail != "" {
				require.ErrorContains(t, err, tc.fail)
				return
			}
			require.NoError(t, err)
			require.Contains(t, out.String(), tc.out)
		})
	}
}

// On an API server: the DaemonSet comes with the flags, a run with changed
// flags applies, one with the same does nothing, a DaemonSet somebody
// deleted comes back, and an install without the flags removes it and puts
// the Deployment back as it was. One left behind (a failed removal) is
// removed by the next install.
func TestInstallWorkerCoordinators(t *testing.T) {
	cfg, c := envtest.Start(t)
	daemonSet := func() *appsv1.DaemonSet {
		var ds appsv1.DaemonSet
		err := c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: names.WorkerCoordinatorName}, &ds)
		if apierrors.IsNotFound(err) {
			return nil
		}
		require.NoError(t, err)
		return &ds
	}
	const same = "already up to date"
	opt := baseOptions()
	opt.WorkerNodeSelector = []string{"pool=spot"}
	opt.CoordinatorReplicas = 3
	out := install(t, cfg, opt)
	require.Contains(t, out, "warning: --coordinator-replicas 3 is ignored")
	ds := daemonSet()
	require.NotNil(t, ds)
	dep := getDeployment(t, c, names.CoordinatorName)
	require.NotEmpty(t, ds.Annotations[hashAnnotation])
	require.Equal(t, dep.Annotations[hashAnnotation], ds.Annotations[hashAnnotation])
	require.Equal(t, opt.Version, ds.Annotations[versionAnnotation])
	require.NotEmpty(t, ds.Spec.Template.Annotations[storageAnnotation], "changed storage rolls the workers")
	require.Equal(t, int32(1), *dep.Spec.Replicas)

	require.Contains(t, install(t, cfg, opt), same)
	opt.WorkerTolerations = []string{"spot=true:NoSchedule"}
	require.NotContains(t, install(t, cfg, opt), same)
	require.Len(t, daemonSet().Spec.Template.Spec.Tolerations, 1)
	opt.WorkerNodeSelector = []string{"pool=other"}
	require.NotContains(t, install(t, cfg, opt), same)
	require.Equal(t, map[string]string{"pool": "other"}, daemonSet().Spec.Template.Spec.NodeSelector)

	// To several pools and back: nothing of the placement before stays.
	opt.WorkerNodeSelector = []string{"pool=a,b"}
	require.NotContains(t, install(t, cfg, opt), same)
	ps := daemonSet().Spec.Template.Spec
	require.Empty(t, ps.NodeSelector)
	require.Equal(t, []string{"a", "b"}, ps.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions[0].Values)
	require.Contains(t, install(t, cfg, opt), same)
	opt.WorkerNodeSelector = []string{"pool=other"}
	require.NotContains(t, install(t, cfg, opt), same)
	ps = daemonSet().Spec.Template.Spec
	require.Equal(t, map[string]string{"pool": "other"}, ps.NodeSelector)
	require.True(t, ps.Affinity == nil || ps.Affinity.NodeAffinity == nil, "%v", ps.Affinity)

	require.NoError(t, c.Delete(context.Background(), daemonSet()))
	require.NotContains(t, install(t, cfg, opt), same)
	ds = daemonSet()
	require.NotNil(t, ds)

	require.Contains(t, install(t, cfg, baseOptions()), "deleted DaemonSet")
	require.Nil(t, daemonSet())
	dep = getDeployment(t, c, names.CoordinatorName)
	require.Equal(t, int32(2), *dep.Spec.Replicas)
	require.NotContains(t, dep.Spec.Template.Spec.Containers[0].Args, "--base")
	require.Contains(t, install(t, cfg, baseOptions()), same)

	ds.ObjectMeta = metav1.ObjectMeta{Namespace: ds.Namespace, Name: ds.Name}
	require.NoError(t, c.Create(context.Background(), ds))
	require.Contains(t, install(t, cfg, baseOptions()), "deleted DaemonSet")
	require.Nil(t, daemonSet())
}

// What selects the coordinator's pods selects the workers too: the Service,
// the coordinator's NetworkPolicy and the development MinIO's. A worker's
// pod takes no port of its machine, so that nothing else on the machine can
// keep it from being scheduled.
func TestWorkerCoordinatorsAreSelected(t *testing.T) {
	opt := baseOptions()
	opt.WorkerNodeSelector = []string{"pool=spot"}
	objs, err := render(opt)
	require.NoError(t, err)
	var ds appsv1.DaemonSet
	selectors := map[string]map[string]string{}
	for _, u := range objs {
		fields := map[string][]string{
			"Service/" + names.CoordinatorName: {"spec", "selector"},
			"NetworkPolicy/coordinator":        {"spec", "podSelector", "matchLabels"},
		}[u.GetKind()+"/"+u.GetName()]
		if fields != nil {
			sel, _, err := unstructured.NestedStringMap(u.Object, fields...)
			require.NoError(t, err)
			selectors[u.GetKind()] = sel
		}
		if u.GetKind() == "NetworkPolicy" && u.GetName() == "minio" {
			in, _, err := unstructured.NestedSlice(u.Object, "spec", "ingress")
			require.NoError(t, err)
			from := in[0].(map[string]any)["from"].([]any)[0].(map[string]any)
			sel, _, err := unstructured.NestedStringMap(from, "podSelector", "matchLabels")
			require.NoError(t, err)
			selectors["minio"] = sel
		}
		if u.GetKind() == "DaemonSet" {
			require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &ds))
		}
	}
	require.Len(t, selectors, 3)
	for what, sel := range selectors {
		require.NotEmpty(t, sel, what)
		for k, v := range sel {
			require.Equal(t, v, ds.Spec.Template.Labels[k], "%s selects by %s", what, k)
		}
	}
	require.False(t, ds.Spec.Template.Spec.HostNetwork)
	for _, c := range ds.Spec.Template.Spec.Containers {
		for _, p := range c.Ports {
			require.Zero(t, p.HostPort, p.Name)
		}
	}
}
