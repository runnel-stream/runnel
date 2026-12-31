package operator

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/shim"
)

func testRun() *v1alpha1.Run {
	return &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "daily", Namespace: "team", UID: "3f2a9c1e-0000-4000-8000-000000000001"},
	}
}

func testPodParams() PodParams {
	return PodParams{
		Run: testRun(),
		Node: v1alpha1.Node{
			ID:     "fetch",
			Image:  "example.com/fetch:1",
			Config: &apiextensionsv1.JSON{Raw: []byte(`{"q":"{{$.word}}"}`)},
			Env: []corev1.EnvVar{
				{Name: "GREETING", Value: "say {{$.word}}"},
				{Name: "SECRET", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "s"}, Key: "{{$.word}}"}}},
				{Name: shim.EnvCoordinatorAddr, Value: "user-value"},
				{Name: shim.EnvTokenFile, Value: "user-value"},
				{Name: shim.EnvToken, Value: "stolen"},
				{Name: names.EnvPrefix + "ANYTHING", Value: "x"},
			},
			EnvFrom: []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "cm"}}}},
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("1Gi")}},
			NodeSelector:       map[string]string{"pool": "batch"},
			Tolerations:        []corev1.Toleration{{Key: "batch", Operator: corev1.TolerationOpExists}},
			ServiceAccountName: "invoker",
			ImagePullSecrets:   []corev1.LocalObjectReference{{Name: "pull"}},
		},
		Resolved: v1alpha1.ResolvedNode{
			ID:    "fetch",
			Image: "example.com/fetch@sha256:abc",
			Argv:  []string{"echo", "{{$.word}}", "{{$.multi}}"},
		},
		Attempt:         2,
		Params:          map[string]any{"word": "hi", "multi": "a b c"},
		ShimImage:       "example.com/runnel-shim:1",
		CoordinatorAddr: "coord.runnel-system:8044",
	}
}

func mountAt(c corev1.Container, path string) *corev1.VolumeMount {
	for i := range c.VolumeMounts {
		if c.VolumeMounts[i].MountPath == path {
			return &c.VolumeMounts[i]
		}
	}
	return nil
}

func volume(pod *corev1.Pod, name string) *corev1.Volume {
	for i := range pod.Spec.Volumes {
		if pod.Spec.Volumes[i].Name == name {
			return &pod.Spec.Volumes[i]
		}
	}
	return nil
}

func TestBuildPod(t *testing.T) {
	p := testPodParams()
	pod := BuildPod(p)

	require.Equal(t, "daily-3f2a9c1e-fetch-2", pod.Name)
	require.Equal(t, "team", pod.Namespace)
	require.Equal(t, map[string]string{
		names.LabelRun:     "daily",
		names.LabelRunUID:  string(p.Run.UID),
		names.LabelNode:    "fetch",
		names.LabelAttempt: "2",
	}, pod.Labels)

	owner := metav1.GetControllerOf(pod)
	require.NotNil(t, owner)
	require.Equal(t, p.Run.UID, owner.UID)
	require.Equal(t, "daily", owner.Name)
	require.Equal(t, "Run", owner.Kind)
	require.Equal(t, v1alpha1.GroupVersion.String(), owner.APIVersion)
	require.NotNil(t, owner.BlockOwnerDeletion)
	require.True(t, *owner.BlockOwnerDeletion)

	spec := pod.Spec
	require.Equal(t, corev1.RestartPolicyNever, spec.RestartPolicy)
	require.Nil(t, spec.AutomountServiceAccountToken)
	require.Equal(t, map[string]string{"pool": "batch"}, spec.NodeSelector)
	require.Equal(t, p.Node.Tolerations, spec.Tolerations)
	require.Equal(t, "invoker", spec.ServiceAccountName)
	require.Equal(t, p.Node.ImagePullSecrets, spec.ImagePullSecrets)

	// Init container.
	require.Len(t, spec.InitContainers, 1)
	ic := spec.InitContainers[0]
	require.Equal(t, names.ShimInitContainer, ic.Name)
	require.Equal(t, p.ShimImage, ic.Image)
	require.Equal(t, []string{"/runnel-shim", "install", "/runnel/bin/shim"}, ic.Command)
	require.Len(t, ic.VolumeMounts, 1)
	shared := mountAt(ic, names.MountDir)
	require.NotNil(t, shared)
	require.NotNil(t, ic.SecurityContext)
	require.NotNil(t, ic.SecurityContext.AllowPrivilegeEscalation)
	require.False(t, *ic.SecurityContext.AllowPrivilegeEscalation)
	require.Equal(t, []corev1.Capability{"ALL"}, ic.SecurityContext.Capabilities.Drop)
	require.NotNil(t, ic.SecurityContext.RunAsNonRoot)
	require.True(t, *ic.SecurityContext.RunAsNonRoot)
	require.Equal(t, &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}, ic.SecurityContext.SeccompProfile)
	require.Equal(t, []string{names.ShimBinary, names.ShimInstallCommand, names.ShimPath}, ic.Command)
	for _, rl := range []corev1.ResourceList{ic.Resources.Requests, ic.Resources.Limits} {
		require.True(t, resource.MustParse("10m").Equal(rl[corev1.ResourceCPU]))
		require.True(t, resource.MustParse("32Mi").Equal(rl[corev1.ResourceMemory]))
	}
	sv := volume(pod, shared.Name)
	require.NotNil(t, sv)
	require.NotNil(t, sv.EmptyDir)

	// Node container.
	require.Len(t, spec.Containers, 1)
	c := spec.Containers[0]
	require.Equal(t, names.NodeContainer, c.Name)
	require.Equal(t, "example.com/fetch@sha256:abc", c.Image)
	require.Equal(t, []string{"/runnel/bin/shim", "--", "echo", "hi", "a b c"}, c.Command)
	require.Empty(t, c.Args)
	require.Nil(t, c.SecurityContext)
	require.Equal(t, p.Node.EnvFrom, c.EnvFrom)
	require.Equal(t, p.Node.Resources, c.Resources)

	require.Equal(t, []corev1.EnvVar{
		{Name: "GREETING", Value: "say hi"},
		p.Node.Env[1], // valueFrom untouched, placeholder and all
		{Name: shim.EnvCoordinatorAddr, Value: p.CoordinatorAddr},
		{Name: shim.EnvTokenFile, Value: names.TokenFile},
		{Name: shim.EnvToken, Value: ""},
		{Name: shim.EnvStateFile, Value: ""},
		{Name: shim.EnvRedirectAllow, Value: ""},
		{Name: shim.EnvConnectDeadline, Value: shim.DefaultConnectDeadline.String()},
		{Name: shim.EnvCAFile, Value: ""},
		{Name: shim.EnvServerName, Value: ""},
		{Name: names.EnvRunUID, Value: "3f2a9c1e-0000-4000-8000-000000000001"},
		{Name: names.EnvNodeID, Value: "fetch"},
		{Name: names.EnvWorkID, Value: ""},
	}, c.Env)
	require.Equal(t, "say {{$.word}}", p.Node.Env[0].Value, "input not modified")

	// Mounts.
	m := mountAt(c, names.MountDir)
	require.NotNil(t, m)
	require.Equal(t, shared.Name, m.Name)

	cm := mountAt(c, names.ConfigFile)
	require.NotNil(t, cm)
	require.True(t, cm.ReadOnly)
	require.Equal(t, "fetch.json", cm.SubPath)
	cv := volume(pod, cm.Name)
	require.NotNil(t, cv)
	require.NotNil(t, cv.ConfigMap)
	require.Equal(t, ConfigMapName(p.Run), cv.ConfigMap.Name)

	tm := mountAt(c, names.TokenDir)
	require.NotNil(t, tm)
	require.True(t, tm.ReadOnly)
	tv := volume(pod, tm.Name)
	require.NotNil(t, tv)
	require.NotNil(t, tv.Projected)
	require.Len(t, tv.Projected.Sources, 1)
	tok := tv.Projected.Sources[0].ServiceAccountToken
	require.NotNil(t, tok)
	require.Equal(t, names.TokenAudience, tok.Audience)
	require.NotNil(t, tok.ExpirationSeconds)
	require.Equal(t, int64(3600), *tok.ExpirationSeconds)
	require.Equal(t, names.TokenDir+"/"+tok.Path, names.TokenFile)

	require.Len(t, spec.Volumes, 3)
	require.Len(t, c.VolumeMounts, 3)
}

// envValue returns the value of the variable name in c's env and whether
// it is set; it fails the test when name is set more than once.
func envValue(t *testing.T, c corev1.Container, name string) (string, bool) {
	t.Helper()
	var vals []string
	for _, e := range c.Env {
		if e.Name == name {
			vals = append(vals, e.Value)
		}
	}
	require.LessOrEqual(t, len(vals), 1, "%s set %d times", name, len(vals))
	if len(vals) == 0 {
		return "", false
	}
	return vals[0], true
}

func TestCAVolumeAndEnv(t *testing.T) {
	p := testPodParams()
	p.TLS = true
	p.RedirectAllow = "example.com,.corp.example"
	pod := BuildPod(p)
	c := pod.Spec.Containers[0]

	m := mountAt(c, names.CADir)
	require.NotNil(t, m)
	require.True(t, m.ReadOnly)
	require.Empty(t, m.SubPath, "a subPath mount would not see a new bundle")
	v := volume(pod, m.Name)
	require.NotNil(t, v)
	require.NotNil(t, v.ConfigMap)
	require.Equal(t, names.CABundleConfigMap, v.ConfigMap.Name)
	require.Nil(t, v.ConfigMap.Optional)
	require.Len(t, pod.Spec.Volumes, 4)
	require.Len(t, c.VolumeMounts, 4)
	require.Nil(t, mountAt(pod.Spec.InitContainers[0], names.CADir))

	for name, want := range map[string]string{
		shim.EnvCAFile:        names.CAFile,
		shim.EnvServerName:    names.CoordinatorServerName,
		shim.EnvRedirectAllow: "example.com,.corp.example",
	} {
		got, ok := envValue(t, c, name)
		require.True(t, ok, name)
		require.Equal(t, want, got, name)
	}
}

func TestNoCAWithoutPKI(t *testing.T) {
	pod := BuildPod(testPodParams())
	c := pod.Spec.Containers[0]
	require.Nil(t, mountAt(c, names.CADir))
	for _, v := range pod.Spec.Volumes {
		if v.ConfigMap != nil {
			require.NotEqual(t, names.CABundleConfigMap, v.ConfigMap.Name)
		}
	}
	// Set empty, so that an envFrom entry cannot set them either.
	for _, name := range []string{shim.EnvCAFile, shim.EnvServerName} {
		got, ok := envValue(t, c, name)
		require.True(t, ok, name)
		require.Empty(t, got, name)
	}
}

func TestUserCannotSetCAEnv(t *testing.T) {
	for _, tls := range []bool{false, true} {
		p := testPodParams()
		p.TLS = tls
		p.Node.Env = append(p.Node.Env,
			corev1.EnvVar{Name: shim.EnvCAFile, Value: "/tmp/my-ca.crt"},
			corev1.EnvVar{Name: shim.EnvServerName, Value: "evil.example"},
			corev1.EnvVar{Name: shim.EnvRedirectAllow, Value: "evil.example"})
		c := BuildPod(p).Spec.Containers[0]
		for _, name := range []string{shim.EnvCAFile, shim.EnvServerName, shim.EnvRedirectAllow} {
			got, _ := envValue(t, c, name)
			require.NotContains(t, got, "my-ca", name)
			require.NotContains(t, got, "evil", name)
		}
	}
}

func TestBuildPodArgsRendered(t *testing.T) {
	p := testPodParams()
	p.Resolved.Argv = []string{"echo", "{{$.word}}"}
	p.Params = map[string]any{"word": "hi"}
	c := BuildPod(p).Spec.Containers[0]
	require.Equal(t, []string{names.ShimPath, "--", "echo", "hi"}, c.Command)
}

func TestBuildPodNoConfig(t *testing.T) {
	p := testPodParams()
	p.Node.Config = nil
	pod := BuildPod(p)
	c := pod.Spec.Containers[0]
	require.Nil(t, mountAt(c, names.ConfigFile))
	require.Len(t, pod.Spec.Volumes, 2)
	for _, v := range pod.Spec.Volumes {
		require.Nil(t, v.ConfigMap)
	}
}

func TestBuildPodDefaultServiceAccount(t *testing.T) {
	p := testPodParams()
	p.Node.ServiceAccountName = ""
	require.Equal(t, names.DefaultServiceAccount, BuildPod(p).Spec.ServiceAccountName)
}

func TestPodNameLong(t *testing.T) {
	name := strings.Repeat("r", 60)
	a := testRun()
	a.Name = name
	b := testRun()
	b.Name = name
	b.UID = "77aa0000-0000-4000-8000-000000000002"

	got := PodName(a, "fetch", 1)
	require.LessOrEqual(t, len(got), validation.DNS1123LabelMaxLength)
	require.Empty(t, validation.IsDNS1123Label(got))
	require.Equal(t, got, PodName(a, "fetch", 1), "deterministic")
	require.NotEqual(t, got, PodName(b, "fetch", 1))
	require.Contains(t, got, "3f2a9c1e")
	require.True(t, strings.HasSuffix(got, "-fetch-1"))
}

// hyphenated is a valid name of length n with hyphens inside: "a-ba-c...".
func hyphenated(letter byte, n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = letter
		if i%3 == 1 {
			b[i] = '-'
		}
	}
	if b[n-1] == '-' {
		b[n-1] = 'z'
	}
	return string(b)
}

func uidOf(i int) types.UID {
	return types.UID(fmt.Sprintf("%08x-0000-4000-8000-%012x", uint32(i)*2654435761, i))
}

// TestPodNameTable is a deterministic fuzz-style sweep: every name is a valid
// DNS label of at most 63 characters, and no two sampled (run UID, node,
// attempt) share a name. Run names and node ids carry hyphens, every run
// name is sampled twice with different UIDs, and the plain-form collision
// (run a, node b-c) / (run a-b, node c) is included.
func TestPodNameTable(t *testing.T) {
	type sample struct {
		run  *v1alpha1.Run
		node string
	}
	var samples []sample
	nodes := make([]string, 0, 64)
	for n := 1; n <= 32; n++ {
		nodes = append(nodes, hyphenated('n', n), strings.Repeat("m", n))
	}
	uid := 0
	for runLen := 1; runLen <= 63; runLen++ {
		for range 2 { // same name, different UID
			uid++
			run := testRun()
			run.Name, run.UID = hyphenated('r', runLen), uidOf(uid)
			for _, node := range nodes {
				samples = append(samples, sample{run, node})
			}
		}
	}
	for _, pair := range [][2]string{{"a", "b-c"}, {"a-b", "c"}} {
		uid++
		run := testRun()
		run.Name, run.UID = pair[0], uidOf(uid)
		samples = append(samples, sample{run, pair[1]})
	}

	seen := map[string]string{}
	for _, s := range samples {
		for _, attempt := range []int{1, 10, 1000} {
			got := PodName(s.run, s.node, attempt)
			key := fmt.Sprintf("%s/%s/%d", s.run.UID, s.node, attempt)
			require.LessOrEqual(t, len(got), 63, key)
			require.Empty(t, validation.IsDNS1123Label(got), "%s: %q", key, got)
			require.True(t, strings.HasSuffix(got, "-"+s.node+"-"+strconv.Itoa(attempt)), "%s: %q", key, got)
			require.Contains(t, got, string(s.run.UID)[:8], key)
			prev, dup := seen[got]
			require.False(t, dup, "%q from %s and %s", got, prev, key)
			seen[got] = key
		}
	}
}

func TestNamesNeedUID(t *testing.T) {
	run := testRun()
	run.UID = ""
	require.PanicsWithValue(t, "operator: run team/daily has no UID", func() { PodName(run, "fetch", 1) })
	require.Panics(t, func() { ConfigMapName(run) })
}

// kubeletExpand applies the kubelet's expansion of command, args and env
// values: "$$" becomes "$", "$(NAME)" becomes the value of NAME when it is
// defined, anything else stays.
func kubeletExpand(s string, env map[string]string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '$' || i+1 == len(s) {
			b.WriteByte(s[i])
			continue
		}
		switch s[i+1] {
		case '$':
			b.WriteByte('$')
			i++
		case '(':
			end := strings.IndexByte(s[i+2:], ')')
			if end < 0 {
				b.WriteByte('$')
				continue
			}
			name := s[i+2 : i+2+end]
			if v, ok := env[name]; ok {
				b.WriteString(v)
			} else {
				b.WriteString(s[i : i+3+end])
			}
			i += 2 + end
		default:
			b.WriteByte('$')
		}
	}
	return b.String()
}

func TestBuildPodEscapesParameterDollars(t *testing.T) {
	env := map[string]string{"HOME": "/root", "SECRET_ENV": "hunter2", "POD_IP": "10.0.0.1"}
	for _, value := range []string{"$(HOME)", "^a$$", "$x", "$(SECRET_ENV)", "$", "a$"} {
		p := testPodParams()
		p.Params = map[string]any{"v": value}
		p.Resolved.Argv = []string{"echo", "{{$.v}}", "pre-{{$.v}}-post", "$(POD_IP)"}
		p.Node.Env = []corev1.EnvVar{{Name: "V", Value: "{{$.v}}"}}
		c := BuildPod(p).Spec.Containers[0]

		require.Equal(t, value, kubeletExpand(c.Command[3], env), "value %q", value)
		require.Equal(t, "pre-"+value+"-post", kubeletExpand(c.Command[4], env), "value %q", value)
		require.Equal(t, "$(POD_IP)", c.Command[5], "author text stays as written")
		require.Equal(t, "V", c.Env[0].Name)
		require.Equal(t, value, kubeletExpand(c.Env[0].Value, env), "value %q", value)
	}
}

// TestBuildPodAuthorDollarBeforePlaceholder: an author $ directly before a
// placeholder must not join a value starting with "(" into a $(NAME)
// reference; the process receives exactly the author's text (after the
// kubelet's own handling of it) followed by the value.
func TestBuildPodAuthorDollarBeforePlaceholder(t *testing.T) {
	env := map[string]string{"SECRET_ENV": "hunter2", "A": "a-value"}
	cases := []struct {
		author string
		params map[string]any
		want   string
	}{
		{"--price=${{$.v}}", map[string]any{"v": "(SECRET_ENV)"}, "--price=$(SECRET_ENV)"},
		{"--price=${{$.v}}", map[string]any{"v": "x"}, "--price=$x"},
		{"--price=${{$.v}}", map[string]any{"v": "$(A)"}, "--price=$$(A)"},
		{"--price=${{$.v}}", map[string]any{"v": ""}, "--price=$"},
		{"$${{$.v}}", map[string]any{"v": "(SECRET_ENV)"}, "$(SECRET_ENV)"},
		{"$$${{$.v}}", map[string]any{"v": "(SECRET_ENV)"}, "$$(SECRET_ENV)"},
		{"{{$.v}}-tail", map[string]any{"v": "(SECRET_ENV)"}, "(SECRET_ENV)-tail"},
		{"{{$.a}}{{$.b}}", map[string]any{"a": "x$", "b": "(SECRET_ENV)"}, "x$(SECRET_ENV)"},
		{"${{$.a}}{{$.b}}", map[string]any{"a": "$", "b": "(A)"}, "$$(A)"},
	}
	for _, c := range cases {
		p := testPodParams()
		p.Params = c.params
		p.Resolved.Argv = []string{c.author}
		p.Node.Env = []corev1.EnvVar{{Name: "V", Value: c.author}}
		ctr := BuildPod(p).Spec.Containers[0]
		require.Equal(t, c.want, kubeletExpand(ctr.Command[2], env), "arg %q %v", c.author, c.params)
		require.Equal(t, c.want, kubeletExpand(ctr.Env[0].Value, env), "env %q %v", c.author, c.params)
	}
}

// TestBuildPodImageArgvLiteral: argv elements from the image are passed as
// the image declares them, byte for byte; only the author's elements are
// rendered.
func TestBuildPodImageArgvLiteral(t *testing.T) {
	env := map[string]string{"HOME": "/root"}
	entrypoint := []string{"sh", "-c", "echo {{$.x}} $(HOME) $$"}
	p := testPodParams()
	p.Params = map[string]any{"x": "v"}
	p.Resolved.Argv = append(slices.Clone(entrypoint), "{{$.x}}")
	p.Resolved.ImageArgc = int32(len(entrypoint))
	cmd := BuildPod(p).Spec.Containers[0].Command[2:]
	var got []string
	for _, a := range cmd {
		got = append(got, kubeletExpand(a, env))
	}
	require.Equal(t, append(slices.Clone(entrypoint), "v"), got)
}

func TestPodNameDottedRun(t *testing.T) {
	run := testRun()
	run.Name = "daily.v2"
	got := PodName(run, "fetch", 1)
	require.Empty(t, validation.IsDNS1123Label(got))
	require.Contains(t, got, "3f2a9c1e")
}

func TestBuildPodLongRunLabel(t *testing.T) {
	p := testPodParams()
	p.Run.Name = strings.Repeat("r", 62) + ".x"
	pod := BuildPod(p)
	require.Empty(t, validation.IsValidLabelValue(pod.Labels[names.LabelRun]))
}

func TestConfigMapName(t *testing.T) {
	run := testRun()
	require.Equal(t, "daily-3f2a9c1e-config", ConfigMapName(run))
	run.Name = strings.Repeat("r", 60)
	got := ConfigMapName(run)
	require.LessOrEqual(t, len(got), 63)
	require.Empty(t, validation.IsDNS1123Label(got))
	require.Contains(t, got, "3f2a9c1e")
	require.True(t, strings.HasSuffix(got, "-config"))
}

func TestBuildConfigMap(t *testing.T) {
	run := testRun()
	spec := v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{
		{ID: "fetch", Image: "a", Config: &apiextensionsv1.JSON{Raw: []byte(`{"q":"{{$.word}}"}`)}},
		{ID: "plain", Image: "b"},
		{ID: "count", Image: "c", Config: &apiextensionsv1.JSON{Raw: []byte(`{"n":"{{$.n}}","s":"x {{$.word}}"}`)}},
	}}
	p := map[string]any{"word": "hi", "n": 3}

	cm, err := BuildConfigMap(run, spec, p)
	require.NoError(t, err)
	require.Equal(t, ConfigMapName(run), cm.Name)
	require.Equal(t, "team", cm.Namespace)
	require.NotNil(t, cm.Immutable)
	require.True(t, *cm.Immutable)
	owner := metav1.GetControllerOf(cm)
	require.NotNil(t, owner)
	require.Equal(t, run.UID, owner.UID)
	require.Equal(t, string(run.UID), cm.Labels[names.LabelRunUID])

	require.Len(t, cm.Data, 2)
	for _, n := range []v1alpha1.Node{spec.Nodes[0], spec.Nodes[2]} {
		want, err := params.RenderConfig(n.Config.Raw, p)
		require.NoError(t, err)
		require.Equal(t, string(want), cm.Data[n.ID+".json"])
	}
	require.NotContains(t, cm.Data, "plain.json")
}

func TestBuildConfigMapTooLarge(t *testing.T) {
	run := testRun()
	// Two configs whose rendered total is exactly 1 MiB + 1 byte.
	half := 1 << 19
	mk := func(size int) *apiextensionsv1.JSON {
		return &apiextensionsv1.JSON{Raw: []byte(`"` + strings.Repeat("x", size-2) + `"`)}
	}
	spec := v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{
		{ID: "a", Image: "a", Config: mk(half)},
		{ID: "b", Image: "b", Config: mk(half + 1)},
	}}
	_, err := BuildConfigMap(run, spec, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), strconv.Itoa(1<<20+1))

	spec.Nodes[1].Config = mk(half)
	_, err = BuildConfigMap(run, spec, nil)
	require.NoError(t, err, "exactly 1 MiB is allowed")
}

// replicaPodParams is testPodParams for slot 3 of a parallel node.
func replicaPodParams() PodParams {
	p := testPodParams()
	p.Resolved.Parallel = &v1alpha1.ResolvedParallel{MaxReplicas: 8, BatchBytes: 1 << 20, ScaleAtBacklog: 16 << 20,
		Process: v1alpha1.ProcessBatch, DrainSeconds: 45}
	p.Slot = ptr(3)
	return p
}

func TestReplicaPod(t *testing.T) {
	p := replicaPodParams()
	pod := BuildPod(p)
	require.Equal(t, "daily-3f2a9c1e-fetch-r3-2", pod.Name)
	require.Equal(t, ReplicaPodName(p.Run, "fetch", 3, 2), pod.Name)
	require.Equal(t, map[string]string{
		names.LabelRun:     "daily",
		names.LabelRunUID:  string(p.Run.UID),
		names.LabelNode:    "fetch",
		names.LabelAttempt: "2",
		names.LabelReplica: "3",
	}, pod.Labels)
	require.Equal(t, ptr(int64(45+names.DrainMarginSeconds)), pod.Spec.TerminationGracePeriodSeconds)
	v, ok := envValue(t, pod.Spec.Containers[0], names.EnvDrainSeconds)
	require.True(t, ok)
	require.Equal(t, "45", v)

	// Everything else is the node pod's.
	plain := BuildPod(testPodParams())
	pod.Name, pod.Labels, pod.Spec.TerminationGracePeriodSeconds = plain.Name, plain.Labels, nil
	env := pod.Spec.Containers[0].Env
	require.Equal(t, names.EnvDrainSeconds, env[len(env)-1].Name)
	pod.Spec.Containers[0].Env = env[:len(env)-1]
	require.Equal(t, plain, pod)

	// A user entry cannot set the drain time.
	p.Node.Env = append(p.Node.Env, corev1.EnvVar{Name: names.EnvDrainSeconds, Value: "1"})
	n := 0
	for _, e := range BuildPod(p).Spec.Containers[0].Env {
		if e.Name == names.EnvDrainSeconds {
			n++
			require.Equal(t, "45", e.Value)
		}
	}
	require.Equal(t, 1, n)
}

// TestReplicaTerminationGrace: a replica pod's termination grace period is
// its node's drain time plus the fixed margin for the shim's own end; an
// ordinary node's pod keeps the Kubernetes default.
func TestReplicaTerminationGrace(t *testing.T) {
	p := replicaPodParams()
	p.Resolved.Parallel.DrainSeconds = 30
	require.Equal(t, ptr(int64(45)), BuildPod(p).Spec.TerminationGracePeriodSeconds)
	p.Resolved.Parallel.DrainSeconds = 0
	require.Equal(t, ptr(int64(names.DrainMarginSeconds)), BuildPod(p).Spec.TerminationGracePeriodSeconds)
	require.Nil(t, BuildPod(testPodParams()).Spec.TerminationGracePeriodSeconds, "an ordinary node's pod is unchanged")
}

// TestReplicaPodNameLong: the longest node ID, slot and attempt still give a
// DNS label; the run name is cut as for a node pod.
func TestReplicaPodNameLong(t *testing.T) {
	run := testRun()
	run.Name = strings.Repeat("r", validation.DNS1123SubdomainMaxLength)
	node := strings.Repeat("n", 32)
	name := ReplicaPodName(run, node, 63, math.MaxInt32)
	require.Empty(t, validation.IsDNS1123Label(name), name)
	require.True(t, strings.HasSuffix(name, "-3f2a9c1e-"+node+"-r63-"+strconv.Itoa(math.MaxInt32)), name)
	require.True(t, strings.HasPrefix(name, "rrrrrr"), "some of the run name is kept: %s", name)
}

// TestNonReplicaPodUnchanged compares a node pod with the output of the code
// before replicas existed (testdata/nonreplica-pod.golden.json), to which
// only the variables of the work ID were added since.
func TestNonReplicaPodUnchanged(t *testing.T) {
	plain := testPodParams()
	tls := testPodParams()
	tls.TLS, tls.RedirectAllow = true, "10.0.0.0/8"
	got, err := json.MarshalIndent(map[string]any{"plain": BuildPod(plain), "tls": BuildPod(tls)}, "", "  ")
	require.NoError(t, err)
	want, err := os.ReadFile("testdata/nonreplica-pod.golden.json")
	require.NoError(t, err)
	require.Equal(t, string(want), string(got)+"\n")
}

// TestReplicaLabelIsCanonical: the identity labels of a replica pod pass the
// coordinator's own check, with the slot and the slot's attempt.
func TestReplicaLabelIsCanonical(t *testing.T) {
	for _, slot := range []int{0, 7, 10, 63} {
		p := replicaPodParams()
		p.Slot = ptr(slot)
		pod := BuildPod(p)
		pod.UID = "pod-uid"
		id, err := kube.PodIdentity(pod)
		require.NoError(t, err, "slot %d", slot)
		require.Equal(t, coord.Identity{Namespace: "team", RunUID: string(p.Run.UID), Node: "fetch", Attempt: 2, Slot: slot}, id)
	}
	id, err := kube.PodIdentity(func() *corev1.Pod { p := BuildPod(testPodParams()); p.UID = "u"; return p }())
	require.NoError(t, err)
	require.Equal(t, -1, id.Slot, "a node pod has no slot")
}

// TestStaticRillEnvIsGuarded: the env of a rill's node that holds a static
// credential cannot set the variables that change how a Go program starts,
// by env or by envFrom; any other node keeps them.
func TestStaticRillEnvIsGuarded(t *testing.T) {
	user := []corev1.EnvVar{{Name: "GODEBUG", Value: "http2debug=2"}, {Name: "GOTRACEBACK", Value: "crash"},
		{Name: "SSL_CERT_FILE", Value: "/tmp/ca.pem"}, {Name: "SSL_CERT_DIR", Value: "/tmp"}, {Name: "KEPT", Value: "yes"}}
	static := []v1alpha1.ResolvedCredential{{Kind: "static", Credential: "shop-db"}}
	for name, c := range map[string]struct {
		rill    string
		creds   []v1alpha1.ResolvedCredential
		guarded bool
	}{
		"rill with a static credential": {"sql@0.1.4", static, true},
		"rill with a cloud credential":  {"gcs-read@0.1.1", []v1alpha1.ResolvedCredential{{Kind: "gcp", Credential: "g"}}, false},
		"rill without a credential":     {"http@0.1.3", nil, false},
		"image with a static need":      {"", static, false},
	} {
		p := testPodParams()
		p.Node.Env = append(p.Node.Env, user...)
		p.Resolved.Rill, p.Resolved.Credentials = c.rill, c.creds
		got := BuildPod(p).Spec.Containers[0]
		for _, e := range user[:4] {
			v, ok := envValue(t, got, e.Name)
			switch {
			case !c.guarded:
				require.Equal(t, e.Value, v, "%s: %s", name, e.Name)
			case e.Name == "GODEBUG" || e.Name == "GOTRACEBACK":
				require.True(t, ok, "%s: %s is set, so that envFrom cannot", name, e.Name)
				require.Empty(t, v, "%s: %s", name, e.Name)
			default:
				require.False(t, ok, "%s: %s is dropped", name, e.Name)
			}
		}
		v, _ := envValue(t, got, "KEPT")
		require.Equal(t, "yes", v, name)
	}
}

// TestReplicaPodAnnouncesReady: RUNNEL_ANNOUNCES_READY=1 is set on a replica
// pod only when the node's parallel block declares announcesReady, and a
// user entry cannot set it.
func TestReplicaPodAnnouncesReady(t *testing.T) {
	p := replicaPodParams()
	_, ok := envValue(t, BuildPod(p).Spec.Containers[0], names.EnvAnnouncesReady)
	require.False(t, ok, "not declared")
	p.Node.Env = append(p.Node.Env, corev1.EnvVar{Name: names.EnvAnnouncesReady, Value: "1"})
	_, ok = envValue(t, BuildPod(p).Spec.Containers[0], names.EnvAnnouncesReady)
	require.False(t, ok, "a user entry is dropped")
	p.Resolved.Parallel.Process, p.Resolved.Parallel.AnnouncesReady = v1alpha1.ProcessWorker, true
	n := 0
	for _, e := range BuildPod(p).Spec.Containers[0].Env {
		if e.Name == names.EnvAnnouncesReady {
			n++
			require.Equal(t, "1", e.Value)
		}
	}
	require.Equal(t, 1, n)
	_, ok = envValue(t, BuildPod(testPodParams()).Spec.Containers[0], names.EnvAnnouncesReady)
	require.False(t, ok, "not on a node pod")
}

// TestPodStartAfterInput: RUNNEL_START_AFTER_INPUT=1 is set exactly on a
// pod of a node resolved with startAfterInput, and a user entry cannot set
// it.
func TestPodStartAfterInput(t *testing.T) {
	p := testPodParams()
	p.Node.Env = append(p.Node.Env, corev1.EnvVar{Name: names.EnvStartAfterInput, Value: "1"})
	_, ok := envValue(t, BuildPod(p).Spec.Containers[0], names.EnvStartAfterInput)
	require.False(t, ok, "not declared: a user entry is dropped")
	p.Resolved.StartAfterInput = true
	n := 0
	for _, e := range BuildPod(p).Spec.Containers[0].Env {
		if e.Name == names.EnvStartAfterInput {
			n++
			require.Equal(t, "1", e.Value)
		}
	}
	require.Equal(t, 1, n)
}

// TestPodAsksForGPU: RUNNEL_GPU=1 is set exactly on a pod whose container
// gets an NVIDIA GPU, from the node or its class, and a user entry cannot
// set it.
func TestPodAsksForGPU(t *testing.T) {
	limits := func(name, q string) corev1.ResourceRequirements {
		return corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName(name): resource.MustParse(q)}}
	}
	for name, tc := range map[string]struct {
		node, class corev1.ResourceRequirements
		want        bool
	}{
		"none":         {},
		"cpu":          {node: limits("cpu", "1")},
		"node":         {node: limits("nvidia.com/gpu", "1"), want: true},
		"class":        {class: limits("nvidia.com/gpu", "1"), want: true},
		"mig":          {node: limits("nvidia.com/mig-1g.5gb", "1"), want: true},
		"zero":         {node: limits("nvidia.com/gpu", "0")},
		"zero wins":    {node: limits("nvidia.com/gpu", "0"), class: limits("nvidia.com/gpu", "1")},
		"other vendor": {node: limits("amd.com/gpu", "1")},
	} {
		for kind, p := range map[string]PodParams{"node": testPodParams(), "replica": replicaPodParams()} {
			t.Run(name+"/"+kind, func(t *testing.T) {
				p.Node.Env = append(p.Node.Env, corev1.EnvVar{Name: names.EnvGPU, Value: "1"})
				p.Node.Resources = tc.node
				p.Resolved.Placement = &v1alpha1.NodeClassPlacement{Class: "c", Resources: tc.class}
				v, ok := envValue(t, BuildPod(p).Spec.Containers[0], names.EnvGPU)
				require.Equal(t, tc.want, ok)
				if tc.want {
					require.Equal(t, "1", v)
				}
			})
		}
	}
}

// TestPodCarriesQueueLabels: a pod carries each queue label its Run has,
// with the same value, and no queue label its Run lacks.
func TestPodCarriesQueueLabels(t *testing.T) {
	p := testPodParams()
	p.Run.Labels = map[string]string{
		names.LabelQueueUID:  "7c1d0e2a-0000-4000-8000-000000000002",
		names.LabelQueueItem: "item-42",
		"unrelated":          "x",
	}
	pod := BuildPod(p)
	require.Equal(t, "7c1d0e2a-0000-4000-8000-000000000002", pod.Labels[names.LabelQueueUID])
	require.Equal(t, "item-42", pod.Labels[names.LabelQueueItem])
	require.NotContains(t, pod.Labels, "unrelated")

	p = testPodParams()
	p.Run.Labels = map[string]string{names.LabelQueueItem: "item-42"}
	pod = BuildPod(p)
	require.Equal(t, "item-42", pod.Labels[names.LabelQueueItem])
	require.NotContains(t, pod.Labels, names.LabelQueueUID)
}

// TestPlacementResourceNameBelongsToNode: a resource name the node sets in
// requests or in limits is the node's; the class adds neither request nor
// limit for it. The API server, not Runnel, defaults a missing request.
func TestPlacementResourceNameBelongsToNode(t *testing.T) {
	gpu := corev1.ResourceName("nvidia.com/gpu")
	pl := &v1alpha1.NodeClassPlacement{Class: "c", Resources: corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), gpu: resource.MustParse("1")},
		Limits:   corev1.ResourceList{gpu: resource.MustParse("1")},
	}}

	// The node sets only limits.cpu: the class's requests.cpu is not
	// applied; its gpu, a name the node leaves alone, is applied whole.
	own := corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")}}
	res := placedResources(own, pl)
	require.NotContains(t, res.Requests, corev1.ResourceCPU)
	require.True(t, res.Limits.Cpu().Equal(resource.MustParse("500m")))
	require.True(t, res.Requests.Name(gpu, resource.DecimalSI).Equal(resource.MustParse("1")))
	require.True(t, res.Limits.Name(gpu, resource.DecimalSI).Equal(resource.MustParse("1")))
	require.Len(t, own.Limits, 1)
	require.Nil(t, own.Requests)

	// The node sets limits gpu 2: the pod has the node's limit only, no
	// request from the class.
	p := testPodParams()
	p.Node.Resources = corev1.ResourceRequirements{Limits: corev1.ResourceList{gpu: resource.MustParse("2")}}
	p.Resolved.Placement = pl
	got := BuildPod(p).Spec.Containers[0].Resources
	require.NotContains(t, got.Requests, gpu)
	require.True(t, got.Limits.Name(gpu, resource.DecimalSI).Equal(resource.MustParse("2")))
	require.True(t, got.Requests.Cpu().Equal(resource.MustParse("1")), "cpu is not the node's: the class's request applies")
}

// TestPlacementNilLeavesPodUnchanged: a node without a class gets the pod it
// got before classes existed (the golden file), plain and with TLS.
func TestPlacementNilLeavesPodUnchanged(t *testing.T) {
	plain := testPodParams()
	require.Nil(t, plain.Resolved.Placement)
	TestNonReplicaPodUnchanged(t)
	require.NotContains(t, BuildPod(plain).Labels, names.LabelNodeClass)
	require.NotContains(t, BuildPod(replicaPodParams()).Labels, names.LabelNodeClass)
}

// TestPlacementMerge: the class's nodeSelector and tolerations are added to
// the node's own, the node's key winning and an identical toleration kept
// once; the class's resources are defaults under the node's, per resource
// name, on the main container only. A replica pod is placed alike.
func TestPlacementMerge(t *testing.T) {
	tolT := corev1.Toleration{Key: "batch", Operator: corev1.TolerationOpExists}
	tolU := corev1.Toleration{Key: "nvidia.com/gpu", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}
	place := func(p PodParams) PodParams {
		p.Node.NodeSelector = map[string]string{"zone": "a"}
		p.Node.Tolerations = []corev1.Toleration{tolT}
		p.Node.Resources = corev1.ResourceRequirements{Requests: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("500m")}}
		p.Resolved.Placement = &v1alpha1.NodeClassPlacement{
			Class:        "gpu-l4-spot",
			NodeSelector: map[string]string{"zone": "b", "cloud.google.com/gke-spot": "true"},
			Tolerations:  []corev1.Toleration{tolT, tolU},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("2Gi"),
				},
				Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
			},
		}
		return p
	}
	for name, p := range map[string]PodParams{"node": place(testPodParams()), "replica": place(replicaPodParams())} {
		t.Run(name, func(t *testing.T) {
			before := p.Resolved.Placement.DeepCopy()
			pod := BuildPod(p)
			require.Equal(t, map[string]string{"zone": "a", "cloud.google.com/gke-spot": "true"}, pod.Spec.NodeSelector)
			require.Equal(t, []corev1.Toleration{tolT, tolU}, pod.Spec.Tolerations)
			res := pod.Spec.Containers[0].Resources
			require.Len(t, res.Requests, 2)
			require.True(t, res.Requests.Cpu().Equal(resource.MustParse("500m")), res.Requests.Cpu().String())
			require.True(t, res.Requests.Memory().Equal(resource.MustParse("2Gi")), res.Requests.Memory().String())
			require.Len(t, res.Limits, 1)
			gpu := res.Limits["nvidia.com/gpu"]
			require.True(t, gpu.Equal(resource.MustParse("1")), gpu.String())
			require.Equal(t, "gpu-l4-spot", pod.Labels[names.LabelNodeClass])

			// The init container keeps its own fixed resources.
			init := pod.Spec.InitContainers[0].Resources
			require.Equal(t, corev1.ResourceList{corev1.ResourceCPU: initCPU, corev1.ResourceMemory: initMemory}, init.Requests)
			require.Equal(t, init.Requests, init.Limits)

			// Neither the node nor the frozen placement is changed.
			require.Equal(t, map[string]string{"zone": "a"}, p.Node.NodeSelector)
			require.Len(t, p.Node.Resources.Requests, 1)
			require.Nil(t, p.Node.Resources.Limits)
			require.Equal(t, before, p.Resolved.Placement)
			if p.Slot != nil {
				require.Equal(t, "3", pod.Labels[names.LabelReplica])
			}
		})
	}
}

// TestBuildPodSharedMemory: shared memory is a memory volume of the
// program's container only, bounded by its memory limit; without it the pod
// is what it was. Replicas get it too, whatever their process mode.
func TestBuildPodSharedMemory(t *testing.T) {
	worker := replicaPodParams()
	worker.Resolved.Parallel.Process = v1alpha1.ProcessWorker
	for name, p := range map[string]PodParams{
		"node": testPodParams(), "replica": replicaPodParams(), "worker": worker, "credentials": credPodParams(),
	} {
		t.Run(name, func(t *testing.T) {
			plain := BuildPod(p)
			require.Nil(t, mountAt(plain.Spec.Containers[0], "/dev/shm"))
			require.Nil(t, volume(plain, "shm"))

			p.Resolved.SharedMemory = true
			pod := BuildPod(p)
			m := mountAt(pod.Spec.Containers[0], "/dev/shm")
			require.NotNil(t, m)
			require.False(t, m.ReadOnly)
			v := volume(pod, m.Name)
			require.NotNil(t, v)
			require.Equal(t, &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}, v.EmptyDir)
			require.Nil(t, mountAt(pod.Spec.InitContainers[0], "/dev/shm"))

			// The volume and its mount, last, are the only difference.
			require.Len(t, pod.Spec.Volumes, len(plain.Spec.Volumes)+1)
			pod.Spec.Volumes = pod.Spec.Volumes[:len(plain.Spec.Volumes)]
			c := &pod.Spec.Containers[0]
			require.Len(t, c.VolumeMounts, len(plain.Spec.Containers[0].VolumeMounts)+1)
			c.VolumeMounts = c.VolumeMounts[:len(plain.Spec.Containers[0].VolumeMounts)]
			require.Equal(t, plain, pod)
		})
	}
}

// TestPodIdentityEnv: every node pod names its Run and node for the shim.
// The work ID is the shim's to set: the operator sets it empty, so that
// with a shim that does not know it neither the node's env, its envFrom nor
// its image can give the program one. A user entry sets none of them.
func TestPodIdentityEnv(t *testing.T) {
	for name, p := range map[string]PodParams{"node": testPodParams(), "replica": replicaPodParams()} {
		t.Run(name, func(t *testing.T) {
			for _, k := range []string{names.EnvRunUID, names.EnvNodeID, names.EnvWorkID} {
				p.Node.Env = append(p.Node.Env, corev1.EnvVar{Name: k, Value: "mine"})
			}
			c := BuildPod(p).Spec.Containers[0]
			for k, want := range map[string]string{
				names.EnvRunUID: string(p.Run.UID),
				names.EnvNodeID: "fetch",
				names.EnvWorkID: "",
			} {
				got, ok := envValue(t, c, k)
				require.True(t, ok, k)
				require.Equal(t, want, got, k)
			}
		})
	}
}
