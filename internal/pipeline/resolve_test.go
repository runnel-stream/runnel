package pipeline_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/pipeline"
)

// exampleSpec is the Pipeline of design section 6.
func exampleSpec() v1.PipelineSpec {
	return v1.PipelineSpec{
		Nodes: []v1.Node{
			{ID: "fetch", Image: "ghcr.io/acme/s3-extract:1.4.0"},
			{ID: "route", Image: "ghcr.io/acme/js-router:2.0.0",
				Outputs: []v1.Output{{Name: "eu"}, {Name: "us"}, {Name: "error"}}},
			{ID: "upper", Image: "busybox:1.36",
				Command:  []string{"tr", "a-z", "A-Z"},
				Recovery: v1.RecoveryReplay,
				Input:    &v1.PortSpec{MediaType: "*/*"},
				Outputs:  []v1.Output{{Name: "output", MediaType: "*/*"}}},
		},
		Edges: []v1.Edge{
			{From: "fetch", To: "route"},
			{From: "route", Port: "eu", To: "upper"},
		},
	}
}

func exampleImages() map[string]*pipeline.ImageInfo {
	return map[string]*pipeline.ImageInfo{
		"fetch": {
			Pinned:     "ghcr.io/acme/s3-extract@sha256:aaaa",
			Entrypoint: []string{"/extract"},
			Descriptor: &pipeline.Descriptor{
				Name: "s3-extract", Version: "1.4.0", Category: pipeline.CategoryExtractor,
				Outputs:  []v1.Output{{Name: "output", MediaType: "application/x-ndjson"}},
				Recovery: v1.RecoveryCheckpoint,
			},
		},
		"route": {
			Pinned:     "ghcr.io/acme/js-router@sha256:bbbb",
			Entrypoint: []string{"/router"},
			Cmd:        []string{"run"},
			Descriptor: &pipeline.Descriptor{
				Name: "js-router", Version: "2.0.0", Category: pipeline.CategoryTransformer,
				Input:          &v1.PortSpec{MediaType: "application/x-ndjson"},
				DynamicOutputs: true,
			},
		},
		"upper": nil,
	}
}

func TestResolveSpecExample(t *testing.T) {
	got, err := pipeline.Resolve(exampleSpec(), exampleImages())
	require.NoError(t, err)
	require.Len(t, got, 3)
	fetch, route, upper := got[0], got[1], got[2]

	require.Equal(t, "fetch", fetch.ID)
	require.Equal(t, "ghcr.io/acme/s3-extract@sha256:aaaa", fetch.Image)
	require.Equal(t, []string{"/extract"}, fetch.Argv)
	require.Equal(t, v1.RecoveryCheckpoint, fetch.Mode)
	require.Equal(t, []v1.ResolvedPort{{Name: "output", MediaType: "application/x-ndjson"}}, fetch.Outputs)
	require.Nil(t, fetch.Input)

	require.Equal(t, "route", route.ID)
	require.Equal(t, []string{"/router", "run"}, route.Argv)
	require.Equal(t, v1.RecoveryReplay, route.Mode)
	require.Equal(t, []v1.ResolvedPort{
		{Name: "eu", MediaType: "*/*"}, {Name: "us", MediaType: "*/*"}, {Name: "error", MediaType: "*/*"},
	}, route.Outputs)
	require.Equal(t, &v1.ResolvedInput{Node: "fetch", Port: "output"}, route.Input)

	require.Equal(t, "upper", upper.ID)
	require.Equal(t, "busybox:1.36", upper.Image)
	require.Equal(t, []string{"tr", "a-z", "A-Z"}, upper.Argv)
	require.Equal(t, v1.RecoveryReplay, upper.Mode)
	require.Equal(t, []v1.ResolvedPort{{Name: "output", MediaType: "*/*"}}, upper.Outputs)
	require.Equal(t, &v1.ResolvedInput{Node: "route", Port: "eu"}, upper.Input)
}

func TestArgvRules(t *testing.T) {
	image := &pipeline.ImageInfo{Entrypoint: []string{"/ep"}, Cmd: []string{"cmd-arg"}}
	cases := []struct {
		name          string
		command, args []string
		want          []string
		imageArgc     int32 // leading elements from the image
	}{
		{"neither", nil, nil, []string{"/ep", "cmd-arg"}, 2},
		{"args only", nil, []string{"a1"}, []string{"/ep", "a1"}, 1},
		{"command only", []string{"/bin/x"}, nil, []string{"/bin/x"}, 0},
		{"command and args", []string{"/bin/x"}, []string{"a1"}, []string{"/bin/x", "a1"}, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			spec := v1.PipelineSpec{Nodes: []v1.Node{{ID: "a", Image: "img", Command: c.command, Args: c.args}}}
			got, err := pipeline.Resolve(spec, map[string]*pipeline.ImageInfo{"a": image})
			require.NoError(t, err)
			require.Equal(t, c.want, got[0].Argv)
			require.Equal(t, c.imageArgc, got[0].ImageArgc)
		})
	}
}

func TestModeRules(t *testing.T) {
	desc := &pipeline.Descriptor{Category: pipeline.CategoryExtractor, Recovery: v1.RecoveryAtomic}
	img := func(d *pipeline.Descriptor) *pipeline.ImageInfo {
		return &pipeline.ImageInfo{Entrypoint: []string{"/x"}, Descriptor: d}
	}
	cases := []struct {
		name   string
		inline v1.RecoveryMode
		image  *pipeline.ImageInfo
		want   v1.RecoveryMode
	}{
		{"inline wins", v1.RecoveryCheckpoint, img(desc), v1.RecoveryCheckpoint},
		{"descriptor", "", img(desc), v1.RecoveryAtomic},
		{"default replay", "", img(nil), v1.RecoveryReplay},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			spec := v1.PipelineSpec{Nodes: []v1.Node{{ID: "a", Image: "img", Recovery: c.inline}}}
			got, err := pipeline.Resolve(spec, map[string]*pipeline.ImageInfo{"a": c.image})
			require.NoError(t, err)
			require.Equal(t, c.want, got[0].Mode)
		})
	}
}

func TestOutputRules(t *testing.T) {
	desc := &pipeline.Descriptor{
		Category: pipeline.CategoryExtractor,
		Outputs:  []v1.Output{{Name: "ok", MediaType: "text/csv"}, {Name: "bad"}},
	}
	cases := []struct {
		name   string
		inline []v1.Output
		desc   *pipeline.Descriptor
		want   []v1.ResolvedPort
	}{
		{"default port", nil, nil, []v1.ResolvedPort{{Name: "output", MediaType: "*/*"}}},
		{"descriptor ports", nil, desc,
			[]v1.ResolvedPort{{Name: "ok", MediaType: "text/csv"}, {Name: "bad", MediaType: "*/*"}}},
		{"inline overrides, media from descriptor by name", []v1.Output{{Name: "ok"}, {Name: "x"}}, desc,
			[]v1.ResolvedPort{{Name: "ok", MediaType: "text/csv"}, {Name: "x", MediaType: "*/*"}}},
		{"inline media wins", []v1.Output{{Name: "ok", MediaType: "application/json"}}, desc,
			[]v1.ResolvedPort{{Name: "ok", MediaType: "application/json"}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			spec := v1.PipelineSpec{Nodes: []v1.Node{{ID: "a", Image: "img", Outputs: c.inline}}}
			image := &pipeline.ImageInfo{Entrypoint: []string{"/x"}, Descriptor: c.desc}
			got, err := pipeline.Resolve(spec, map[string]*pipeline.ImageInfo{"a": image})
			require.NoError(t, err)
			require.Equal(t, c.want, got[0].Outputs)
		})
	}
}

func TestLagLimit(t *testing.T) {
	q := func(s string) *resource.Quantity { r := resource.MustParse(s); return &r }
	i64 := func(v int64) *int64 { return &v }
	cases := []struct {
		name string
		lag  *resource.Quantity
		want *int64
	}{
		{"absent", nil, nil},
		{"zero is unlimited", q("0"), i64(0)},
		{"binary suffix", q("64Mi"), i64(64 << 20)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			spec := v1.PipelineSpec{
				Nodes: []v1.Node{{ID: "a", Image: "img"}, {ID: "b", Image: "img"}},
				Edges: []v1.Edge{{From: "a", To: "b", LagLimit: c.lag}},
			}
			got, err := pipeline.Resolve(spec, map[string]*pipeline.ImageInfo{
				"a": {Entrypoint: []string{"/a"}}, "b": {Entrypoint: []string{"/b"}},
			})
			require.NoError(t, err)
			require.Nil(t, got[0].Input)
			require.Equal(t, &v1.ResolvedInput{Node: "a", Port: "output", LagLimit: c.want}, got[1].Input)
		})
	}
}

func TestMediaTypeCompatibility(t *testing.T) {
	cases := []struct {
		name     string
		out, in  string
		wantFail bool
	}{
		{"equal", "text/csv", "text/csv", false},
		{"wildcard output", "*/*", "text/csv", false},
		{"wildcard input", "text/csv", "*/*", false},
		{"unset is wildcard", "", "text/csv", false},
		{"mismatch", "text/csv", "application/json", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			spec := v1.PipelineSpec{
				Nodes: []v1.Node{
					{ID: "a", Image: "img", Outputs: []v1.Output{{Name: "output", MediaType: c.out}}},
					{ID: "b", Image: "img", Input: &v1.PortSpec{MediaType: c.in}},
				},
				Edges: []v1.Edge{{From: "a", To: "b"}},
			}
			_, err := pipeline.Resolve(spec, map[string]*pipeline.ImageInfo{
				"a": {Entrypoint: []string{"/a"}}, "b": {Entrypoint: []string{"/b"}},
			})
			if !c.wantFail {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "edge a.output -> b")
			require.ErrorContains(t, err, `"text/csv"`)
			require.ErrorContains(t, err, `"application/json"`)
		})
	}
}

// invalidOutput decodes a malformed outputs item the way the API server's
// objects do.
func invalidOutput(t *testing.T, item string) v1.Output {
	t.Helper()
	var o v1.Output
	require.NoError(t, json.Unmarshal([]byte(item), &o))
	require.NotEmpty(t, o.Invalid)
	return o
}

func TestResolveErrors(t *testing.T) {
	entry := &pipeline.ImageInfo{Entrypoint: []string{"/x"}}
	extractor := &pipeline.ImageInfo{Entrypoint: []string{"/x"},
		Descriptor: &pipeline.Descriptor{Category: pipeline.CategoryExtractor}}
	transformer := &pipeline.ImageInfo{Entrypoint: []string{"/x"},
		Descriptor: &pipeline.Descriptor{Category: pipeline.CategoryTransformer}}
	dynamic := &pipeline.ImageInfo{Entrypoint: []string{"/x"},
		Descriptor: &pipeline.Descriptor{Category: pipeline.CategoryTransformer, DynamicOutputs: true}}
	neg := resource.MustParse("-1")
	nodes := func(ids ...string) []v1.Node {
		var ns []v1.Node
		for _, id := range ids {
			ns = append(ns, v1.Node{ID: id, Image: "img"})
		}
		return ns
	}
	cases := []struct {
		name   string
		spec   v1.PipelineSpec
		images map[string]*pipeline.ImageInfo
		want   []string
	}{
		{
			name:   "empty argv",
			spec:   v1.PipelineSpec{Nodes: nodes("a")},
			images: map[string]*pipeline.ImageInfo{"a": {Pinned: "img@sha256:1"}},
			want:   []string{`node "a"`, "argv is empty"},
		},
		{
			name:   "no image info and no command",
			spec:   v1.PipelineSpec{Nodes: nodes("a")},
			images: nil,
			want:   []string{`node "a"`, "argv is empty"},
		},
		{
			name:   "duplicate node id",
			spec:   v1.PipelineSpec{Nodes: nodes("a", "a")},
			images: map[string]*pipeline.ImageInfo{"a": entry},
			want:   []string{`node "a"`, "duplicate node id"},
		},
		{
			name:   "unknown inline recovery",
			spec:   v1.PipelineSpec{Nodes: []v1.Node{{ID: "a", Image: "img", Recovery: "sometimes"}}},
			images: map[string]*pipeline.ImageInfo{"a": entry},
			want:   []string{`node "a"`, `"sometimes"`},
		},
		{
			name: "invalid output item",
			spec: v1.PipelineSpec{Nodes: []v1.Node{{ID: "a", Image: "img",
				Outputs: []v1.Output{{Name: "ok"}, invalidOutput(t, `{"port":"eu"}`)}}}},
			images: map[string]*pipeline.ImageInfo{"a": entry},
			want:   []string{`node "a"`, `{"port":"eu"}`},
		},
		{
			name:   "dynamic outputs without inline outputs",
			spec:   v1.PipelineSpec{Nodes: nodes("a", "b"), Edges: []v1.Edge{{From: "a", To: "b"}}},
			images: map[string]*pipeline.ImageInfo{"a": extractor, "b": dynamic},
			want:   []string{`node "b"`, "dynamic outputs"},
		},
		{
			name: "duplicate port names",
			spec: v1.PipelineSpec{Nodes: []v1.Node{{ID: "a", Image: "img",
				Outputs: []v1.Output{{Name: "x"}, {Name: "x"}}}}},
			images: map[string]*pipeline.ImageInfo{"a": entry},
			want:   []string{`node "a"`, `duplicate output port "x"`},
		},
		{
			name:   "edge from unknown node",
			spec:   v1.PipelineSpec{Nodes: nodes("b"), Edges: []v1.Edge{{From: "ghost", To: "b"}}},
			images: map[string]*pipeline.ImageInfo{"b": entry},
			want:   []string{"edge ghost.output -> b", `unknown node "ghost"`},
		},
		{
			name:   "edge to unknown node",
			spec:   v1.PipelineSpec{Nodes: nodes("a"), Edges: []v1.Edge{{From: "a", To: "ghost"}}},
			images: map[string]*pipeline.ImageInfo{"a": entry},
			want:   []string{"edge a.output -> ghost", `unknown node "ghost"`},
		},
		{
			name: "edge names a missing port",
			spec: v1.PipelineSpec{
				Nodes: []v1.Node{{ID: "a", Image: "img", Outputs: []v1.Output{{Name: "eu"}, {Name: "us"}}},
					{ID: "b", Image: "img"}},
				Edges: []v1.Edge{{From: "a", Port: "asia", To: "b"}},
			},
			images: map[string]*pipeline.ImageInfo{"a": entry, "b": entry},
			want:   []string{"edge a.asia -> b", `node "a" has no port "asia"`, "valid ports: eu, us"},
		},
		{
			name:   "edge into an extractor",
			spec:   v1.PipelineSpec{Nodes: nodes("a", "b"), Edges: []v1.Edge{{From: "a", To: "b"}}},
			images: map[string]*pipeline.ImageInfo{"a": extractor, "b": extractor},
			want:   []string{"edge a.output -> b", `node "b" has no input`},
		},
		{
			name: "two incoming edges",
			spec: v1.PipelineSpec{Nodes: nodes("a", "b", "c"),
				Edges: []v1.Edge{{From: "a", To: "c"}, {From: "b", To: "c"}}},
			images: map[string]*pipeline.ImageInfo{"a": extractor, "b": extractor, "c": entry},
			want:   []string{"edge b.output -> c", `node "c" already has an incoming edge`},
		},
		{
			name:   "descriptor input without incoming edge",
			spec:   v1.PipelineSpec{Nodes: nodes("a")},
			images: map[string]*pipeline.ImageInfo{"a": transformer},
			want:   []string{`node "a"`, "no incoming edge"},
		},
		{
			name:   "inline input without incoming edge",
			spec:   v1.PipelineSpec{Nodes: []v1.Node{{ID: "a", Image: "img", Input: &v1.PortSpec{}}}},
			images: map[string]*pipeline.ImageInfo{"a": entry},
			want:   []string{`node "a"`, "no incoming edge"},
		},
		{
			name:   "startAfterInput without incoming edge",
			spec:   v1.PipelineSpec{Nodes: []v1.Node{{ID: "a", Image: "img", StartAfterInput: true}}},
			images: map[string]*pipeline.ImageInfo{"a": entry},
			want:   []string{`node "a"`, "startAfterInput needs an incoming edge"},
		},
		{
			name: "startAfterInput on a parallel node",
			spec: v1.PipelineSpec{Nodes: []v1.Node{{ID: "a", Image: "img"},
				{ID: "b", Image: "img", StartAfterInput: true, Parallel: &v1.Parallel{MaxReplicas: 2}}},
				Edges: []v1.Edge{{From: "a", To: "b"}}},
			images: map[string]*pipeline.ImageInfo{"a": extractor, "b": entry},
			want:   []string{`node "b"`, "startAfterInput is not allowed on a parallel node"},
		},
		{
			name: "cycle",
			spec: v1.PipelineSpec{Nodes: nodes("a", "b", "c"),
				Edges: []v1.Edge{{From: "b", To: "c"}, {From: "c", To: "b"}}},
			images: map[string]*pipeline.ImageInfo{"a": extractor, "b": entry, "c": entry},
			want:   []string{"cycle", "b -> c -> b"},
		},
		{
			name: "negative lag limit",
			spec: v1.PipelineSpec{Nodes: nodes("a", "b"),
				Edges: []v1.Edge{{From: "a", To: "b", LagLimit: &neg}}},
			images: map[string]*pipeline.ImageInfo{"a": extractor, "b": entry},
			want:   []string{"edge a.output -> b", "lagLimit", "-1"},
		},
		{
			name: "first error in spec order: nodes before edges",
			spec: v1.PipelineSpec{
				Nodes: []v1.Node{{ID: "a", Image: "img"}, {ID: "b", Image: "img",
					Outputs: []v1.Output{{Name: "x"}, {Name: "x"}}}},
				Edges: []v1.Edge{{From: "ghost", To: "a"}},
			},
			images: map[string]*pipeline.ImageInfo{"a": entry, "b": entry},
			want:   []string{`node "b"`, "duplicate output port"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := pipeline.Resolve(c.spec, c.images)
			require.Error(t, err)
			for _, w := range c.want {
				require.ErrorContains(t, err, w)
			}
		})
	}
}

func TestValidateStructure(t *testing.T) {
	require.NoError(t, pipeline.ValidateStructure(exampleSpec()))

	bad := exampleSpec()
	bad.Nodes[1].Outputs = append(bad.Nodes[1].Outputs, invalidOutput(t, `3`))
	require.ErrorContains(t, pipeline.ValidateStructure(bad), `node "route"`)
	require.ErrorContains(t, pipeline.ValidateStructure(bad), "got 3")

	bad = exampleSpec()
	bad.Edges[1].Port = "asia"
	err := pipeline.ValidateStructure(bad)
	require.ErrorContains(t, err, "edge route.asia -> upper")
	require.ErrorContains(t, err, "valid ports: eu, us, error")

	bad = exampleSpec()
	bad.Edges = append(bad.Edges, v1.Edge{From: "upper", To: "route"})
	require.ErrorContains(t, pipeline.ValidateStructure(bad), "already has an incoming edge")

	bad = exampleSpec()
	bad.Edges[0] = v1.Edge{From: "upper", To: "route"}
	require.ErrorContains(t, pipeline.ValidateStructure(bad), "cycle")

	// A fully inline node is checked completely: its input needs an edge.
	bad = exampleSpec()
	bad.Edges = bad.Edges[:1]
	require.ErrorContains(t, pipeline.ValidateStructure(bad), `node "upper"`)
}

func TestNeedsImage(t *testing.T) {
	full := v1.Node{ID: "a", Image: "img", Command: []string{"x"}, Recovery: v1.RecoveryReplay,
		Outputs: []v1.Output{{Name: "output"}}}
	require.False(t, pipeline.NeedsImage(full))
	for name, n := range map[string]v1.Node{
		"no command":  {ID: "a", Image: "img", Recovery: full.Recovery, Outputs: full.Outputs},
		"no recovery": {ID: "a", Image: "img", Command: full.Command, Outputs: full.Outputs},
		"no outputs":  {ID: "a", Image: "img", Command: full.Command, Recovery: full.Recovery},
	} {
		require.True(t, pipeline.NeedsImage(n), name)
	}
}

func TestParseDescriptor(t *testing.T) {
	d, err := pipeline.ParseDescriptor(`{
		"name": "js-router", "version": "2.0.0", "category": "transformer",
		"input": {"mediaType": "application/x-ndjson"},
		"outputs": ["eu", {"name": "us", "mediaType": "text/csv"}],
		"dynamicOutputs": true, "recovery": "checkpoint",
		"configSchema": {"type": "object"}
	}`)
	require.NoError(t, err)
	require.Equal(t, "js-router", d.Name)
	require.Equal(t, "2.0.0", d.Version)
	require.Equal(t, pipeline.CategoryTransformer, d.Category)
	require.Equal(t, &v1.PortSpec{MediaType: "application/x-ndjson"}, d.Input)
	require.Equal(t, []v1.Output{{Name: "eu"}, {Name: "us", MediaType: "text/csv"}}, d.Outputs)
	require.True(t, d.DynamicOutputs)
	require.Equal(t, v1.RecoveryCheckpoint, d.Recovery)
	require.JSONEq(t, `{"type":"object"}`, string(d.ConfigSchema))

	d, err = pipeline.ParseDescriptor(`{"name": "x", "category": "extractor"}`)
	require.NoError(t, err)
	require.Nil(t, d.Input)
	require.Empty(t, d.Recovery)

	for label, want := range map[string]string{
		`not json`:                            "descriptor",
		`{"name": "x", "category": "filter"}`: `"filter"`,
		`{"name": "x"}`:                       "category",
		`{"name": "x", "category": "loader", "recovery": "sometimes"}`:    `"sometimes"`,
		`{"name": "x", "category": "loader", "outputs": ["ok", 7]}`:       "outputs[1]",
		`{"name": "x", "category": "loader", "outputs": [{"port": "a"}]}`: `{"port": "a"}`,
	} {
		_, err := pipeline.ParseDescriptor(label)
		require.ErrorContains(t, err, want, label)
	}
}

// TestPortNames: output port names follow one rule, checked for inline and
// descriptor ports by ValidateStructure and Resolve, naming node and port.
func TestPortNames(t *testing.T) {
	for _, good := range []string{"output", "eu", "A1", "x_y-z", "0", strings.Repeat("a", 63)} {
		require.True(t, pipeline.ValidPortName(good), good)
	}
	for _, bad := range []string{"", "a/b", "..", ".", "-a", "_a", "a.b", "a b", strings.Repeat("a", 64), "ü"} {
		require.False(t, pipeline.ValidPortName(bad), bad)
	}

	entry := &pipeline.ImageInfo{Entrypoint: []string{"/x"}}
	for _, bad := range []string{"a/b", "..", "."} {
		inline := v1.PipelineSpec{Nodes: []v1.Node{{ID: "n", Image: "img", Outputs: []v1.Output{{Name: bad}}}}}
		for name, err := range map[string]error{
			"validate": pipeline.ValidateStructure(inline),
			"resolve": func() error {
				_, err := pipeline.Resolve(inline, map[string]*pipeline.ImageInfo{"n": entry})
				return err
			}(),
		} {
			require.ErrorContains(t, err, `node "n"`, name)
			require.ErrorContains(t, err, fmt.Sprintf("%q", bad), name)
		}

		desc := &pipeline.ImageInfo{Entrypoint: []string{"/x"}, Descriptor: &pipeline.Descriptor{
			Category: pipeline.CategoryExtractor, Outputs: []v1.Output{{Name: bad}}}}
		_, err := pipeline.Resolve(v1.PipelineSpec{Nodes: []v1.Node{{ID: "d", Image: "img"}}}, map[string]*pipeline.ImageInfo{"d": desc})
		require.ErrorContains(t, err, `node "d"`)
		require.ErrorContains(t, err, fmt.Sprintf("%q", bad))
	}
}

// A negative retention.afterEnd is refused; 0 (delete at the next sweep)
// and an absent one (kept) are accepted, as is trimConsumed.
func TestValidateRetention(t *testing.T) {
	spec := exampleSpec()
	require.NoError(t, pipeline.ValidateStructure(spec))
	spec.Retention = &v1.Retention{TrimConsumed: true}
	require.NoError(t, pipeline.ValidateStructure(spec))
	spec.Retention.AfterEnd = &metav1.Duration{}
	require.NoError(t, pipeline.ValidateStructure(spec))
	spec.Retention.AfterEnd = &metav1.Duration{Duration: 24 * time.Hour}
	require.NoError(t, pipeline.ValidateStructure(spec))
	spec.Retention.AfterEnd = &metav1.Duration{Duration: -time.Second}
	err := pipeline.ValidateStructure(spec)
	require.ErrorContains(t, err, "retention.afterEnd")
	require.ErrorContains(t, err, "negative")

	// retention.recordBytes: 0 and whole sizes are accepted; negative or
	// fractional ones are refused.
	spec.Retention.AfterEnd = nil
	for _, ok := range []string{"0", "256Mi", "1G"} {
		q := resource.MustParse(ok)
		spec.Retention.RecordBytes = &q
		require.NoError(t, pipeline.ValidateStructure(spec), ok)
	}
	for _, bad := range []string{"-1", "500m"} {
		q := resource.MustParse(bad)
		spec.Retention.RecordBytes = &q
		require.ErrorContains(t, pipeline.ValidateStructure(spec), "retention.recordBytes", bad)
	}
}

// TestRillNode: a rill node never needs a registry lookup; its image info
// comes from the Rill. ValidateStructure checks it only as far as its
// inline fields allow, and Resolve freezes its name with the pinned image.
func TestRillNode(t *testing.T) {
	n := v1.Node{ID: "sink", Rill: "devnull@1.0.0"}
	require.False(t, pipeline.NeedsImage(n))
	full := v1.Node{ID: "sink", Rill: "devnull@1.0.0", Command: []string{"x"}, Recovery: v1.RecoveryReplay,
		Outputs: []v1.Output{{Name: "output"}}}
	require.False(t, pipeline.NeedsImage(full))

	src := v1.Node{ID: "src", Image: "busybox:1.36", Command: []string{"cat"}, Recovery: v1.RecoveryReplay,
		Outputs: []v1.Output{{Name: "output"}}}
	spec := v1.PipelineSpec{
		Nodes: []v1.Node{src, n},
		Edges: []v1.Edge{{From: "src", Port: "output", To: "sink"}},
	}
	require.NoError(t, pipeline.ValidateStructure(spec))

	info := &pipeline.ImageInfo{
		Pinned:     "ghcr.io/runnel-stream/devnull@sha256:" + strings.Repeat("a", 64),
		Entrypoint: []string{"/devnull"},
		Descriptor: &pipeline.Descriptor{Name: "devnull", Version: "1.0.0", Category: pipeline.CategorySink,
			Input: &v1.PortSpec{MediaType: "*/*"}},
	}
	got, err := pipeline.Resolve(spec, map[string]*pipeline.ImageInfo{"sink": info})
	require.NoError(t, err)
	require.Equal(t, info.Pinned, got[1].Image)
	require.Equal(t, "devnull@1.0.0", got[1].Rill)
	require.Equal(t, []string{"/devnull"}, got[1].Argv)
	require.Empty(t, got[0].Rill)

	_, err = pipeline.Resolve(spec, nil)
	require.ErrorContains(t, err, `node "sink": rill devnull@1.0.0 was not resolved`)
}

// TestPullSecretCopyNotNameable: no node may name the operator's copy of a
// registry pull secret (runnel-pull-*) in any Secret reference; only the
// operator attaches it, to the pods of rill nodes.
func TestPullSecretCopyNotNameable(t *testing.T) {
	const copyName = "runnel-pull-starter"
	base := func() v1.Node {
		return v1.Node{ID: "a", Image: "busybox:1.36", Command: []string{"cat"}, Recovery: v1.RecoveryReplay,
			Outputs: []v1.Output{{Name: "output"}}}
	}
	for field, mutate := range map[string]func(*v1.Node){
		"imagePullSecrets[0]": func(n *v1.Node) {
			n.ImagePullSecrets = []corev1.LocalObjectReference{{Name: copyName}}
		},
		"env[1].valueFrom.secretKeyRef": func(n *v1.Node) {
			n.Env = []corev1.EnvVar{{Name: "A", Value: "x"}, {Name: "B", ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: copyName}, Key: ".dockerconfigjson"}}}}
		},
		"envFrom[0].secretRef": func(n *v1.Node) {
			n.EnvFrom = []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: copyName}}}}
		},
	} {
		for _, rill := range []bool{false, true} {
			n := base()
			if rill {
				n.Image, n.Rill = "", "starter@1.0.0"
			}
			mutate(&n)
			spec := v1.PipelineSpec{Nodes: []v1.Node{n}}
			err := pipeline.ValidateStructure(spec)
			require.ErrorContains(t, err, `node "a": `+field+` names Secret "runnel-pull-starter"`, field)
			require.ErrorContains(t, err, "runnel-pull-", field)
			info := &pipeline.ImageInfo{Pinned: "x/y@sha256:" + strings.Repeat("a", 64)}
			_, err = pipeline.Resolve(spec, map[string]*pipeline.ImageInfo{"a": info})
			require.ErrorContains(t, err, field, "Resolve refuses it too")
		}
	}
	// Other Secrets stay allowed.
	n := base()
	n.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "regcred"}}
	require.NoError(t, pipeline.ValidateStructure(v1.PipelineSpec{Nodes: []v1.Node{n}}))
}

// TestSharedMemoryRules: the node's sharedMemory wins, false included; unset
// takes the descriptor's.
func TestSharedMemoryRules(t *testing.T) {
	yes, no := true, false
	on := &pipeline.Descriptor{Category: pipeline.CategorySource, SharedMemory: true}
	off := &pipeline.Descriptor{Category: pipeline.CategorySource}
	for i, c := range []struct {
		node *bool
		desc *pipeline.Descriptor
		want bool
	}{{nil, nil, false}, {nil, on, true}, {&no, on, false}, {&yes, off, true}, {&yes, nil, true},
		{&yes, on, true}, {&no, off, false}, {&no, nil, false}} {
		spec := v1.PipelineSpec{Nodes: []v1.Node{{ID: "a", Image: "img", SharedMemory: c.node}}}
		got, err := pipeline.Resolve(spec, map[string]*pipeline.ImageInfo{"a": {Entrypoint: []string{"/x"}, Descriptor: c.desc}})
		require.NoError(t, err)
		require.Equal(t, c.want, got[0].SharedMemory, i)
	}
}
