package pipeline_test

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/pipeline"
)

func qty(s string) *resource.Quantity { q := resource.MustParse(s); return &q }

func dur(d time.Duration) *metav1.Duration { return &metav1.Duration{Duration: d} }

func i32(v int32) *int32 { return &v }

// parallelSpec is a source "src" feeding a node "embed" with p inline.
func parallelSpec(p *v1.Parallel) v1.PipelineSpec {
	return v1.PipelineSpec{
		Nodes: []v1.Node{{ID: "src", Image: "img"}, {ID: "embed", Image: "img", Parallel: p}},
		Edges: []v1.Edge{{From: "src", To: "embed"}},
	}
}

// parallelImages gives "src" an extractor descriptor with an ndjson output
// and "embed" an image without a descriptor, or with desc when not nil.
func parallelImages(desc *pipeline.Descriptor) map[string]*pipeline.ImageInfo {
	return map[string]*pipeline.ImageInfo{
		"src": {Entrypoint: []string{"/src"}, Descriptor: &pipeline.Descriptor{
			Category: pipeline.CategoryExtractor,
			Outputs:  []v1.Output{{Name: "output", MediaType: "application/x-ndjson"}},
		}},
		"embed": {Entrypoint: []string{"/embed"}, Descriptor: desc},
	}
}

func resolveEmbed(t *testing.T, spec v1.PipelineSpec, images map[string]*pipeline.ImageInfo) v1.ResolvedNode {
	t.Helper()
	got, err := pipeline.Resolve(spec, images)
	require.NoError(t, err)
	require.Len(t, got, 2)
	return got[1]
}

func TestParallelDefaults(t *testing.T) {
	embed := resolveEmbed(t, parallelSpec(&v1.Parallel{MaxReplicas: 2}), parallelImages(nil))
	require.Equal(t, &v1.ResolvedParallel{
		MaxReplicas:    2,
		BatchBytes:     1 << 20,
		ScaleAtBacklog: 16 << 20,
		Process:        v1.ProcessBatch,
		DrainSeconds:   30,
	}, embed.Parallel)
	require.Equal(t, v1.ProcessMode("batch"), embed.Parallel.Process)
	require.Zero(t, embed.Parallel.BatchTimeoutSeconds)
	require.Equal(t, v1.RecoveryMode(""), embed.Mode)
	require.NotNil(t, embed.Input)
	require.NotNil(t, embed.Input.LagLimit)
	require.Equal(t, int64(1<<30), *embed.Input.LagLimit)
}

func TestParallelLagLimitDefaultGrows(t *testing.T) {
	embed := resolveEmbed(t, parallelSpec(&v1.Parallel{MaxReplicas: 64, ScaleAtBacklog: qty("64Mi")}), parallelImages(nil))
	require.Equal(t, int64(64<<20), embed.Parallel.ScaleAtBacklog)
	require.NotNil(t, embed.Input.LagLimit)
	require.Equal(t, int64(2*64*64<<20), *embed.Input.LagLimit)
}

func TestParallelExplicitLagLimit(t *testing.T) {
	// maxReplicas 2 × scaleAtBacklog 16Mi: the minimum is 32Mi.
	spec := parallelSpec(&v1.Parallel{MaxReplicas: 2})
	spec.Edges[0].LagLimit = qty("16Mi")
	_, err := pipeline.Resolve(spec, parallelImages(nil))
	require.ErrorContains(t, err, "edge src.output -> embed")
	require.ErrorContains(t, err, "lagLimit")

	spec.Edges[0].LagLimit = qty("32Mi")
	embed := resolveEmbed(t, spec, parallelImages(nil))
	require.Equal(t, int64(32<<20), *embed.Input.LagLimit)

	// A lag limit that does not fit in 64 bits is rejected, not wrapped
	// into range.
	for _, bad := range []string{"18446744073743106048", "1e30", "1.5"} {
		spec.Edges[0].LagLimit = qty(bad)
		_, err = pipeline.Resolve(spec, parallelImages(nil))
		require.ErrorContains(t, err, "edge src.output -> embed", bad)
		require.ErrorContains(t, err, "lagLimit", bad)
	}

	spec.Edges[0].LagLimit = qty("0")
	embed = resolveEmbed(t, spec, parallelImages(nil))
	require.NotNil(t, embed.Input.LagLimit)
	require.Equal(t, int64(0), *embed.Input.LagLimit)
}

func TestParallelFromDescriptor(t *testing.T) {
	d, err := pipeline.ParseDescriptor(`{"name": "embedder", "category": "transformer",
		"parallel": {"maxReplicas": 4, "batchBytes": "256Ki", "process": "worker",
			"batchTimeout": "90s", "drainSeconds": 10}}`)
	require.NoError(t, err)
	require.NotNil(t, d.Parallel)
	require.Equal(t, int32(4), d.Parallel.MaxReplicas)

	spec := parallelSpec(nil)
	embed := resolveEmbed(t, spec, parallelImages(d))
	require.Equal(t, &v1.ResolvedParallel{
		MaxReplicas:         4,
		BatchBytes:          256 << 10,
		ScaleAtBacklog:      16 * 256 << 10,
		Process:             v1.ProcessWorker,
		BatchTimeoutSeconds: 90,
		DrainSeconds:        10,
	}, embed.Parallel)
	require.Empty(t, embed.Mode)

	// A descriptor may not state both a recovery mode and parallel.
	_, err = pipeline.ParseDescriptor(`{"name": "x", "category": "transformer",
		"recovery": "replay", "parallel": {"maxReplicas": 2}}`)
	require.ErrorContains(t, err, "recovery")
	require.ErrorContains(t, err, "parallel")
}

func TestParallelInlineWinsPerField(t *testing.T) {
	desc := &pipeline.Descriptor{Category: pipeline.CategoryTransformer, Parallel: &v1.Parallel{
		MaxReplicas:    4,
		BatchBytes:     qty("256Ki"),
		ScaleAtBacklog: qty("8Mi"),
		Process:        v1.ProcessWorker,
		BatchTimeout:   dur(time.Minute),
		DrainSeconds:   i32(10),
	}}
	inline := &v1.Parallel{MaxReplicas: 8, BatchBytes: qty("512Ki"), DrainSeconds: i32(0)}
	embed := resolveEmbed(t, parallelSpec(inline), parallelImages(desc))
	require.Equal(t, &v1.ResolvedParallel{
		MaxReplicas:         8,
		BatchBytes:          512 << 10,
		ScaleAtBacklog:      8 << 20,
		Process:             v1.ProcessWorker,
		BatchTimeoutSeconds: 60,
		DrainSeconds:        0,
	}, embed.Parallel)

	// Without an inline scaleAtBacklog, the default follows the merged
	// batchBytes; a batchTimeout is rounded up to whole seconds.
	desc.Parallel.ScaleAtBacklog = nil
	inline = &v1.Parallel{MaxReplicas: 8, BatchTimeout: dur(1500 * time.Millisecond)}
	embed = resolveEmbed(t, parallelSpec(inline), parallelImages(desc))
	require.Equal(t, int64(16*256<<10), embed.Parallel.ScaleAtBacklog)
	require.Equal(t, int64(2), embed.Parallel.BatchTimeoutSeconds)
	require.Equal(t, int32(10), embed.Parallel.DrainSeconds)

	// An explicit inline 0s (no limit) wins over the descriptor's minute.
	desc.Parallel.BatchTimeout = dur(time.Minute)
	inline = &v1.Parallel{MaxReplicas: 8, BatchTimeout: dur(0)}
	embed = resolveEmbed(t, parallelSpec(inline), parallelImages(desc))
	require.Zero(t, embed.Parallel.BatchTimeoutSeconds)
}

func TestParallelRejected(t *testing.T) {
	transformer := func(p *v1.Parallel, mode v1.RecoveryMode) *pipeline.Descriptor {
		return &pipeline.Descriptor{Category: pipeline.CategoryTransformer, Parallel: p, Recovery: mode}
	}
	cases := []struct {
		name   string
		spec   v1.PipelineSpec
		images map[string]*pipeline.ImageInfo
		want   []string
		// structure: ValidateStructure, which reads only inline fields,
		// rejects it as well.
		structure bool
	}{
		{
			name:      "no incoming edge",
			spec:      v1.PipelineSpec{Nodes: []v1.Node{{ID: "embed", Image: "img", Parallel: &v1.Parallel{MaxReplicas: 2}}}},
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, "is parallel", "incoming edge"},
			structure: true,
		},
		{
			name: "source",
			spec: v1.PipelineSpec{Nodes: []v1.Node{{ID: "embed", Image: "img", Parallel: &v1.Parallel{MaxReplicas: 2}}}},
			images: map[string]*pipeline.ImageInfo{"embed": {Entrypoint: []string{"/x"},
				Descriptor: &pipeline.Descriptor{Category: pipeline.CategoryExtractor}}},
			want: []string{`node "embed"`, "source"},
		},
		{
			name: "inline recovery",
			spec: func() v1.PipelineSpec {
				s := parallelSpec(&v1.Parallel{MaxReplicas: 2})
				s.Nodes[1].Recovery = v1.RecoveryReplay
				return s
			}(),
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, "recovery"},
			structure: true,
		},
		{
			name: "inline recovery, parallel from the descriptor",
			spec: func() v1.PipelineSpec {
				s := parallelSpec(nil)
				s.Nodes[1].Recovery = v1.RecoveryCheckpoint
				return s
			}(),
			images: parallelImages(transformer(&v1.Parallel{MaxReplicas: 2}, "")),
			want:   []string{`node "embed"`, "recovery"},
		},
		{
			name:   "descriptor recovery with descriptor parallel",
			spec:   parallelSpec(nil),
			images: parallelImages(transformer(&v1.Parallel{MaxReplicas: 2}, v1.RecoveryAtomic)),
			want:   []string{`node "embed"`, "recovery"},
		},
		{
			name:   "maxReplicas 0",
			spec:   parallelSpec(&v1.Parallel{MaxReplicas: 0}),
			images: parallelImages(nil),
			want:   []string{`node "embed"`, "maxReplicas", "1..64"},
		},
		{
			name:      "maxReplicas 65",
			spec:      parallelSpec(&v1.Parallel{MaxReplicas: 65}),
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, "maxReplicas", "1..64"},
			structure: true,
		},
		{
			name:      "batchBytes below 4Ki",
			spec:      parallelSpec(&v1.Parallel{MaxReplicas: 2, BatchBytes: qty("4095")}),
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, "batchBytes"},
			structure: true,
		},
		{
			name:      "batchBytes above 64Mi",
			spec:      parallelSpec(&v1.Parallel{MaxReplicas: 2, BatchBytes: qty("65Mi")}),
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, "batchBytes"},
			structure: true,
		},
		{
			name:      "batchBytes 1e30",
			spec:      parallelSpec(&v1.Parallel{MaxReplicas: 2, BatchBytes: qty("1e30")}),
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, "batchBytes 1e30", "whole number"},
			structure: true,
		},
		{
			name:      "batchBytes 2^64 + 1Mi",
			spec:      parallelSpec(&v1.Parallel{MaxReplicas: 2, BatchBytes: qty("18446744073710600192")}),
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, "batchBytes 18446744073710600192", "whole number"},
			structure: true,
		},
		{
			name:      "batchBytes fractional",
			spec:      parallelSpec(&v1.Parallel{MaxReplicas: 2, BatchBytes: qty("1.5")}),
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, "batchBytes 1500m", "whole number"},
			structure: true,
		},
		{
			name:      "scaleAtBacklog 1e30",
			spec:      parallelSpec(&v1.Parallel{MaxReplicas: 2, ScaleAtBacklog: qty("1e30")}),
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, "scaleAtBacklog 1e30", "whole number"},
			structure: true,
		},
		{
			name:      "scaleAtBacklog 2^64 + 16Mi",
			spec:      parallelSpec(&v1.Parallel{MaxReplicas: 2, ScaleAtBacklog: qty("18446744073726328832")}),
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, "scaleAtBacklog 18446744073726328832", "whole number"},
			structure: true,
		},
		{
			name:      "batchTimeout above a day",
			spec:      parallelSpec(&v1.Parallel{MaxReplicas: 2, BatchTimeout: dur(24*time.Hour + time.Second)}),
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, "batchTimeout", "24h"},
			structure: true,
		},
		{
			name:   "scaleAtBacklog below batchBytes",
			spec:   parallelSpec(&v1.Parallel{MaxReplicas: 2, BatchBytes: qty("1Mi"), ScaleAtBacklog: qty("512Ki")}),
			images: parallelImages(nil),
			want:   []string{`node "embed"`, "scaleAtBacklog"},
		},
		{
			name:      "drainSeconds negative",
			spec:      parallelSpec(&v1.Parallel{MaxReplicas: 2, DrainSeconds: i32(-1)}),
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, "drainSeconds"},
			structure: true,
		},
		{
			name:      "drainSeconds above 3600",
			spec:      parallelSpec(&v1.Parallel{MaxReplicas: 2, DrainSeconds: i32(3601)}),
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, "drainSeconds"},
			structure: true,
		},
		{
			name:      "negative batchTimeout",
			spec:      parallelSpec(&v1.Parallel{MaxReplicas: 2, BatchTimeout: dur(-time.Second)}),
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, "batchTimeout", "negative"},
			structure: true,
		},
		{
			name:      "batchTimeout below a second",
			spec:      parallelSpec(&v1.Parallel{MaxReplicas: 2, BatchTimeout: dur(500 * time.Millisecond)}),
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, "batchTimeout"},
			structure: true,
		},
		{
			name:      "unknown process",
			spec:      parallelSpec(&v1.Parallel{MaxReplicas: 2, Process: "sometimes"}),
			images:    parallelImages(nil),
			want:      []string{`node "embed"`, `"sometimes"`},
			structure: true,
		},
		{
			name:   "unknown process in the descriptor",
			spec:   parallelSpec(nil),
			images: parallelImages(transformer(&v1.Parallel{MaxReplicas: 2, Process: "often"}, "")),
			want:   []string{`node "embed"`, `"often"`},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := pipeline.Resolve(c.spec, c.images)
			require.Error(t, err)
			for _, w := range c.want {
				require.ErrorContains(t, err, w)
			}
			if c.structure {
				err := pipeline.ValidateStructure(c.spec)
				require.Error(t, err, "ValidateStructure")
				for _, w := range c.want {
					require.ErrorContains(t, err, w, "ValidateStructure")
				}
			}
		})
	}
}

func TestParallelMediaTypes(t *testing.T) {
	const ndjson = "application/x-ndjson"
	spec := func(out, in string) v1.PipelineSpec {
		s := parallelSpec(&v1.Parallel{MaxReplicas: 2})
		s.Nodes[0].Outputs = []v1.Output{{Name: "output", MediaType: out}}
		s.Nodes[1].Input = &v1.PortSpec{MediaType: in}
		return s
	}
	for _, bad := range []string{"application/json", "text/csv", "application/octet-stream"} {
		t.Run("port "+bad, func(t *testing.T) {
			_, err := pipeline.Resolve(spec(bad, "*/*"), parallelImages(nil))
			require.ErrorContains(t, err, "edge src.output -> embed")
			require.ErrorContains(t, err, `media type "`+bad+`" of port "output" must be `+ndjson)
		})
		// The port is */*, so the general compatibility check passes and
		// only the parallel rule on the node's input can reject.
		t.Run("input "+bad, func(t *testing.T) {
			_, err := pipeline.Resolve(spec("*/*", bad), parallelImages(nil))
			require.ErrorContains(t, err, `node "embed"`)
			require.ErrorContains(t, err, `parallel: input media type "`+bad+`" must be `+ndjson)
		})
	}
	for _, out := range []string{"*/*", ndjson} {
		for _, in := range []string{"*/*", ndjson} {
			_, err := pipeline.Resolve(spec(out, in), parallelImages(nil))
			require.NoError(t, err, "%s -> %s", out, in)
		}
	}
}

// TestNonParallelUnchanged: nodes without parallel resolve exactly as
// before parallel existed, down to the JSON written into Run.status.
func TestNonParallelUnchanged(t *testing.T) {
	const want = `[{"id":"fetch","image":"ghcr.io/acme/s3-extract@sha256:aaaa","argv":["/extract"],"imageArgc":1,` +
		`"mode":"checkpoint","outputs":[{"name":"output","mediaType":"application/x-ndjson"}]},` +
		`{"id":"route","image":"ghcr.io/acme/js-router@sha256:bbbb","argv":["/router","run"],"imageArgc":2,` +
		`"mode":"replay","outputs":[{"name":"eu","mediaType":"*/*"},{"name":"us","mediaType":"*/*"},` +
		`{"name":"error","mediaType":"*/*"}],"input":{"node":"fetch","port":"output"}},` +
		`{"id":"upper","image":"busybox:1.36","argv":["tr","a-z","A-Z"],"mode":"replay",` +
		`"outputs":[{"name":"output","mediaType":"*/*"}],"input":{"node":"route","port":"eu"}}]`

	got, err := pipeline.Resolve(exampleSpec(), exampleImages())
	require.NoError(t, err)
	b, err := json.Marshal(got)
	require.NoError(t, err)
	require.Equal(t, want, string(b))

	// An explicit lag limit is carried as before; an absent one stays absent.
	spec := exampleSpec()
	spec.Edges[1].LagLimit = qty("64Mi")
	got, err = pipeline.Resolve(spec, exampleImages())
	require.NoError(t, err)
	b, err = json.Marshal(got[2].Input)
	require.NoError(t, err)
	require.Equal(t, `{"node":"route","port":"eu","lagLimit":67108864}`, string(b))
	require.Nil(t, got[1].Input.LagLimit)
}

// TestNeedsImageParallelInline: an inline parallel block stands in for an
// inline recovery mode; command and outputs are still needed.
func TestNeedsImageParallelInline(t *testing.T) {
	full := v1.Node{ID: "embed", Image: "busybox:1.36", Command: []string{"cat"},
		Outputs: []v1.Output{{Name: "output"}}, Parallel: &v1.Parallel{MaxReplicas: 2}}
	require.False(t, pipeline.NeedsImage(full))

	noCommand := full
	noCommand.Command = nil
	require.True(t, pipeline.NeedsImage(noCommand), "no command")
	noOutputs := full
	noOutputs.Outputs = nil
	require.True(t, pipeline.NeedsImage(noOutputs), "no outputs")

	// The non-parallel answers are unchanged.
	plain := full
	plain.Parallel = nil
	require.True(t, pipeline.NeedsImage(plain), "neither recovery nor parallel")
	plain.Recovery = v1.RecoveryReplay
	require.False(t, pipeline.NeedsImage(plain), "inline recovery")
}

func TestParallelInlineResolvesWithoutImage(t *testing.T) {
	spec := v1.PipelineSpec{
		Nodes: []v1.Node{
			{ID: "src", Image: "busybox:1.36", Command: []string{"cat"}, Recovery: v1.RecoveryReplay,
				Outputs: []v1.Output{{Name: "output", MediaType: "application/x-ndjson"}}},
			{ID: "embed", Image: "busybox:1.36", Command: []string{"cat"},
				Outputs: []v1.Output{{Name: "output"}}, Parallel: &v1.Parallel{MaxReplicas: 2}},
		},
		Edges: []v1.Edge{{From: "src", To: "embed"}},
	}
	for _, n := range spec.Nodes {
		require.False(t, pipeline.NeedsImage(n), n.ID)
	}
	require.NoError(t, pipeline.ValidateStructure(spec))
	got, err := pipeline.Resolve(spec, nil)
	require.NoError(t, err)
	embed := got[1]
	require.Equal(t, "busybox:1.36", embed.Image)
	require.Equal(t, []string{"cat"}, embed.Argv)
	require.Empty(t, embed.Mode)
	require.Equal(t, int32(2), embed.Parallel.MaxReplicas)
	require.Equal(t, int64(1<<30), *embed.Input.LagLimit)
}

// TestReplicaPodNamesClash: a node whose ID is "<parallel node>-r<digits>"
// would have the pod names of that node's replicas.
func TestReplicaPodNamesClash(t *testing.T) {
	inline := func(id string, parallel bool) v1.Node {
		n := v1.Node{ID: id, Image: "busybox:1.36", Command: []string{"cat"}, Recovery: v1.RecoveryReplay,
			Outputs: []v1.Output{{Name: "output", MediaType: "application/x-ndjson"}}}
		if parallel {
			n.Recovery, n.Parallel = "", &v1.Parallel{MaxReplicas: 2}
		}
		return n
	}
	for _, c := range []struct {
		other    string
		parallel bool // x is parallel
		rejected bool
	}{
		{"x-r0", true, true},
		{"x-r12", true, true},
		{"x-r", true, false},
		{"x-r0a", true, false},
		{"y-r0", true, false},
		{"x-r0", false, false},
	} {
		// src feeds x; the other node reads x (or src) so the graph is valid.
		spec := v1.PipelineSpec{
			Nodes: []v1.Node{inline("src", false), inline("x", c.parallel), inline(c.other, false)},
			Edges: []v1.Edge{{From: "src", To: "x"}, {From: "x", To: c.other}},
		}
		spec.Nodes[0].Input = nil
		spec.Nodes[1].Input, spec.Nodes[2].Input = &v1.PortSpec{}, &v1.PortSpec{}
		_, err := pipeline.Resolve(spec, nil)
		serr := pipeline.ValidateStructure(spec)
		if c.rejected {
			want := fmt.Sprintf("node %q would share pod names with replicas of parallel node %q", c.other, "x")
			require.EqualError(t, err, want, "%+v", c)
			require.EqualError(t, serr, want, "%+v", c)
		} else {
			require.NoError(t, err, "%+v", c)
			require.NoError(t, serr, "%+v", c)
		}
	}
}

// TestAnnouncesReadyNeedsWorker: announcesReady is valid only with process
// worker, whether batch is stated or the default; resolution carries it,
// from the inline block or the descriptor's.
func TestAnnouncesReadyNeedsWorker(t *testing.T) {
	for _, p := range []*v1.Parallel{
		{MaxReplicas: 2, AnnouncesReady: ptrTrue()},
		{MaxReplicas: 2, AnnouncesReady: ptrTrue(), Process: v1.ProcessBatch},
	} {
		_, err := pipeline.Resolve(parallelSpec(p), parallelImages(nil))
		require.ErrorContains(t, err, "announcesReady")
		require.ErrorContains(t, err, "process worker")
	}
	embed := resolveEmbed(t, parallelSpec(&v1.Parallel{MaxReplicas: 2, Process: v1.ProcessWorker, AnnouncesReady: ptrTrue()}), parallelImages(nil))
	require.True(t, embed.Parallel.AnnouncesReady)
	desc := &pipeline.Descriptor{Category: pipeline.CategoryTransformer,
		Parallel: &v1.Parallel{MaxReplicas: 4, Process: v1.ProcessWorker, AnnouncesReady: ptrTrue()}}
	embed = resolveEmbed(t, parallelSpec(&v1.Parallel{MaxReplicas: 2}), parallelImages(desc))
	require.True(t, embed.Parallel.AnnouncesReady, "from the descriptor")
	embed = resolveEmbed(t, parallelSpec(&v1.Parallel{MaxReplicas: 2, Process: v1.ProcessWorker}), parallelImages(nil))
	require.False(t, embed.Parallel.AnnouncesReady)
}

// TestAnnouncesReadyMergedFieldByField: announcesReady is merged like every
// other field of the parallel block: the inline block wins when it sets it,
// an explicit false included; left unset, the descriptor's value holds.
func TestAnnouncesReadyMergedFieldByField(t *testing.T) {
	yes, no := true, false
	desc := &pipeline.Descriptor{Category: pipeline.CategoryTransformer,
		Parallel: &v1.Parallel{MaxReplicas: 4, Process: v1.ProcessWorker, AnnouncesReady: &yes}}

	// The descriptor's worker announces; a pipeline that runs it in batch
	// mode inline undoes announcesReady inline.
	embed := resolveEmbed(t, parallelSpec(&v1.Parallel{MaxReplicas: 2, Process: v1.ProcessBatch, AnnouncesReady: &no}), parallelImages(desc))
	require.Equal(t, v1.ProcessBatch, embed.Parallel.Process)
	require.False(t, embed.Parallel.AnnouncesReady)
	// Left unset inline, the descriptor's true holds, and is refused with
	// process batch.
	_, err := pipeline.Resolve(parallelSpec(&v1.Parallel{MaxReplicas: 2, Process: v1.ProcessBatch}), parallelImages(desc))
	require.ErrorContains(t, err, "announcesReady")

	// A pipeline whose command override runs a program that does not
	// announce opts out inline.
	embed = resolveEmbed(t, parallelSpec(&v1.Parallel{MaxReplicas: 2, AnnouncesReady: &no}), parallelImages(desc))
	require.Equal(t, v1.ProcessWorker, embed.Parallel.Process)
	require.False(t, embed.Parallel.AnnouncesReady, "an explicit false inline wins")
	embed = resolveEmbed(t, parallelSpec(&v1.Parallel{MaxReplicas: 2}), parallelImages(desc))
	require.True(t, embed.Parallel.AnnouncesReady, "unset inline: the descriptor's")
}

func ptrTrue() *bool { v := true; return &v }
