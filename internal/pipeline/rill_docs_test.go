package pipeline_test

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
)

// The Pipeline in the docs of the pytorch rill is valid as it stands.
// (rills/pytorch runs its program, and compares it with the guide's.)
func TestPytorchDocsPipeline(t *testing.T) {
	b, err := os.ReadFile("../../rills/pytorch/descriptor.json")
	require.NoError(t, err)
	rill, err := pipeline.ParseDescriptor(string(b))
	require.NoError(t, err)
	_, text, ok := strings.Cut(rill.Docs, "```yaml\n")
	require.True(t, ok)
	text, _, ok = strings.Cut(text, "```")
	require.True(t, ok)

	var p v1.Pipeline
	require.NoError(t, yaml.UnmarshalStrict([]byte(text), &p))
	require.NoError(t, params.CheckPlaceholders(p.Spec))
	inline := &pipeline.Descriptor{Category: pipeline.CategorySource}
	images := map[string]*pipeline.ImageInfo{
		"start": {Pinned: "img@sha256:0", Entrypoint: []string{"/x"}, Descriptor: inline},
		"train": {Pinned: "img@sha256:0", Entrypoint: []string{"/x"}, Descriptor: rill},
	}
	got, err := pipeline.Resolve(p.Spec, images)
	require.NoError(t, err)
	require.True(t, got[1].SharedMemory)
	require.Equal(t, v1.RecoveryAtomic, got[1].Mode)

	// The needs that the docs give for S3 fit the same node.
	_, text, ok = strings.Cut(rill.Docs, "```yaml\nneeds:\n")
	require.True(t, ok)
	text, _, _ = strings.Cut(text, "```")
	s3 := *p.Spec.DeepCopy()
	require.NoError(t, yaml.UnmarshalStrict([]byte("needs:\n"+text), &s3.Nodes[1]))
	require.Len(t, s3.Nodes[1].Needs, 1)
	require.True(t, s3.Nodes[1].Needs[0].Optional)
	require.Equal(t, rill.Needs[1].Permissions.Actions, s3.Nodes[1].Needs[0].Permissions.Actions)
	_, err = pipeline.Resolve(s3, images)
	require.NoError(t, err)

	raw := p.Spec.Nodes[1].Config.Raw
	errs, err := params.ValidateConfig(rill.ConfigSchema, raw)
	require.NoError(t, err)
	require.Empty(t, errs)
	values, err := params.Effective(p.Spec.Params.Raw, []byte(`{"job": "a"}`))
	require.NoError(t, err)
	config, err := params.RenderConfig(raw, values)
	require.NoError(t, err)
	require.NoError(t, params.CheckRenderedConfig(rill.ConfigSchema, raw, config))
	require.Contains(t, string(config), `"gs://my-data/ckpt/a/"`)
	_, err = params.Effective(p.Spec.Params.Raw, []byte(`{"job": ""}`))
	require.Error(t, err, "an empty job is refused")
}
