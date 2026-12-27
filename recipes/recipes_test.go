package recipes_test

import (
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/operator"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/recipes"
)

// maxReadmeBytes bounds one README: an agent reads it whole.
const maxReadmeBytes = 6 << 10

// descriptor is the descriptor of a rill of this repository, which must be
// at the version the recipe names: the version `runnel install` installs.
func descriptor(t *testing.T, ref string) *pipeline.Descriptor {
	t.Helper()
	name, version, ok := strings.Cut(ref, "@")
	require.True(t, ok, ref)
	b, err := os.ReadFile("../rills/" + name + "/descriptor.json")
	require.NoError(t, err, ref)
	var head struct {
		Version string `json:"version"`
	}
	require.NoError(t, json.Unmarshal(b, &head))
	require.Equal(t, head.Version, version, "%s: the repository has %s@%s", ref, name, head.Version)
	d, err := pipeline.ParseDescriptor(string(b))
	require.NoError(t, err, ref)
	return d
}

// Every recipe's README has a title, a one-sentence summary and a body, and
// is short.
func TestReadmes(t *testing.T) {
	t.Parallel()
	require.NotEmpty(t, recipes.All())
	for _, r := range recipes.All() {
		require.LessOrEqual(t, len(r.Readme), maxReadmeBytes, r.Name)
		lines := strings.SplitN(r.Readme, "\n", 3)
		require.Len(t, lines, 3, r.Name)
		require.Regexp(t, `^# \S`, lines[0], r.Name)
		require.Regexp(t, `^[A-Z].*[^.]\.$`, lines[1], r.Name)
		require.NotContains(t, lines[1], ". ", "%s: the summary is one sentence", r.Name)
		require.Equal(t, lines[1], r.Summary)
		// Whoever starts from a recipe is told how far it was tried.
		require.Contains(t, r.Readme, "\n## Tested\n", r.Name)
		for _, o := range r.Objects {
			require.Contains(t, r.Readme, "`"+o.Name+"`", "%s: the README names its %s", r.Name, o.Kind)
		}
	}
}

// Every recipe's Pipeline is one the operator would start: it decodes
// strictly, resolves against the descriptors of the rills it names, and
// each node's config, rendered with the recipe's params, matches its rill's
// config schema. Its credentials are of kinds its rill asks for, and the
// README names each.
func TestPipelines(t *testing.T) {
	t.Parallel()
	installed := map[string]string{}
	b, err := os.ReadFile("../internal/install/rills.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(b, &installed))

	for _, r := range recipes.All() {
		t.Run(r.Name, func(t *testing.T) {
			var p v1.Pipeline
			require.NoError(t, yaml.UnmarshalStrict([]byte(r.Objects[0].YAML()), &p))
			require.Equal(t, v1.GroupVersion.String(), p.APIVersion)
			require.Equal(t, r.Name, p.Name, "the Pipeline has the folder's name")
			require.Empty(t, p.Namespace)
			require.NoError(t, pipeline.ValidateStructure(p.Spec))

			images := map[string]*pipeline.ImageInfo{}
			for _, n := range p.Spec.Nodes {
				require.NotEmpty(t, n.Rill, "node %s: a recipe uses rills only", n.ID)
				name, version, _ := strings.Cut(n.Rill, "@")
				require.Equal(t, installed[name], version, "node %s: %s is not the installed version", n.ID, n.Rill)
				d := descriptor(t, n.Rill)
				images[n.ID] = &pipeline.ImageInfo{Pinned: "example.com/" + name + "@sha256:" + strings.Repeat("0", 64), Entrypoint: []string{"/" + name}, Descriptor: d}
				for kind, cred := range n.Credentials {
					found := false
					for _, need := range d.Needs {
						found = found || string(need.Kind) == string(kind)
					}
					require.True(t, found, "node %s: %s has no need of kind %s", n.ID, n.Rill, kind)
					require.Contains(t, r.Readme, "`"+cred+"`", "the README names the credential of node %s", n.ID)
				}
			}
			_, err := pipeline.Resolve(p.Spec, images)
			require.NoError(t, err)

			var schema []byte
			if p.Spec.Params != nil {
				schema = p.Spec.Params.Raw
				require.NotNil(t, r.Params, "a Pipeline with params has a params.json")
			} else {
				require.Nil(t, r.Params, "params.json without params in the Pipeline")
			}
			given := []byte(`{}`)
			if r.Params != nil {
				given = r.Params
			}
			effective, err := params.Effective(schema, given)
			require.NoError(t, err)
			run := &v1.Run{ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "ns", UID: "00000000-0000-0000-0000-000000000001"}}
			cm, err := operator.BuildConfigMap(run, p.Spec, effective)
			require.NoError(t, err)
			for _, n := range p.Spec.Nodes {
				d := images[n.ID].Descriptor
				if len(d.ConfigSchema) == 0 {
					continue
				}
				rendered, ok := cm.Data[n.ID+".json"]
				if !ok {
					rendered = "{}"
				}
				var raw []byte
				if n.Config != nil {
					raw = n.Config.Raw
				}
				require.NoError(t, params.CheckRenderedConfig(d.ConfigSchema, raw, []byte(rendered)), "node %s", n.ID)
			}
		})
	}
}

// A recipe's other objects decode strictly and name its Pipeline.
func TestOtherObjects(t *testing.T) {
	t.Parallel()
	for _, r := range recipes.All() {
		for _, o := range r.Objects[1:] {
			var ref, pipelines []string
			switch o.Kind {
			case "Queue":
				var q v1.Queue
				require.NoError(t, yaml.UnmarshalStrict([]byte(o.YAML()), &q), r.Name)
				ref = []string{q.Spec.PipelineRef.Name}
			case "Schedule":
				var s v1.Schedule
				require.NoError(t, yaml.UnmarshalStrict([]byte(o.YAML()), &s), r.Name)
				ref = []string{s.Spec.PipelineRef.Name}
				require.Len(t, strings.Fields(s.Spec.Cron), 5, r.Name)
			case "Notifier":
				var n v1.Notifier
				require.NoError(t, yaml.UnmarshalStrict([]byte(o.YAML()), &n), r.Name)
				pipelines = n.Spec.Pipelines
				ref = pipelines
				require.NotEmpty(t, ref, "%s: the Notifier names the Pipeline", r.Name)
				require.Contains(t, r.Readme, "`"+n.Spec.SecretRef.Name+"`", r.Name)
			default:
				t.Fatalf("%s: kind %s", r.Name, o.Kind)
			}
			for _, name := range ref {
				require.Equal(t, r.Name, name, "%s %s", o.Kind, o.Name)
			}
			require.NotEmpty(t, o.Name)
			require.True(t, json.Valid(o.Object))
		}
	}
}

// The names in a recipe are examples: no real host, project or address.
func TestOnlyExampleNames(t *testing.T) {
	t.Parallel()
	host := regexp.MustCompile(`[a-z0-9.-]+\.(?:com|io|net|org|stream|cloud)\b`)
	for _, r := range recipes.All() {
		for _, o := range r.Objects {
			for _, h := range host.FindAllString(o.YAML(), -1) {
				ok := strings.HasSuffix(h, "example.com") || h == "github.com" || h == v1.GroupVersion.Group
				require.True(t, ok, "%s %s: host %s", r.Name, o.File, h)
			}
		}
	}
}
