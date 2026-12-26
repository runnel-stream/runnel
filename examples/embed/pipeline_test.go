// Package embed holds the embedding example: pipeline.yaml, README.md and
// the stand-in model in model/. This test keeps pipeline.yaml in step with
// the product.
package embed

import (
	"os"
	"testing"

	"sigs.k8s.io/yaml"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/pipeline"
)

// TestPipelineResolves decodes pipeline.yaml strictly (a field the API no
// longer has is an error) and resolves it as the operator does when a Run
// starts. Every node is declared inline, so no image is looked up.
func TestPipelineResolves(t *testing.T) {
	b, err := os.ReadFile("pipeline.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var p v1.Pipeline
	if err := yaml.UnmarshalStrict(b, &p); err != nil {
		t.Fatalf("pipeline.yaml: %v", err)
	}
	if p.APIVersion != v1.GroupVersion.String() || p.Kind != "Pipeline" {
		t.Fatalf("apiVersion %q kind %q", p.APIVersion, p.Kind)
	}
	for _, n := range p.Spec.Nodes {
		if pipeline.NeedsImage(n) {
			t.Errorf("node %s is not declared fully inline", n.ID)
		}
	}
	if err := pipeline.ValidateStructure(p.Spec); err != nil {
		t.Fatalf("structure: %v", err)
	}
	resolved, err := pipeline.Resolve(p.Spec, nil)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	var embed *v1.ResolvedNode
	for i := range resolved {
		if resolved[i].ID == "embed" {
			embed = &resolved[i]
		}
	}
	if embed == nil || embed.Parallel == nil {
		t.Fatalf("no parallel node embed in %+v", resolved)
	}
	par := embed.Parallel
	if par.Process != v1.ProcessWorker || par.BatchBytes != 64<<10 ||
		par.DrainSeconds != 60 || par.MaxReplicas < 1 || !par.AnnouncesReady {
		t.Fatalf("embed's parallel block %+v", par)
	}
}
