// Package recipes holds the ready-made pipelines that ship with Runnel: one
// folder per recipe, with a README.md, a pipeline.yaml, and where the recipe
// has them a queue.yaml, a schedule.yaml, a notifier.yaml and a params.json
// (params a Run of the Pipeline can be started with). An agent reads them
// through the console's get_recipe tool; a person reads the folders.
//
// A README's first line is "# Title" and its second a summary of one
// sentence. The hosts, buckets and names in a recipe are examples: whoever
// uses one changes them.
package recipes

import (
	"embed"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"sigs.k8s.io/yaml"
)

//go:embed */README.md */*.yaml */*.json
var files embed.FS

// objectFiles are the object files of a recipe, in the order to apply them:
// a Queue, a Schedule and a Notifier name the Pipeline.
var objectFiles = []struct{ file, kind string }{
	{"pipeline.yaml", "Pipeline"},
	{"queue.yaml", "Queue"},
	{"schedule.yaml", "Schedule"},
	{"notifier.yaml", "Notifier"},
}

type (
	// Object is one object of a recipe.
	Object struct {
		Kind string `json:"kind"`
		Name string `json:"name"`
		// File is the object's file in the recipe's folder.
		File string `json:"file"`
		// Object is the object as JSON, as the apply tools take it.
		Object json.RawMessage `json:"object"`
		yaml   string
	}
	// Recipe is one recipe.
	Recipe struct {
		Name    string `json:"name"`
		Title   string `json:"title"`
		Summary string `json:"summary"`
		// Rills are the rills the Pipeline's nodes name, each name@version,
		// sorted.
		Rills   []string `json:"rills"`
		Readme  string   `json:"readme"`
		Objects []Object `json:"objects"`
		// Params are params a Run of the Pipeline can be started with; nil
		// when the Pipeline takes none.
		Params json.RawMessage `json:"params,omitempty"`
	}
)

// YAML is the object's file as it is written, comments included.
func (o Object) YAML() string { return o.yaml }

var all = load()

// All is every recipe, by name.
func All() []Recipe { return all }

// Get is the recipe of that name.
func Get(name string) (Recipe, bool) {
	i := slices.IndexFunc(all, func(r Recipe) bool { return r.Name == name })
	if i < 0 {
		return Recipe{}, false
	}
	return all[i], true
}

// load reads the embedded recipes. They are part of the binary, and
// recipes_test.go checks every one, so a fault here is a programming error.
func load() []Recipe {
	dirs, err := files.ReadDir(".")
	if err != nil {
		panic(err)
	}
	var out []Recipe
	for _, d := range dirs { // ReadDir sorts by name
		r, err := loadOne(d.Name())
		if err != nil {
			panic(fmt.Sprintf("recipe %s: %v", d.Name(), err))
		}
		out = append(out, r)
	}
	return out
}

func loadOne(name string) (Recipe, error) {
	readme, err := files.ReadFile(name + "/README.md")
	if err != nil {
		return Recipe{}, err
	}
	title, rest, _ := strings.Cut(string(readme), "\n")
	summary, _, _ := strings.Cut(rest, "\n")
	r := Recipe{Name: name, Title: strings.TrimPrefix(title, "# "), Summary: summary, Readme: string(readme)}
	for _, f := range objectFiles {
		b, err := files.ReadFile(name + "/" + f.file)
		if err != nil {
			continue // the recipe has no such object
		}
		j, err := yaml.YAMLToJSON(b)
		if err != nil {
			return Recipe{}, fmt.Errorf("%s: %w", f.file, err)
		}
		var head struct {
			Kind     string `json:"kind"`
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec struct {
				Nodes []struct {
					Rill string `json:"rill"`
				} `json:"nodes"`
			} `json:"spec"`
		}
		if err := json.Unmarshal(j, &head); err != nil {
			return Recipe{}, fmt.Errorf("%s: %w", f.file, err)
		}
		if head.Kind != f.kind {
			return Recipe{}, fmt.Errorf("%s: kind %q, want %s", f.file, head.Kind, f.kind)
		}
		r.Objects = append(r.Objects, Object{Kind: f.kind, Name: head.Metadata.Name, File: f.file, Object: j, yaml: string(b)})
		for _, n := range head.Spec.Nodes {
			if n.Rill != "" && !slices.Contains(r.Rills, n.Rill) {
				r.Rills = append(r.Rills, n.Rill)
			}
		}
	}
	slices.Sort(r.Rills)
	if len(r.Objects) == 0 || r.Objects[0].Kind != "Pipeline" {
		return Recipe{}, fmt.Errorf("no pipeline.yaml")
	}
	if b, err := files.ReadFile(name + "/params.json"); err == nil {
		if !json.Valid(b) {
			return Recipe{}, fmt.Errorf("params.json is not JSON")
		}
		r.Params = json.RawMessage(strings.TrimSpace(string(b)))
	}
	return r, nil
}
