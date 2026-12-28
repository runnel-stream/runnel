package mcptools

import (
	"encoding/json"
	"net/http"
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"
)

// get_recipe lists the recipes, gives one with objects the apply tools
// take, and names the recipes for a name it does not have; it calls no API
// route.
func TestGetRecipe(t *testing.T) {
	t.Parallel()
	f, cs := serveFake(t, func(w http.ResponseWriter, _ *http.Request) {
		writeJSONBody(w, http.StatusInternalServerError, `{"error":"not to be called"}`)
	})

	list := decodeOK[struct {
		Recipes []struct {
			Name    string   `json:"name"`
			Title   string   `json:"title"`
			Summary string   `json:"summary"`
			Rills   []string `json:"rills"`
			Objects []string `json:"objects"`
		} `json:"recipes"`
	}](t, call(t, cs, "get_recipe", map[string]any{}))
	var names []string
	for _, r := range list.Recipes {
		names = append(names, r.Name)
		require.NotEmpty(t, r.Title, r.Name)
		require.NotEmpty(t, r.Summary, r.Name)
		require.NotEmpty(t, r.Rills, r.Name)
		require.Equal(t, "Pipeline", r.Objects[0], r.Name)
	}
	require.Equal(t, []string{"api-to-postgres", "dbt-then-slack", "first-pipeline", "kafka-to-elasticsearch",
		"postgres-to-bigquery", "queue-pytorch-inference", "s3-csv-to-postgres"}, names)

	for _, head := range list.Recipes {
		one := decodeOK[struct {
			Name    string `json:"name"`
			Readme  string `json:"readme"`
			Objects []struct {
				Kind   string `json:"kind"`
				Name   string `json:"name"`
				Object struct {
					APIVersion string         `json:"apiVersion"`
					Kind       string         `json:"kind"`
					Metadata   map[string]any `json:"metadata"`
					Spec       map[string]any `json:"spec"`
				} `json:"object"`
			} `json:"objects"`
			Params json.RawMessage `json:"params"`
		}](t, call(t, cs, "get_recipe", map[string]any{"name": head.Name}))
		require.Equal(t, head.Name, one.Name)
		require.Contains(t, one.Readme, "# "+head.Title+"\n"+head.Summary+"\n")
		require.Len(t, one.Objects, len(head.Objects))
		for i, o := range one.Objects {
			require.Equal(t, head.Objects[i], o.Kind)
			require.Equal(t, o.Kind, o.Object.Kind)
			require.Equal(t, "runnel.stream/v1alpha1", o.Object.APIVersion)
			require.Equal(t, o.Name, o.Object.Metadata["name"])
			require.NotEmpty(t, o.Object.Spec)
		}
		_, takes := one.Objects[0].Object.Spec["params"]
		require.Equal(t, takes, len(one.Params) > 0, "%s: params go with a Pipeline that takes them", head.Name)
	}

	for _, bad := range []string{"nope", "../recipes/api-to-postgres", "api-to-postgres/README.md"} {
		res := call(t, cs, "get_recipe", map[string]any{"name": bad})
		require.True(t, res.IsError, bad)
		for _, name := range names {
			require.Contains(t, text(t, res), name)
		}
	}
	require.Zero(t, f.count())
}

// A recipe's README names only tools and guides that exist.
func TestRecipesNameRealTools(t *testing.T) {
	t.Parallel()
	_, cs := serveFake(t, func(http.ResponseWriter, *http.Request) {})
	res, err := cs.ListTools(t.Context(), nil)
	require.NoError(t, err)
	var tools []string
	for _, tl := range res.Tools {
		tools = append(tools, tl.Name)
		if tl.Name == "get_recipe" {
			require.Contains(t, tl.Description, "static")
			require.Contains(t, tl.Description, "not data")
			require.Contains(t, tl.Description, "examples")
		}
	}
	tool := regexp.MustCompile("`((?:get|list|run|read|query|start|stop|wait|apply|push|install|scan)_[a-z_]+)`")
	pointer := regexp.MustCompile("guide `([a-z-]+)`")
	list := decodeOK[struct {
		Recipes []struct {
			Name string `json:"name"`
		} `json:"recipes"`
	}](t, call(t, cs, "get_recipe", map[string]any{}))
	for _, r := range list.Recipes {
		one := decodeOK[struct {
			Readme string `json:"readme"`
		}](t, call(t, cs, "get_recipe", map[string]any{"name": r.Name}))
		for _, m := range tool.FindAllStringSubmatch(one.Readme, -1) {
			require.Contains(t, tools, m[1], r.Name)
		}
		for _, m := range pointer.FindAllStringSubmatch(one.Readme, -1) {
			found := false
			for _, g := range guides {
				found = found || g.Topic == m[1]
			}
			require.True(t, found, "%s names guide %s", r.Name, m[1])
		}
	}
}

func TestInstructionsMentionRecipes(t *testing.T) {
	t.Parallel()
	require.Contains(t, instructions, "Before writing a Pipeline from nothing, call get_recipe (no name lists them)")
}
