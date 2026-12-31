package mcptools

import (
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// maxGuideBytes bounds one guide: it is read whole into an agent's context.
const maxGuideBytes = 6 << 10

// get_guide lists the guides, gives one, and names the topics for a topic
// it does not have; it calls no API route.
func TestGetGuide(t *testing.T) {
	t.Parallel()
	f, cs := serveFake(t, func(w http.ResponseWriter, _ *http.Request) {
		writeJSONBody(w, http.StatusInternalServerError, `{"error":"not to be called"}`)
	})

	out := decodeOK[struct {
		Topics []struct {
			Topic   string `json:"topic"`
			Title   string `json:"title"`
			Summary string `json:"summary"`
		} `json:"topics"`
	}](t, call(t, cs, "get_guide", map[string]any{}))
	var topics []string
	for _, g := range out.Topics {
		topics = append(topics, g.Topic)
		require.NotEmpty(t, g.Title, g.Topic)
		require.NotEmpty(t, g.Summary, g.Topic)
	}
	require.Equal(t, []string{"diagnose-run", "exit-codes", "from-airflow", "gpu-runs", "memory-and-restarts"}, topics)

	for _, g := range out.Topics {
		res := call(t, cs, "get_guide", map[string]any{"topic": g.Topic})
		require.False(t, res.IsError)
		require.True(t, strings.HasPrefix(text(t, res), "# "+g.Title+"\n"+g.Summary+"\n"), g.Topic)
	}

	for _, bad := range []string{"nope", "../guides/gpu-runs", "gpu-runs.md"} {
		res := call(t, cs, "get_guide", map[string]any{"topic": bad})
		require.True(t, res.IsError, bad)
		for _, topic := range topics {
			require.Contains(t, text(t, res), topic)
		}
	}
	require.Zero(t, f.count())
}

// Every embedded guide has a title, a one-sentence summary and a body, and
// is short.
func TestGuidesShape(t *testing.T) {
	t.Parallel()
	files, err := guideFiles.ReadDir("guides")
	require.NoError(t, err)
	require.NotEmpty(t, files)
	for _, f := range files {
		topic, ok := strings.CutSuffix(f.Name(), ".md")
		require.True(t, ok, f.Name())
		b, err := guideFiles.ReadFile("guides/" + f.Name())
		require.NoError(t, err)
		require.LessOrEqual(t, len(b), maxGuideBytes, topic)
		lines := strings.SplitN(string(b), "\n", 3)
		require.Len(t, lines, 3, topic)
		require.Regexp(t, `^# \S`, lines[0], topic)
		require.Regexp(t, `^[A-Z].*[^.]\.$`, lines[1], topic)
		require.NotContains(t, lines[1], ". ", "%s: the summary is one sentence", topic)
		require.NotEmpty(t, strings.TrimSpace(lines[2]), topic)
	}
}

// A guide names only tools and guides that exist.
func TestGuidesNameRealTools(t *testing.T) {
	t.Parallel()
	_, cs := serveFake(t, func(http.ResponseWriter, *http.Request) {})
	res, err := cs.ListTools(t.Context(), nil)
	require.NoError(t, err)
	var tools []string
	for _, tl := range res.Tools {
		tools = append(tools, tl.Name)
		if tl.Name == "get_guide" {
			require.Contains(t, tl.Description, "static")
			require.Contains(t, tl.Description, "not data")
		}
	}
	tool := regexp.MustCompile("`((?:get|list|run|read|query|start|stop|wait|apply|push|install|scan)_[a-z_]+)`")
	pointer := regexp.MustCompile("guide `([a-z-]+)`")
	for _, g := range guides {
		for _, m := range tool.FindAllStringSubmatch(g.text, -1) {
			require.Contains(t, tools, m[1], g.Topic)
		}
		for _, m := range pointer.FindAllStringSubmatch(g.text, -1) {
			require.True(t, slices.ContainsFunc(guides, func(o guide) bool { return o.Topic == m[1] }), "%s names guide %s", g.Topic, m[1])
		}
	}
}

func TestInstructionsMentionGuides(t *testing.T) {
	t.Parallel()
	require.Contains(t, instructions, "Before diagnosing a run that is slow, stuck, restarting or failed, call get_guide (no topic lists them).")
}
