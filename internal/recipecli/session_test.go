package recipecli

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func session(t *testing.T, conn connectFunc) *Session {
	t.Helper()
	c, stop, err := conn(context.Background(), &options{}, io.Discard)
	require.NoError(t, err)
	return &Session{c: c, stop: stop}
}

func TestSessionStartRecipe(t *testing.T) {
	fast(t)
	c, conn := newConsole(t)
	s := session(t, conn)
	n, err := s.Projects(context.Background())
	require.NoError(t, err)
	require.Zero(t, n)

	var out strings.Builder
	pipeline, run, err := s.StartRecipe(context.Background(), "first-pipeline", "demo", "dev", []string{"orders.delayMs=20", "orders.generate.count=3000"}, &out)
	require.NoError(t, err)
	require.Equal(t, "first-pipeline", pipeline)
	require.Equal(t, "first-pipeline-abc12", run)
	require.True(t, c.envExists, "the project and environment are made")
	require.True(t, c.rills["js@0.2.1"], "the rills are installed")
	require.Len(t, c.started, 1)
	require.Zero(t, c.runLooks, "it does not wait for the Run")
	orders := c.puts["pipeline/first-pipeline"]["spec"].(map[string]any)["nodes"].([]any)[0].(map[string]any)["config"].(map[string]any)
	require.EqualValues(t, 20, orders["delayMs"])
	require.EqualValues(t, 3000, orders["generate"].(map[string]any)["count"])

	_, _, err = s.StartRecipe(context.Background(), "no-such", "demo", "dev", nil, io.Discard)
	require.Error(t, err)
}

func TestSessionStartsNoRunOfAnInvalidPipeline(t *testing.T) {
	fast(t)
	c, conn := newConsole(t)
	c.invalid = "node work: no such rill"
	s := session(t, conn)
	_, err := s.StartPipeline(context.Background(), "demo", "dev", "survive", map[string]any{"kind": "Pipeline"}, nil, io.Discard)
	require.ErrorContains(t, err, "not valid: node work: no such rill")
	require.Empty(t, c.started)
}

func TestSessionRun(t *testing.T) {
	c, conn := newConsole(t)
	c.runPhases = []string{"running", "succeeded"}
	s := session(t, conn)
	r, found, err := s.Run(context.Background(), "demo", "dev", "x")
	require.NoError(t, err)
	require.True(t, found)
	require.False(t, r.Ended())
	require.EqualValues(t, 97173, r.Node("orders").Wrote())
	require.Zero(t, r.Node("absent").Wrote())
	r, _, err = s.Run(context.Background(), "demo", "dev", "x")
	require.NoError(t, err)
	require.True(t, r.Ended())
}
