// Package e2e runs whole pipelines as OS processes against MinIO. The tests
// skip unless RUNNEL_TEST_S3_ENDPOINT is set (see `make test-s3`).
package e2e

import (
	"bytes"
	"crypto/sha256"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/harness"
)

func TestMain(m *testing.M) { harness.Main(m) }

// requireSameBytes compares by length and SHA-256, so a mismatch of
// 64 MiB streams does not flood the log.
func requireSameBytes(t *testing.T, want, got []byte, what string) {
	t.Helper()
	require.Equal(t, len(want), len(got), "%s: length", what)
	require.Equal(t, sha256.Sum256(want), sha256.Sum256(got), "%s: sha256", what)
}

func edge(node string) *coord.EdgeRef { return &coord.EdgeRef{Node: node, Port: "output"} }

func TestThreeNodePipeline(t *testing.T) {
	c := harness.Start(t, harness.Options{})
	genArgs := []string{"-bytes", "67108864", "-seed", "7"}
	r := c.Run([]harness.Node{
		{ID: "gen", Cmd: append([]string{c.Prog("gen")}, genArgs...)},
		{ID: "upper", Cmd: []string{"tr", "a-z", "A-Z"}, Input: edge("gen")},
		{ID: "sink", Cmd: []string{"cat"}, Input: edge("upper")},
	})
	require.NoError(t, r.Wait(2*time.Minute))

	gen, err := exec.Command(c.Prog("gen"), genArgs...).Output()
	require.NoError(t, err)
	want := bytes.ToUpper(gen)
	requireSameBytes(t, want, r.Stream("upper", "output"), "upper")
	// The sink's port has no consumer but is recorded all the same.
	requireSameBytes(t, want, r.Stream("sink", "output"), "sink")
	for _, n := range []string{"gen", "upper", "sink"} {
		require.Equal(t, 1, r.Attempts(n), n)
	}
}

func TestEmptyExtractor(t *testing.T) {
	c := harness.Start(t, harness.Options{})
	r := c.Run([]harness.Node{
		{ID: "gen", Cmd: []string{"true"}},
		{ID: "upper", Cmd: []string{"tr", "a-z", "A-Z"}, Input: edge("gen")},
		{ID: "sink", Cmd: []string{"cat"}, Input: edge("upper")},
	})
	require.NoError(t, r.Wait(time.Minute))
	for _, n := range []string{"gen", "upper", "sink"} {
		require.Empty(t, r.Stream(n, "output"), n)
		require.True(t, r.Sealed(n, "output"), n)
	}
}

func TestLoaderWithoutOutputsCompletes(t *testing.T) {
	c := harness.Start(t, harness.Options{})
	r := c.Run([]harness.Node{
		{ID: "gen", Cmd: []string{c.Prog("gen"), "-bytes", "1048576", "-seed", "3"}},
		{ID: "load", Cmd: []string{c.Prog("ctl"), "discard"}, NoOutputs: true, Input: edge("gen")},
	})
	require.NoError(t, r.Wait(time.Minute))
	require.Len(t, r.Stream("gen", "output"), 1<<20)
	require.Equal(t, 1, r.Attempts("load"))
}

// TestRunFailsOnPermanentError: the shim exits ExitFatal (89) when its
// command cannot be started, which the harness treats as permanent: the run
// fails after one attempt.
func TestRunFailsOnPermanentError(t *testing.T) {
	c := harness.Start(t, harness.Options{})
	r := c.Run([]harness.Node{
		{ID: "gen", Cmd: []string{"/nonexistent/runnel-no-such-command"}},
	})
	err := r.Wait(time.Minute)
	require.Error(t, err)
	require.Contains(t, err.Error(), "node gen attempt 1 failed permanently")
	require.Contains(t, err.Error(), "exit status 89")
	require.Equal(t, 1, r.Attempts("gen"))
}

// extCounter returns the value of node's extension counter name in a
// scrape (runnel_ext_counter_total{name=...}).
func extCounter(t *testing.T, scrape, name, node string) float64 {
	t.Helper()
	metric := names.ExtCounterMetric + "_total"
	for _, line := range strings.Split(scrape, "\n") {
		if strings.HasPrefix(line, metric+"{") && strings.Contains(line, `node="`+node+`"`) &&
			strings.Contains(line, names.LabelExtName+`="`+name+`"`) {
			v, err := strconv.ParseFloat(line[strings.LastIndexByte(line, ' ')+1:], 64)
			require.NoError(t, err, line)
			return v
		}
	}
	t.Fatalf("no %s{name=%q} of node %s in\n%s", metric, name, node, scrape)
	return 0
}

// fileSize returns the size of the file at path, 0 when there is none.
func fileSize(path string) int64 {
	fi, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return fi.Size()
}

// TestExtCounterAcrossReplacement: a program counts each record it handles
// with the extension counter rows; its first attempt is replaced midway
// and the second (a replay node) handles every record again. Replaced by a
// graceful stop, the shim reports what it gathered before it exits: the
// counter is exactly what the two attempts counted between them. Killed
// outright, what the first attempt gathered since its last STATS is lost:
// the counter lies between the second attempt's count and the total.
func TestExtCounterAcrossReplacement(t *testing.T) {
	const records = 2000
	c := harness.Start(t, harness.Options{})
	dir := t.TempDir()
	genCmd := []string{c.Prog("gen"), "-bytes", strconv.Itoa(records * 64), "-seed", "5", "-line", "64"}
	counts := map[string]string{"graceful": filepath.Join(dir, "graceful"), "killed": filepath.Join(dir, "killed")}
	r := c.Run([]harness.Node{
		{ID: "gen", Cmd: genCmd},
		{ID: "graceful", Cmd: []string{c.Prog("ctl"), "metric=rows", "count-file=" + counts["graceful"], "sleep-per-line=1ms"}, Input: edge("gen")},
		{ID: "killed", Cmd: []string{c.Prog("ctl"), "metric=rows", "count-file=" + counts["killed"], "sleep-per-line=1ms"}, Input: edge("gen")},
	})
	require.Eventually(t, func() bool {
		return fileSize(counts["graceful"]) >= records/4 && fileSize(counts["killed"]) >= records/4
	}, time.Minute, 5*time.Millisecond, "both nodes midway")
	require.True(t, r.Terminate("graceful"))
	require.True(t, r.Kill("killed"))
	require.NoError(t, r.Wait(2*time.Minute))
	for _, n := range []string{"graceful", "killed"} {
		require.Equal(t, 2, r.Attempts(n), n)
		require.Greater(t, fileSize(counts[n]), int64(records), "%s: the first attempt counted records", n)
	}

	scrape := c.Scrape(0)
	require.Equal(t, float64(fileSize(counts["graceful"])), extCounter(t, scrape, "rows", "graceful"),
		"graceful: what the two attempts counted")
	killed := extCounter(t, scrape, "rows", "killed")
	require.GreaterOrEqual(t, killed, float64(records), "killed: at least the second attempt's count")
	require.LessOrEqual(t, killed, float64(fileSize(counts["killed"])), "killed: at most what the attempts counted")
}
