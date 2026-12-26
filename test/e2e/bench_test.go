package e2e

import (
	"bytes"
	"fmt"
	"os/exec"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/test/harness"
)

// Run the measurements with
//
//	RUNNEL_TEST_S3_ENDPOINT=... go test ./test/e2e -run '^$' -bench . -benchtime 1x
//
// Every iteration is a whole run; the reported metrics are what counts.

const benchBytes = 1 << 30

// sinks are the consumers measured: cat, whose output is recorded as a
// stream too, and a loader that discards its input.
var sinks = []struct {
	name    string
	cmd     func(c *harness.Cluster) []string
	outputs bool
}{
	{"cat", func(*harness.Cluster) []string { return []string{"cat"} }, true},
	{"discard", func(c *harness.Cluster) []string { return []string{c.Prog("ctl"), "discard"} }, false},
}

// BenchmarkEdgeThroughput: gen 1 GiB → sink through Runnel, wall time of
// the whole run.
func BenchmarkEdgeThroughput(b *testing.B) {
	for _, sink := range sinks {
		b.Run(sink.name, func(b *testing.B) {
			c := harness.Start(b, harness.Options{})
			var total time.Duration
			for range b.N {
				began := time.Now()
				r := c.Run([]harness.Node{
					{ID: "gen", Cmd: genCmd(c, benchBytes, 31)},
					{ID: "sink", Cmd: sink.cmd(c), NoOutputs: !sink.outputs, Input: edge("gen")},
				})
				require.NoError(b, r.Wait(10*time.Minute))
				total += time.Since(began)
			}
			reportThroughput(b, total)
		})
	}
}

// BenchmarkDirectPipe: the same programs joined by an OS pipe, the sink's
// output discarded.
func BenchmarkDirectPipe(b *testing.B) {
	for _, sink := range sinks {
		b.Run(sink.name, func(b *testing.B) {
			c := harness.Start(b, harness.Options{}) // for the built programs only
			var total time.Duration
			for range b.N {
				gen := exec.Command(c.Prog("gen"), genCmd(c, benchBytes, 31)[1:]...)
				args := sink.cmd(c)
				dst := exec.Command(args[0], args[1:]...)
				pipe, err := gen.StdoutPipe()
				require.NoError(b, err)
				dst.Stdin = pipe
				began := time.Now()
				require.NoError(b, dst.Start())
				require.NoError(b, gen.Run())
				require.NoError(b, dst.Wait())
				total += time.Since(began)
			}
			reportThroughput(b, total)
		})
	}
}

func reportThroughput(b *testing.B, total time.Duration) {
	b.ReportMetric(float64(benchBytes)*float64(b.N)/float64(1<<20)/total.Seconds(), "MiB/s")
	b.ReportMetric(0, "ns/op") // a whole run per op; ns/op says nothing more
}

// BenchmarkGenAlone: gen 1 GiB to /dev/null, the producer's own speed.
func BenchmarkGenAlone(b *testing.B) {
	c := harness.Start(b, harness.Options{}) // for the built programs only
	var total time.Duration
	for range b.N {
		gen := exec.Command(c.Prog("gen"), genCmd(c, benchBytes, 31)[1:]...)
		began := time.Now()
		require.NoError(b, gen.Run()) // a nil Stdout is /dev/null
		total += time.Since(began)
	}
	reportThroughput(b, total)
}

// BenchmarkEdgeLatency: time from a line written by ticker to the same
// line read by the consumer, over 1000 lines, per recovery mode of the
// ticker and segment age.
func BenchmarkEdgeLatency(b *testing.B) {
	const lines = 1000
	for _, mode := range []stream.Mode{stream.ModeCheckpoint, stream.ModeReplay} {
		for _, age := range []time.Duration{time.Second, 50 * time.Millisecond} {
			b.Run(fmt.Sprintf("%s/age=%v", mode, age), func(b *testing.B) {
				c := harness.Start(b, harness.Options{Segment: stream.Options{SegmentAge: age}})
				var lat []time.Duration
				for range b.N {
					tick := []string{c.Prog("ticker"), "-interval", "20ms", "-count", strconv.Itoa(lines), "-stamp"}
					if mode == stream.ModeReplay {
						tick = append(tick, "-checkpoints=false")
					}
					r := c.Run([]harness.Node{
						{ID: "ticker", Cmd: tick, Mode: mode},
						// Stamps each line with the time it was read.
						{ID: "stamp", Cmd: []string{"perl", "-MTime::HiRes=time", "-ne",
							`BEGIN { $| = 1 } chomp; printf "%s %.0f\n", $_, time * 1e9`}, Input: edge("ticker")},
					})
					require.NoError(b, r.Wait(5*time.Minute))
					lat = append(lat, latencies(b, r.Stream("stamp", "output"), lines)...)
				}
				slices.Sort(lat)
				b.ReportMetric(float64(lat[len(lat)/2].Milliseconds()), "ms-median")
				b.ReportMetric(float64(lat[len(lat)*99/100].Milliseconds()), "ms-p99")
				b.ReportMetric(0, "ns/op")
			})
		}
	}
}

// latencies parses "<seq> <written ns> <read ns>" lines.
func latencies(b *testing.B, out []byte, want int) []time.Duration {
	lines := bytes.Split(bytes.TrimSuffix(out, []byte("\n")), []byte("\n"))
	require.Len(b, lines, want)
	var lat []time.Duration
	for i, l := range lines {
		f := bytes.Fields(l)
		require.Len(b, f, 3, "line %d: %q", i, l)
		require.Equal(b, strconv.Itoa(i), string(f[0]))
		w, err := strconv.ParseInt(string(f[1]), 10, 64)
		require.NoError(b, err)
		rd, err := strconv.ParseInt(string(f[2]), 10, 64)
		require.NoError(b, err)
		lat = append(lat, time.Duration(rd-w))
	}
	return lat
}
