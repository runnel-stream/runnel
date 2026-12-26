package shim

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/history/rec"
	"runnel.stream/runnel/internal/wire"
)

func num[T any](v T) *T { return &v }

func TestParseGPUs(t *testing.T) {
	const mib = 1 << 20
	gpu := func(i int, util, used, total int64) rec.GPU {
		return rec.GPU{Index: i, UtilPercent: num(util), MemUsed: num(used), MemTotal: num(total)}
	}
	var many strings.Builder
	var first16 []rec.GPU
	for i := range 20 {
		fmt.Fprintf(&many, "%d, 1, 2, 3\n", i)
		if i < rec.MaxGPUs {
			first16 = append(first16, gpu(i, 1, 2*mib, 3*mib))
		}
	}
	for name, tc := range map[string]struct {
		in   string
		want []rec.GPU // nil: an error
	}{
		"one":              {"0, 87, 3174, 15360\n", []rec.GPU{gpu(0, 87, 3174*mib, 15360*mib)}},
		"no newline":       {"0, 0, 0, 15360", []rec.GPU{gpu(0, 0, 0, 15360*mib)}},
		"several":          {"0, 1, 2, 3\n1, 4, 5, 6\n", []rec.GPU{gpu(0, 1, 2*mib, 3*mib), gpu(1, 4, 5*mib, 6*mib)}},
		"spaces":           {"\n  0 ,\t87,  1 , 2  \r\n\n", []rec.GPU{gpu(0, 87, mib, 2*mib)}},
		"util unknown":     {"0, [N/A], 1, 2\n", []rec.GPU{{Index: 0, MemUsed: num[int64](mib), MemTotal: num[int64](2 * mib)}}},
		"mem unknown":      {"0, 5, [Not Supported], N/A\n", []rec.GPU{{Index: 0, UtilPercent: num[int64](5)}}},
		"one of two known": {"0, [N/A], [N/A], [N/A]\n1, 1, 2, 3\n", []rec.GPU{gpu(1, 1, 2*mib, 3*mib)}},
		"clamped":          {"0, 250, -4, 99999999999999999999999\n", []rec.GPU{gpu(0, 100, 0, maxGPUMiB*mib)}},
		"negative util":    {"0, -1, 1, 1\n", []rec.GPU{gpu(0, 0, mib, mib)}},
		"over 16":          {many.String(), first16},

		"empty":          {"", nil},
		"blank":          {" \n\n", nil},
		"nothing known":  {"0, [N/A], [N/A], [N/A]\n", nil},
		"text":           {"NVIDIA-SMI has failed because it couldn't communicate with the NVIDIA driver.\n", nil},
		"units":          {"0, 87 %, 3174 MiB, 15360 MiB\n", nil},
		"few fields":     {"0, 87, 3174\n", nil},
		"many fields":    {"0, 87, 3174, 15360, 9\n", nil},
		"float":          {"0, 1.5, 1, 1\n", nil},
		"nan":            {"0, NaN, 1, 1\n", nil},
		"hex":            {"0, 0x10, 1, 1\n", nil},
		"empty field":    {"0, , 1, 1\n", nil},
		"bad index":      {"x, 1, 1, 1\n", nil},
		"negative index": {"-1, 1, 1, 1\n", nil},
		"huge index":     {"99999999999999999999, 1, 1, 1\n", nil},
		"same index":     {"0, 1, 1, 1\n0, 1, 1, 1\n", nil},
		"good then bad":  {"0, 1, 1, 1\ngarbage\n", nil},
		"binary":         {"\x00\xff\xfe", nil},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := parseGPUs([]byte(tc.in))
			if tc.want == nil {
				require.Error(t, err)
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// fakeSMI writes an nvidia-smi running the shell script body into a new
// folder, and returns the folder.
func fakeSMI(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "nvidia-smi"), []byte("#!/bin/sh\n"+body+"\n"), 0o755))
	return dir
}

// reading starts a reading for sample seq and waits for its end.
func reading(t *testing.T, g *gpuSampler, seq int64) []rec.GPU {
	t.Helper()
	g.start(seq)
	var got []rec.GPU
	require.Eventually(t, func() bool {
		if s, gpus := g.poll(); s != 0 {
			require.Equal(t, seq, s)
			got = gpus
		}
		return !g.pending() && !g.busy.Load()
	}, 10*time.Second, 5*time.Millisecond)
	return got
}

func TestFindNvidiaSMI(t *testing.T) {
	inPath, inDir := fakeSMI(t, "true"), fakeSMI(t, "true")
	empty := t.TempDir()
	t.Setenv("PATH", empty)
	require.Empty(t, findNvidiaSMI([]string{empty}))
	require.Equal(t, filepath.Join(inDir, "nvidia-smi"), findNvidiaSMI([]string{empty, inDir}))
	t.Setenv("PATH", inPath)
	require.Equal(t, filepath.Join(inPath, "nvidia-smi"), findNvidiaSMI([]string{inDir}), "PATH first")

	// A relative entry of PATH is not used, nor a file that cannot run.
	t.Chdir(inPath)
	t.Setenv("PATH", ".")
	require.Empty(t, findNvidiaSMI(nil))
	require.NoError(t, os.WriteFile(filepath.Join(empty, "nvidia-smi"), nil, 0o644))
	require.Empty(t, findNvidiaSMI([]string{empty}))
}

// A reading runs nvidia-smi with fixed arguments and environment: nothing
// of the shim's own environment reaches it.
func TestGPUReadingArgvAndEnv(t *testing.T) {
	t.Setenv("RUNNEL_TOKEN", "secret")
	dir := fakeSMI(t, `d=$(dirname "$0"); echo "$*" > "$d/argv"; env > "$d/env"; echo "0, 87, 3174, 15360"`)
	g := newGPUSampler(filepath.Join(dir, "nvidia-smi"), t.Logf)
	got := reading(t, g, 7)
	require.Equal(t, []rec.GPU{{Index: 0, UtilPercent: num[int64](87), MemUsed: num[int64](3174 << 20), MemTotal: num[int64](15360 << 20)}}, got)
	argv, err := os.ReadFile(filepath.Join(dir, "argv"))
	require.NoError(t, err)
	require.Equal(t, "--query-gpu=index,utilization.gpu,memory.used,memory.total --format=csv,noheader,nounits\n", string(argv))
	env, err := os.ReadFile(filepath.Join(dir, "env"))
	require.NoError(t, err)
	require.Contains(t, string(env), "LD_LIBRARY_PATH=/usr/local/nvidia/lib64\n")
	require.NotContains(t, string(env), "secret")
}

// Failures drop their reading only; maxGPUFailures in a row end the
// readings, and a success in between starts the count again.
func TestGPUReadingFailures(t *testing.T) {
	for name, body := range map[string]string{
		"exit":    `echo "0, 1, 1, 1"; exit 9`,
		"garbage": `echo "No devices were found"`,
		"empty":   `true`,
		"flood":   `while :; do echo "0, 1, 1, 1" || exit 0; done`,
	} {
		t.Run(name, func(t *testing.T) {
			dir := fakeSMI(t, `d=$(dirname "$0"); echo x >> "$d/runs"
if [ -e "$d/good" ]; then echo "0, 1, 1, 1"; exit 0; fi
`+body)
			var logs atomic.Int64
			g := newGPUSampler(filepath.Join(dir, "nvidia-smi"), func(string, ...any) { logs.Add(1) })
			good := filepath.Join(dir, "good")
			seq := int64(0)
			next := func() []rec.GPU { seq++; return reading(t, g, seq) }
			for range maxGPUFailures - 1 {
				require.Empty(t, next())
			}
			require.NoError(t, os.WriteFile(good, nil, 0o600))
			require.Len(t, next(), 1)
			require.NoError(t, os.Remove(good))
			require.Zero(t, logs.Load())
			for range maxGPUFailures {
				require.Empty(t, next())
			}
			require.EqualValues(t, 1, logs.Load(), "said once")
			require.NoError(t, os.WriteFile(good, nil, 0o600))
			for range 3 {
				require.Empty(t, next(), "stopped for the session")
			}
			b, err := os.ReadFile(filepath.Join(dir, "runs"))
			require.NoError(t, err)
			require.Equal(t, 2*maxGPUFailures, strings.Count(string(b), "x"))
		})
	}
}

// A call that hangs is killed with what it started at gpuTimeout, start
// never waits for it, and no second call runs beside it.
func TestGPUReadingTimeout(t *testing.T) {
	dir := fakeSMI(t, `d=$(dirname "$0"); echo x >> "$d/runs"; sleep 60 & echo $! > "$d/child"; wait`)
	g := newGPUSampler(filepath.Join(dir, "nvidia-smi"), t.Logf)
	begin := time.Now()
	g.start(1)
	require.Eventually(t, func() bool { _, err := os.Stat(filepath.Join(dir, "child")); return err == nil }, time.Second, 5*time.Millisecond)
	g.start(2)
	require.Less(t, time.Since(begin), gpuTimeout, "start does not wait")
	require.Eventually(t, func() bool { g.poll(); return !g.pending() && !g.busy.Load() }, gpuTimeout+3*time.Second, 5*time.Millisecond)
	require.GreaterOrEqual(t, time.Since(begin), gpuTimeout-50*time.Millisecond)
	b, err := os.ReadFile(filepath.Join(dir, "runs"))
	require.NoError(t, err)
	require.Equal(t, "x\n", string(b))
	require.Equal(t, 2, g.failures, "the skipped reading counts too")
}

// A call that not even SIGKILL ends (stuck in the driver) holds samples
// back for a bounded time only.
func TestGPUPendingIsBounded(t *testing.T) {
	g := newGPUSampler("/nonexistent", t.Logf)
	g.busy.Store(true)
	g.seq, g.res, g.begun = 4, make(chan []rec.GPU), time.Now().Add(-gpuTimeout-gpuGrace)
	seq, gpus := g.poll()
	require.Zero(t, seq)
	require.Nil(t, gpus)
	require.False(t, g.pending())
	require.Equal(t, 1, g.failures)
	for range maxGPUFailures {
		g.start(5)
	}
	require.True(t, g.off())
}

// shimGPURun runs a source node for n samples with the nvidia-smi in dir
// first in PATH and returns every sample sent.
func shimGPURun(t *testing.T, gpu bool, dir string, n int) []rec.Sample {
	t.Helper()
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	p := newHistoryProxy(t, e.addr)
	clk := newFakeClock()
	root := t.TempDir()
	writeCgroup(t, root, map[string]string{"memory.current": "100", "memory.max": "1000", "cpu.stat": cpuStat})
	marker := filepath.Join(t.TempDir(), "go")
	var taken atomic.Int64
	r := e.runWith(Options{Token: token("src", 1), Command: sh(shWaitFile(marker) + "; echo out"), CoordinatorAddr: p.addr(),
		now: clk.now, cgroupRoot: root, sampled: func() { taken.Add(1) }, GPU: gpu})
	e.eventually(func() bool { return p.types(wire.THello) != nil }, "connected")
	time.Sleep(3 * ackInterval)
	for i := 1; i <= n; i++ {
		clk.advance(sampleInterval)
		e.eventually(func() bool { return taken.Load() == int64(i) }, fmt.Sprintf("sample %d", i))
		time.Sleep(3 * ackInterval) // the reading ends between two samples
	}
	if n >= samplesPerFrame {
		e.eventually(func() bool { return len(p.samples(t)) == 1 }, "a SAMPLE of 10")
	}
	require.NoError(t, os.WriteFile(marker, nil, 0o600))
	r.requireExit(0)
	require.Equal(t, "out\n", string(e.content("src", "output")))
	var out []rec.Sample
	for _, b := range p.samples(t) {
		out = append(out, b.Samples...)
	}
	return out
}

// Every periodic sample of a GPU node carries its GPUs, the tenth of a
// frame too; the last one, at the end, does not wait for a reading.
func TestShimSamplesGPU(t *testing.T) {
	dir := fakeSMI(t, `echo "0, 87, 1, 2"; echo "1, [N/A], 3, 4"`)
	got := shimGPURun(t, true, dir, samplesPerFrame)
	require.Len(t, got, samplesPerFrame+1)
	want := []rec.GPU{
		{Index: 0, UtilPercent: num[int64](87), MemUsed: num[int64](1 << 20), MemTotal: num[int64](2 << 20)},
		{Index: 1, MemUsed: num[int64](3 << 20), MemTotal: num[int64](4 << 20)},
	}
	for i, s := range got[:samplesPerFrame] {
		require.EqualValues(t, i+1, s.Seq)
		require.Equal(t, want, s.GPUs, "sample %d", i+1)
	}
	require.Nil(t, got[samplesPerFrame].GPUs)
	require.EqualValues(t, 100, got[samplesPerFrame].MemCurrent)
}

// A node that asked for no GPU never runs nvidia-smi, even when its image
// has one.
func TestShimNoGPUAsked(t *testing.T) {
	dir := fakeSMI(t, `touch "$(dirname "$0")/ran"; echo "0, 87, 1, 2"`)
	for _, s := range shimGPURun(t, false, dir, 2) {
		require.Nil(t, s.GPUs)
	}
	require.NoFileExists(t, filepath.Join(dir, "ran"))
}

// An nvidia-smi that fails or hangs costs the GPU fields, nothing else.
func TestShimBrokenNvidiaSMI(t *testing.T) {
	for name, body := range map[string]string{"fails": "exit 1", "hangs": "exec sleep 60"} {
		t.Run(name, func(t *testing.T) {
			got := shimGPURun(t, true, fakeSMI(t, body), 2)
			require.Len(t, got, 3)
			for _, s := range got {
				require.Nil(t, s.GPUs)
				require.EqualValues(t, 100, s.MemCurrent)
			}
		})
	}
}
