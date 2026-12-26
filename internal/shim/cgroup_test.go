package shim

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/history/rec"
)

// writeCgroup writes the cgroup v2 files of a fixture root; an empty
// value leaves the file out.
func writeCgroup(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, v := range files {
		p := filepath.Join(root, name)
		if v == "" {
			_ = os.Remove(p)
			continue
		}
		require.NoError(t, os.WriteFile(p, []byte(v), 0o644))
	}
}

const cpuStat = "usage_usec 2500000\nuser_usec 2000000\nsystem_usec 500000\nnr_periods 0\n"

func TestReadCgroup(t *testing.T) {
	root := t.TempDir()
	writeCgroup(t, root, map[string]string{
		"memory.current": "1048576\n",
		"memory.peak":    "4194304\n",
		"memory.max":     "268435456\n",
		"cpu.stat":       cpuStat,
	})
	s, err := readCgroup(root)
	require.NoError(t, err)
	require.Equal(t, rec.Sample{MemCurrent: 1 << 20, MemPeak: 4 << 20, MemLimit: 256 << 20, CPUSeconds: 2.5}, s)

	// No limit: "max" is 0.
	writeCgroup(t, root, map[string]string{"memory.max": "max\n"})
	s, err = readCgroup(root)
	require.NoError(t, err)
	require.Zero(t, s.MemLimit)

	// memory.peak is missing on kernels before 5.19: the rest is read.
	writeCgroup(t, root, map[string]string{"memory.peak": ""})
	s, err = readCgroup(root)
	require.NoError(t, err)
	require.Equal(t, rec.Sample{MemCurrent: 1 << 20, CPUSeconds: 2.5}, s)

	// A cgroup v1 node has neither memory.current nor cpu.stat as v2
	// writes them: no sample.
	for _, missing := range []string{"memory.current", "cpu.stat"} {
		dir := t.TempDir()
		files := map[string]string{"memory.current": "1", "memory.max": "max", "cpu.stat": cpuStat}
		delete(files, missing)
		writeCgroup(t, dir, files)
		_, err := readCgroup(dir)
		require.Error(t, err, missing)
	}
	_, err = readCgroup(filepath.Join(root, "absent"))
	require.Error(t, err)

	// Garbage is an error, not a zero.
	writeCgroup(t, root, map[string]string{"memory.current": "lots\n"})
	_, err = readCgroup(root)
	require.Error(t, err)
	writeCgroup(t, root, map[string]string{"memory.current": "1", "cpu.stat": "user_usec 1\n"})
	_, err = readCgroup(root)
	require.Error(t, err)
}

// The sampler numbers its samples from 1, skips readings it cannot take
// without a gap in Seq, and sets OOM on the sample whose reading sees
// memory.events oom_kill grow.
func TestSamplerSeqAndOOM(t *testing.T) {
	root := t.TempDir()
	writeCgroup(t, root, map[string]string{"memory.current": "1", "memory.max": "max", "cpu.stat": cpuStat,
		"memory.events": "low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\n"})
	sm := &sampler{root: root}
	sm.sample(t0())
	writeCgroup(t, root, map[string]string{"memory.current": ""})
	sm.sample(t0()) // skipped
	writeCgroup(t, root, map[string]string{"memory.current": "2", "memory.events": "oom 1\noom_kill 1\n"})
	sm.sample(t0())
	sm.sample(t0())
	got := sm.take(0)
	require.Len(t, got, 3)
	for i, s := range got {
		require.Equal(t, int64(i+1), s.Seq)
		require.Equal(t, t0(), s.TS)
	}
	require.False(t, got[0].OOM)
	require.True(t, got[1].OOM)
	require.False(t, got[2].OOM)
	require.Empty(t, sm.take(0))

	// Without memory.events there is no OOM flag, and no error.
	writeCgroup(t, root, map[string]string{"memory.events": ""})
	sm.sample(t0())
	require.Len(t, sm.take(0), 1)

	// take(n) gives at most n, oldest first.
	for range 12 {
		sm.sample(t0())
	}
	require.Len(t, sm.take(samplesPerFrame), samplesPerFrame)
	rest := sm.take(0)
	require.Len(t, rest, 2)
	require.Equal(t, int64(16), rest[1].Seq)

	// A sampler holds at most maxSamples: the oldest go.
	for range maxSamples + 5 {
		sm.sample(t0())
	}
	all := sm.take(0)
	require.Len(t, all, maxSamples)
	require.Equal(t, int64(16+maxSamples+5), all[len(all)-1].Seq)
}
