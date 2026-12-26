package shim

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"runnel.stream/runnel/internal/history/rec"
)

// Resource samples for the run's history: every sampleInterval the shim
// reads its container's cgroup v2 files (the container's own cgroup, as
// the cgroup namespace shows it at cgroupRoot) and sends the samples
// samplesPerFrame to a SAMPLE frame, and the rest, with a last sample,
// when its session ends. A node without cgroup v2 files (a cgroup v1
// node) has no samples.

const (
	// cgroupRoot is where a container sees its own cgroup.
	cgroupRoot = "/sys/fs/cgroup"
	// sampleInterval is the time between two samples.
	sampleInterval = 30 * time.Second
	// samplesPerFrame is the samples of one SAMPLE frame: 5 minutes.
	samplesPerFrame = 10
	// maxSamples bounds the samples held while they cannot be sent (no
	// connection); the oldest go first. A day of samples.
	maxSamples = 2880
)

// readCgroup reads one sample, without Seq, TS and OOM, from the cgroup v2
// files under root: memory.current and cpu.stat's usage_usec, which every
// cgroup v2 container has, and memory.peak (kernel 5.19 and later) and
// memory.max ("max", no limit, is 0), each 0 when absent. It fails when a
// file it needs is missing or unreadable.
func readCgroup(root string) (rec.Sample, error) {
	var s rec.Sample
	var err error
	if s.MemCurrent, err = readInt(filepath.Join(root, "memory.current")); err != nil {
		return rec.Sample{}, err
	}
	usec, err := statField(filepath.Join(root, "cpu.stat"), "usage_usec")
	if err != nil {
		return rec.Sample{}, err
	}
	s.CPUSeconds = float64(usec) / 1e6
	for _, f := range []struct {
		name string
		dst  *int64
	}{{"memory.peak", &s.MemPeak}, {"memory.max", &s.MemLimit}} {
		v, err := readInt(filepath.Join(root, f.name))
		switch {
		case err == nil:
			*f.dst = v
		case !errors.Is(err, os.ErrNotExist):
			return rec.Sample{}, err
		}
	}
	return s, nil
}

// readInt reads a file holding one integer, or "max" (read as 0).
func readInt(path string) (int64, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	v := string(bytes.TrimSpace(b))
	if v == "max" {
		return 0, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", path, err)
	}
	return n, nil
}

// statField reads the value of key from a flat keyed file ("key value"
// lines: cpu.stat, memory.events).
func statField(path, key string) (int64, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		k, v, ok := bytes.Cut(sc.Bytes(), []byte{' '})
		if ok && string(k) == key {
			n, err := strconv.ParseInt(string(bytes.TrimSpace(v)), 10, 64)
			if err != nil {
				return 0, fmt.Errorf("%s: %s: %w", path, key, err)
			}
			return n, nil
		}
	}
	return 0, fmt.Errorf("%s: no %s", path, key)
}

// sampler takes and holds the samples of the shim's node attempt. It is
// owned by the shim's loop.
type sampler struct {
	root     string
	held     []rec.Sample // oldest first
	seq      int64        // the last Seq given
	oomKills int64        // memory.events oom_kill at the last sample
	last     time.Time    // the last sample, or the first connection
	final    bool         // the last sample of the session is taken
	gpu      *gpuSampler  // nil without a GPU to read (gpu.go)
}

// sample takes a sample at now, numbered after the last one; a reading
// that fails is skipped silently (no number used). OOM is set when
// memory.events counts more OOM kills than at the last sample: a process
// of the container was killed for memory meanwhile.
func (sm *sampler) sample(now time.Time) bool {
	s, err := readCgroup(sm.root)
	if err != nil {
		return false
	}
	if n, err := statField(filepath.Join(sm.root, "memory.events"), "oom_kill"); err == nil {
		s.OOM = n > sm.oomKills
		sm.oomKills = n
	}
	sm.seq++
	s.Seq, s.TS = sm.seq, now
	if len(sm.held) >= maxSamples {
		sm.held = append(sm.held[:0], sm.held[len(sm.held)-maxSamples+1:]...)
	}
	sm.held = append(sm.held, s)
	return true
}

// addGPUs adds the GPU reading that has ended, if any, to its sample, if
// it is still held.
func (sm *sampler) addGPUs() {
	seq, gpus := sm.gpu.poll()
	for i := len(sm.held) - 1; i >= 0 && seq != 0; i-- {
		if sm.held[i].Seq == seq {
			sm.held[i].GPUs = gpus
			return
		}
	}
}

// take returns up to n held samples (all when n is 0), oldest first, and
// forgets them.
func (sm *sampler) take(n int) []rec.Sample {
	if n <= 0 || n > len(sm.held) {
		n = len(sm.held)
	}
	out := append([]rec.Sample(nil), sm.held[:n]...)
	sm.held = append(sm.held[:0], sm.held[n:]...)
	return out
}
