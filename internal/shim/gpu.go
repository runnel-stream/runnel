package shim

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"runnel.stream/runnel/internal/history/rec"
)

// GPU readings for the resource samples (cgroup.go): on a node whose pod
// was given an NVIDIA GPU (Options.GPU), each sample taken every
// sampleInterval also starts one run of nvidia-smi, and what it says of
// every GPU of the container is added to that sample when it ends. The
// numbers are whole-GPU, not the program's own. A node without a GPU runs
// nothing and its samples are as they always were.
//
// Nothing waits for nvidia-smi but the sending of the samples already
// taken, for at most gpuTimeout+gpuGrace: not the sample itself, not the
// program's data, not the end of the session (whose last sample has no GPU
// reading: the program has ended by then). The binary comes from the
// node's image or its runtime's mounts, so it is run with fixed arguments
// and a fixed environment, killed with its process group at gpuTimeout,
// read up to maxGPUOutput, and parsed strictly. A reading that fails
// leaves its sample without GPUs; maxGPUFailures in a row end the readings
// for the session. No failure of it is ever the node's.

const (
	// gpuTimeout bounds one run of nvidia-smi.
	gpuTimeout = 2 * time.Second
	// gpuGrace is how long after gpuTimeout a run that was killed may take
	// to end before its sample is sent without it. A process stuck in the
	// driver does not end; no other run starts beside it.
	gpuGrace = 500 * time.Millisecond
	// maxGPUFailures readings failed in a row end the readings.
	maxGPUFailures = 5
	// maxGPUOutput is the most output read; 16 GPUs take under 1 KiB.
	maxGPUOutput = 4 << 10
	// maxGPUMiB is the most memory a GPU is said to have: 1 PiB.
	maxGPUMiB = 1 << 30
	// maxGPUIndex is the highest GPU index taken.
	maxGPUIndex = 1023
)

// nvidiaDirs are where nvidia-smi is looked for after PATH; the first is
// where GKE mounts the node's driver.
var nvidiaDirs = []string{"/usr/local/nvidia/bin", "/usr/bin"}

// gpuArgs and gpuEnv are all nvidia-smi is run with. On GKE its library
// lies outside the loader's default path.
var (
	gpuArgs = []string{"--query-gpu=index,utilization.gpu,memory.used,memory.total", "--format=csv,noheader,nounits"}
	gpuEnv  = []string{"PATH=/usr/local/nvidia/bin:/usr/bin:/bin", "LD_LIBRARY_PATH=/usr/local/nvidia/lib64", "LC_ALL=C"}
)

// findNvidiaSMI returns the absolute path of the nvidia-smi in PATH, else
// in dirs; empty when there is none.
func findNvidiaSMI(dirs []string) string {
	const name = "nvidia-smi"
	if p, err := exec.LookPath(name); err == nil && filepath.IsAbs(p) {
		return p
	}
	for _, d := range dirs {
		if p, err := exec.LookPath(filepath.Join(d, name)); err == nil {
			return p
		}
	}
	return ""
}

// gpuSampler runs nvidia-smi for the samples of a shim, one run at a time.
// It is owned by the shim's loop but for busy; nil reads nothing.
type gpuSampler struct {
	path string
	logf func(string, ...any)

	busy     atomic.Bool    // a run has not ended
	seq      int64          // the sample the reading under way is for; 0 none
	res      chan []rec.GPU // its result (nil: failed)
	begun    time.Time
	failures int // in a row
}

func newGPUSampler(path string, logf func(string, ...any)) *gpuSampler {
	return &gpuSampler{path: path, logf: logf}
}

// off reports whether the readings have ended for the session.
func (g *gpuSampler) off() bool { return g == nil || g.failures >= maxGPUFailures }

// pending reports whether a reading is under way that its sample waits for.
func (g *gpuSampler) pending() bool { return g != nil && g.seq != 0 }

// start starts the reading for sample seq and returns at once. While the
// last run has not ended there is no reading, which counts as failed.
func (g *gpuSampler) start(seq int64) {
	if g.off() {
		return
	}
	if g.busy.Load() {
		g.failed()
		return
	}
	g.busy.Store(true)
	res := make(chan []rec.GPU, 1)
	g.seq, g.res, g.begun = seq, res, time.Now()
	go func() {
		gpus, err := readGPUs(g.path)
		if err != nil {
			gpus = nil
		}
		g.busy.Store(false)
		res <- gpus
	}()
}

// poll returns the sample number and the GPUs of a reading that has ended
// well since the last poll, else 0. It never waits.
func (g *gpuSampler) poll() (int64, []rec.GPU) {
	if !g.pending() {
		return 0, nil
	}
	select {
	case gpus := <-g.res:
		seq := g.seq
		g.seq, g.res = 0, nil
		if len(gpus) == 0 {
			g.failed()
			return 0, nil
		}
		g.failures = 0
		return seq, gpus
	default:
		if time.Since(g.begun) >= gpuTimeout+gpuGrace {
			g.seq, g.res = 0, nil
			g.failed()
		}
		return 0, nil
	}
}

// failed counts a failed reading.
func (g *gpuSampler) failed() {
	g.failures++
	if g.failures == maxGPUFailures {
		g.logf("debug: %s failed %d times in a row; no more GPU samples", g.path, maxGPUFailures)
	}
}

// readGPUs runs the nvidia-smi at path once, for at most gpuTimeout.
func readGPUs(path string) ([]rec.GPU, error) {
	ctx, cancel := context.WithTimeout(context.Background(), gpuTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, gpuArgs...)
	cmd.Env, cmd.Dir = gpuEnv, "/"
	cmd.SysProcAttr = groupAttr()
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = gpuGrace / 2 // a child that left the group may hold stdout
	var out boundedBuffer
	cmd.Stdout = &out
	if err := cmd.Run(); err != nil {
		return nil, err
	}
	return parseGPUs(out.b.Bytes())
}

// boundedBuffer keeps up to maxGPUOutput bytes and fails the write that
// goes over, which ends the reading of the process's output.
type boundedBuffer struct{ b bytes.Buffer }

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if b.b.Len()+len(p) > maxGPUOutput {
		return 0, errors.New("too much output")
	}
	return b.b.Write(p)
}

// parseGPUs parses the output of nvidia-smi with gpuArgs: one line per
// GPU, "index, percent, MiB used, MiB total". A number out of range is
// clamped to it; a value nvidia-smi does not know ("[N/A]",
// "[Not Supported]") is left out, and so is a GPU without any; GPUs after
// the first rec.MaxGPUs are not read. Anything else fails, as does output
// without a GPU.
func parseGPUs(out []byte) ([]rec.GPU, error) {
	var gpus []rec.GPU
	seen := map[int64]bool{}
	for line := range strings.Lines(string(out)) {
		if line = strings.TrimSpace(line); line == "" {
			continue
		}
		if len(seen) == rec.MaxGPUs {
			break
		}
		f := strings.Split(line, ",")
		if len(f) != 4 {
			return nil, fmt.Errorf("%d fields, want 4", len(f))
		}
		index, err := strconv.ParseInt(strings.TrimSpace(f[0]), 10, 64)
		if err != nil || index < 0 || index > maxGPUIndex || seen[index] {
			return nil, errors.New("bad GPU index")
		}
		seen[index] = true
		util, err := gpuValue(f[1], 100, 1)
		if err != nil {
			return nil, err
		}
		used, err := gpuValue(f[2], maxGPUMiB, 1<<20)
		if err != nil {
			return nil, err
		}
		total, err := gpuValue(f[3], maxGPUMiB, 1<<20)
		if err != nil {
			return nil, err
		}
		if util != nil || used != nil || total != nil {
			gpus = append(gpus, rec.GPU{Index: int(index), UtilPercent: util, MemUsed: used, MemTotal: total})
		}
	}
	if len(gpus) == 0 {
		return nil, errors.New("no GPU")
	}
	return gpus, nil
}

// gpuValue is the whole number s, clamped to 0..limit, times unit; nil when
// nvidia-smi says in brackets that it has none.
func gpuValue(s string, limit, unit int64) (*int64, error) {
	s = strings.TrimSpace(s)
	if s == "N/A" || (strings.HasPrefix(s, "[") && strings.HasSuffix(s, "]")) {
		return nil, nil
	}
	n, err := strconv.ParseInt(s, 10, 64) // out of range: the nearest int64
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return nil, errors.New("not a number")
	}
	n = min(max(n, 0), limit) * unit
	return &n, nil
}
