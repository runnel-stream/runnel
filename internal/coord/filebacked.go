package coord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
)

// fileIdentity is an Identity as stored in a token file.
type fileIdentity struct {
	Namespace string `json:"namespace"`
	RunUID    string `json:"runUID"`
	Node      string `json:"node"`
	Attempt   int    `json:"attempt"`
	Slot      *int   `json:"slot"`
}

// fileAuth authenticates against a JSON file mapping token → identity.
type fileAuth struct {
	path string

	mu     sync.Mutex
	mtime  time.Time
	loaded bool
	tokens map[string]fileIdentity
}

// NewFileAuth returns an Authenticator reading path, a JSON object mapping
// each token to {"namespace","runUID","node","attempt","slot"}; "slot" is
// optional and -1 when absent. The file is re-read
// whenever its modification time changes.
func NewFileAuth(path string) Authenticator { return &fileAuth{path: path} }

func (a *fileAuth) Authenticate(_ context.Context, token string) (Identity, error) {
	if token == "" {
		return Identity{}, errors.New("coord: empty token")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	fi, err := os.Stat(a.path)
	if err != nil {
		return Identity{}, fmt.Errorf("coord: token file: %w", err)
	}
	if !a.loaded || !fi.ModTime().Equal(a.mtime) {
		data, err := os.ReadFile(a.path)
		if err != nil {
			return Identity{}, fmt.Errorf("coord: token file: %w", err)
		}
		var tokens map[string]fileIdentity
		if err := json.Unmarshal(data, &tokens); err != nil {
			a.loaded, a.tokens = false, nil
			return Identity{}, fmt.Errorf("coord: token file %s: %w", a.path, err)
		}
		a.tokens, a.mtime, a.loaded = tokens, fi.ModTime(), true
	}
	id, ok := a.tokens[token]
	if !ok {
		return Identity{}, errors.New("coord: unknown token")
	}
	slot := -1
	if id.Slot != nil {
		slot = *id.Slot
	}
	return Identity{Namespace: id.Namespace, RunUID: id.RunUID, Node: id.Node, Attempt: id.Attempt, Slot: slot}, nil
}

// fileTopology reads <dir>/<namespace>/<runUID>.json.
type fileTopology struct{ dir string }

// NewFileTopology returns a Topology reading <dir>/<namespace>/<runUID>.json,
// each holding {"namespace","runUID","run","pipeline","nodes":[{"id","mode","outputs",
// "input":{"node","port","lagLimit"},"parallel":{"maxReplicas","batchBytes",
// "process","batchTimeout","maxFailures"}}]}. An empty mode means replay,
// except for a parallel node, which has no mode. "parallel" is optional, as
// are its "batchTimeout", a Go duration, and its "maxFailures"
// (ParallelSpec.MaxFailures; absent or 0: no limit). "run" (the Run's name) defaults to the
// run UID and "pipeline" to "". The optional "trimConsumed" and "ended"
// (both false when absent) are RunTopology.TrimConsumed and
// RunTopology.Ended: a run marked ended is refused at its load; the
// optional "recordBytes" (0 when absent: no default here) is
// RunTopology.RecordBytes.
func NewFileTopology(dir string) Topology { return fileTopology{dir: dir} }

type fileRun struct {
	Namespace string     `json:"namespace"`
	RunUID    string     `json:"runUID"`
	Run       string     `json:"run"`
	Pipeline  string     `json:"pipeline"`
	Nodes     []fileNode `json:"nodes"`
	// TrimConsumed, RecordBytes and Ended are RunTopology's.
	TrimConsumed bool   `json:"trimConsumed"`
	RecordBytes  uint64 `json:"recordBytes"`
	Ended        bool   `json:"ended"`
	// DeleteAfter is the Run's status.retention.deleteAfter and
	// AfterEndSet RunInfo.AfterEndSet; read only by NewFileRuns.
	DeleteAfter *time.Time `json:"deleteAfter"`
	AfterEndSet bool       `json:"afterEndSet"`
}

type fileNode struct {
	ID       string        `json:"id"`
	Mode     string        `json:"mode"`
	Outputs  []string      `json:"outputs"`
	Input    *fileEdge     `json:"input"`
	Parallel *fileParallel `json:"parallel"`
}

type fileParallel struct {
	MaxReplicas  int    `json:"maxReplicas"`
	BatchBytes   uint64 `json:"batchBytes"`
	Process      string `json:"process"`
	BatchTimeout string `json:"batchTimeout"`
	MaxFailures  int    `json:"maxFailures"`
}

// spec checks p against the bounds the resolver enforces and maps it.
func (p *fileParallel) spec() (*ParallelSpec, error) {
	if p.MaxReplicas < names.ParallelMinReplicas || p.MaxReplicas > names.ParallelMaxReplicas {
		return nil, fmt.Errorf("parallel maxReplicas %d is outside %d..%d", p.MaxReplicas, names.ParallelMinReplicas, names.ParallelMaxReplicas)
	}
	if p.BatchBytes < names.ParallelMinBatchBytes || p.BatchBytes > names.ParallelMaxBatchBytes {
		return nil, fmt.Errorf("parallel batchBytes %d is outside %d..%d", p.BatchBytes, names.ParallelMinBatchBytes, names.ParallelMaxBatchBytes)
	}
	switch p.Process {
	case names.ProcessBatch, names.ProcessWorker:
	default:
		return nil, fmt.Errorf("parallel process %q is not one of %s, %s", p.Process, names.ProcessBatch, names.ProcessWorker)
	}
	if p.MaxFailures < 0 {
		return nil, fmt.Errorf("parallel maxFailures %d is below 0", p.MaxFailures)
	}
	s := &ParallelSpec{MaxReplicas: p.MaxReplicas, BatchBytes: p.BatchBytes, Process: p.Process, MaxFailures: p.MaxFailures}
	if p.BatchTimeout != "" {
		d, err := time.ParseDuration(p.BatchTimeout)
		if err != nil {
			return nil, fmt.Errorf("parallel batchTimeout: %w", err)
		}
		if d < 0 || d > names.ParallelMaxBatchTimeoutSeconds*time.Second {
			return nil, fmt.Errorf("parallel batchTimeout %s is outside 0..%s", d, names.ParallelMaxBatchTimeoutSeconds*time.Second)
		}
		s.BatchTimeout = d
	}
	return s, nil
}

type fileEdge struct {
	Node     string  `json:"node"`
	Port     string  `json:"port"`
	LagLimit *uint64 `json:"lagLimit"`
}

// read reads and checks the topology file of namespace/runUID; an error
// wrapping fs.ErrNotExist when there is none.
func (t fileTopology) read(namespace, runUID string) (fileRun, string, error) {
	for _, s := range []string{namespace, runUID} {
		if !SafeName(s) {
			return fileRun{}, "", fmt.Errorf("coord: topology: invalid name %q", s)
		}
	}
	path := filepath.Join(t.dir, namespace, runUID+".json")
	data, err := os.ReadFile(path)
	if err != nil {
		return fileRun{}, path, fmt.Errorf("coord: topology: %w", err)
	}
	var f fileRun
	if err := json.Unmarshal(data, &f); err != nil {
		return fileRun{}, path, fmt.Errorf("coord: topology %s: %w", path, err)
	}
	if f.Namespace != namespace || f.RunUID != runUID {
		return fileRun{}, path, fmt.Errorf("coord: topology %s describes %s/%s", path, f.Namespace, f.RunUID)
	}
	return f, path, nil
}

func (t fileTopology) Get(_ context.Context, namespace, runUID string) (RunTopology, error) {
	f, path, err := t.read(namespace, runUID)
	if err != nil {
		return RunTopology{}, err
	}
	rt := RunTopology{Namespace: namespace, RunUID: runUID, Run: f.Run, Pipeline: f.Pipeline,
		TrimConsumed: f.TrimConsumed, RecordBytes: f.RecordBytes, Ended: f.Ended}
	if rt.Run == "" {
		rt.Run = runUID
	}
	for _, n := range f.Nodes {
		mode := stream.Mode(n.Mode)
		switch {
		case n.Parallel != nil && mode != "":
			return RunTopology{}, fmt.Errorf("coord: topology %s: node %q: a parallel node has no mode, got %q", path, n.ID, n.Mode)
		case n.Parallel != nil:
		case mode == "":
			mode = stream.ModeReplay
		case mode == stream.ModeReplay, mode == stream.ModeCheckpoint, mode == stream.ModeAtomic:
		default:
			return RunTopology{}, fmt.Errorf("coord: topology %s: node %q: unknown mode %q", path, n.ID, n.Mode)
		}
		spec := NodeSpec{ID: n.ID, Mode: mode, Outputs: n.Outputs}
		if n.Parallel != nil {
			ps, err := n.Parallel.spec()
			if err != nil {
				return RunTopology{}, fmt.Errorf("coord: topology %s: node %q: %w", path, n.ID, err)
			}
			spec.Parallel = ps
		}
		if n.Input != nil {
			spec.Input = &EdgeRef{Node: n.Input.Node, Port: n.Input.Port, LagLimit: n.Input.LagLimit}
		}
		rt.Nodes = append(rt.Nodes, spec)
	}
	return rt, nil
}

// NewFileRuns returns the retention sweeps' Runs over the topology
// directory of NewFileTopology: a run exists when its file does, is
// terminal when the file says "ended" (the harness marks a run ended
// there before it releases it), and its deleteAfter is the file's optional
// "deleteAfter" (RFC 3339), its spec's afterEnd set when the optional
// "afterEndSet" is true. The directory is the whole view: a run without
// a file has no Run; a file that cannot be read or parsed is an error.
func NewFileRuns(dir string) Runs { return fileRuns{t: fileTopology{dir: dir}} }

type fileRuns struct{ t fileTopology }

func (r fileRuns) ByUID(_ context.Context, namespace, runUID string) (RunInfo, error) {
	f, _, err := r.t.read(namespace, runUID)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return RunInfo{}, nil
	case err != nil:
		return RunInfo{}, err
	}
	info := RunInfo{Exists: true, Terminal: f.Ended, AfterEndSet: f.AfterEndSet}
	if f.DeleteAfter != nil {
		info.DeleteAfter = *f.DeleteAfter
	}
	return info, nil
}

// ConfirmAbsent reads the topology directory afresh (it has no cache):
// absent when the run has no file.
func (r fileRuns) ConfirmAbsent(ctx context.Context, namespace, runUID string) (bool, error) {
	info, err := r.ByUID(ctx, namespace, runUID)
	return !info.Exists, err
}

// SafeName reports whether s may be used as one path element of an object
// key or file path.
func SafeName(s string) bool {
	return s != "" && s != "." && !strings.ContainsAny(s, `/\`) && !strings.Contains(s, "..")
}
