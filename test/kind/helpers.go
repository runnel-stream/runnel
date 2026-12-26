package kind

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"
)

// Consecutive checks that b is the lines "0\n1\n2\n..." and returns how
// many there are. A final line without its LF is an error.
func Consecutive(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	if b[len(b)-1] != '\n' {
		return 0, fmt.Errorf("ends in a partial line %q", b[bytes.LastIndexByte(b, '\n')+1:])
	}
	lines := bytes.Split(b[:len(b)-1], []byte("\n"))
	for i, l := range lines {
		if string(l) != strconv.Itoa(i) {
			return 0, fmt.Errorf("line %d is %q, want %q", i, l, strconv.Itoa(i))
		}
	}
	return len(lines), nil
}

// WholeLines is b up to and including its last LF: a consumer's stream may
// end in half a line written by an attempt that died.
func WholeLines(b []byte) []byte {
	return b[:bytes.LastIndexByte(b, '\n')+1]
}

// ParseSize reads a byte count from an environment variable's value, def
// when it is empty.
func ParseSize(s string, def int64) (int64, error) {
	if s == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("size %q: want a positive number of bytes", s)
	}
	return n, nil
}

// forwardRe matches the line `kubectl port-forward` prints once it listens
// on IPv4.
var forwardRe = regexp.MustCompile(`^Forwarding from 127\.0\.0\.1:(\d+) -> \d+$`)

// ForwardedPort is the local port of a `kubectl port-forward` output line,
// false for any other line.
func ForwardedPort(line string) (int, bool) {
	m := forwardRe.FindStringSubmatch(strings.TrimSpace(line))
	if m == nil {
		return 0, false
	}
	p, err := strconv.Atoi(m[1])
	return p, err == nil && p > 0 && p < 65536
}

// SeqTr is the output of `seq 1 n | tr 0-9 a-j`.
func SeqTr(n int) []byte {
	var b bytes.Buffer
	for i := 1; i <= n; i++ {
		for _, c := range strconv.Itoa(i) {
			b.WriteByte(byte('a' + (c - '0')))
		}
		b.WriteByte('\n')
	}
	return b.Bytes()
}

// ModuleRoot is the nearest directory at or above the working directory
// holding a go.mod.
func ModuleRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("no go.mod above the working directory")
		}
		dir = parent
	}
}

// genChunk is the chunk size of test/progs/gen: its PRNG draws restart at
// every chunk boundary, so the bytes depend on it.
const genChunk = 64 << 10

// GenLines is what `gen -bytes n -seed seed -line line` writes (test/progs/gen,
// whose generator it repeats; TestGenLines compares the two), so that a test
// can know a line of a pipeline's input before the run starts.
func GenLines(n int64, seed uint64, line int) []byte {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	out := make([]byte, n)
	for pos := int64(0); pos < n; pos += genChunk {
		chunk := out[pos:min(pos+genChunk, n)]
		var bits uint64
		for i := range chunk {
			if line > 0 && (pos+int64(i))%int64(line) == int64(line-1) {
				chunk[i] = '\n'
				continue
			}
			if bits < 26 {
				bits = rng.Uint64()
			}
			chunk[i] = 'a' + byte(bits%26)
			bits /= 26
		}
	}
	return out
}

// DeletedBeforeEnd reports whether p's deletion was requested before (or
// when) its container ended. The deletion timestamp of a graceful delete is
// the request time plus the grace period, so the request time is the
// timestamp minus DeletionGracePeriodSeconds, as the operator computes it
// (internal/operator/classify.go, finishedBeforeDeletion). A pod not being
// deleted, or whose container has not ended, is not.
func DeletedBeforeEnd(p *corev1.Pod, container string) bool {
	if p.DeletionTimestamp == nil {
		return false
	}
	requested := p.DeletionTimestamp.Time
	if g := p.DeletionGracePeriodSeconds; g != nil {
		requested = requested.Add(-time.Duration(*g) * time.Second)
	}
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == container && cs.State.Terminated != nil && !cs.State.Terminated.FinishedAt.IsZero() {
			return !requested.After(cs.State.Terminated.FinishedAt.Time)
		}
	}
	return false
}

// The kind cluster's worker node: the one node the node-loss tests kill.
// It registers with the label SpotLabel=SpotLabelValue and the taint
// SpotTaintKey=true:NoSchedule (kind-config.yaml), so that only pods that
// ask for it land there.
const (
	WorkerNode     = ClusterName + "-worker"
	SpotLabel      = "runnel.stream/pool"
	SpotLabelValue = "spot"
	SpotTaintKey   = "runnel.stream/spot"
)

// KindConfigPath is the kind cluster's config, relative to the module root.
var KindConfigPath = filepath.Join("test", "kind", "kind-config.yaml")

// kindConfigNode is what the helpers read of one node of the kind config.
type kindConfigNode struct {
	Role                 string   `json:"role"`
	KubeadmConfigPatches []string `json:"kubeadmConfigPatches"`
}

// readKindConfig reads the kind config under root and returns the
// kubeadm patches of its control-plane and of its worker. It is an error
// unless the config has exactly one control-plane and one worker.
func readKindConfig(root string) (controlPlane, worker []string, err error) {
	b, err := os.ReadFile(filepath.Join(root, KindConfigPath))
	if err != nil {
		return nil, nil, err
	}
	var cfg struct {
		Nodes []kindConfigNode `json:"nodes"`
	}
	if err := yaml.Unmarshal(b, &cfg); err != nil {
		return nil, nil, fmt.Errorf("%s: %w", KindConfigPath, err)
	}
	roles := map[string]int{}
	for _, n := range cfg.Nodes {
		roles[n.Role]++
		switch n.Role {
		case "control-plane":
			controlPlane = n.KubeadmConfigPatches
		case "worker":
			worker = n.KubeadmConfigPatches
		}
	}
	if len(cfg.Nodes) != 2 || roles["control-plane"] != 1 || roles["worker"] != 1 {
		return nil, nil, fmt.Errorf("%s: want one control-plane and one worker, have %v", KindConfigPath, roles)
	}
	return controlPlane, worker, nil
}

// kubeadmNodeRegistration is the nodeRegistration of a kubeadm
// InitConfiguration or JoinConfiguration patch (kubeadm v1beta3, the form
// kind v0.31 writes: kubeletExtraArgs is a map).
type kubeadmNodeRegistration struct {
	KubeletExtraArgs map[string]string `json:"kubeletExtraArgs"`
	// Taints is nil when the patch does not set it (kubeadm then applies
	// its default) and an empty list when it sets no taints.
	Taints *[]corev1.Taint `json:"taints"`
}

// kubeadmPatch is the nodeRegistration of the one patch of the given kind
// among a node's kubeadm config patches (each a YAML document in a
// string).
func kubeadmPatch(patches []string, kind string) (*kubeadmNodeRegistration, error) {
	var found *kubeadmNodeRegistration
	for _, p := range patches {
		var doc struct {
			Kind             string                  `json:"kind"`
			NodeRegistration kubeadmNodeRegistration `json:"nodeRegistration"`
		}
		if err := yaml.Unmarshal([]byte(p), &doc); err != nil {
			return nil, fmt.Errorf("kubeadm patch: %w", err)
		}
		if doc.Kind != kind {
			continue
		}
		if found != nil {
			return nil, fmt.Errorf("more than one %s patch", kind)
		}
		found = &doc.NodeRegistration
	}
	if found == nil {
		return nil, fmt.Errorf("no %s patch", kind)
	}
	return found, nil
}

// KindWorker reads the kind config under root and returns the labels and
// taints its worker registers with: the kubelet flags node-labels and
// register-with-taints of the worker's JoinConfiguration patch. It is an
// error unless the config has exactly one control-plane and one worker.
func KindWorker(root string) (labels map[string]string, taints []corev1.Taint, err error) {
	_, patches, err := readKindConfig(root)
	if err != nil {
		return nil, nil, err
	}
	reg, err := kubeadmPatch(patches, "JoinConfiguration")
	if err != nil {
		return nil, nil, fmt.Errorf("%s: worker: %w", KindConfigPath, err)
	}
	args := reg.KubeletExtraArgs
	labels = map[string]string{}
	for _, kv := range splitList(args["node-labels"]) {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || k == "" {
			return nil, nil, fmt.Errorf("%s: worker: node label %q is not key=value", KindConfigPath, kv)
		}
		labels[k] = v
	}
	for _, s := range splitList(args["register-with-taints"]) {
		kv, effect, ok := strings.Cut(s, ":")
		if !ok || effect == "" {
			return nil, nil, fmt.Errorf("%s: worker: taint %q has no effect", KindConfigPath, s)
		}
		k, v, _ := strings.Cut(kv, "=")
		if k == "" {
			return nil, nil, fmt.Errorf("%s: worker: taint %q has no key", KindConfigPath, s)
		}
		taints = append(taints, corev1.Taint{Key: k, Value: v, Effect: corev1.TaintEffect(effect)})
	}
	return labels, taints, nil
}

// KindControlPlaneTaints reads the kind config under root and returns the
// taints its control-plane registers with, as its InitConfiguration patch
// sets them. kind removes kubeadm's default control-plane taint only from
// a single-node cluster; with the worker, the patch must set an explicit
// empty list, or no system or test pod could run anywhere. It is an error
// when the patch leaves the taints unset.
func KindControlPlaneTaints(root string) ([]corev1.Taint, error) {
	patches, _, err := readKindConfig(root)
	if err != nil {
		return nil, err
	}
	reg, err := kubeadmPatch(patches, "InitConfiguration")
	if err != nil {
		return nil, fmt.Errorf("%s: control-plane: %w", KindConfigPath, err)
	}
	if reg.Taints == nil {
		return nil, fmt.Errorf("%s: control-plane: the InitConfiguration patch does not set nodeRegistration.taints: kubeadm would taint it NoSchedule", KindConfigPath)
	}
	return *reg.Taints, nil
}

// splitList splits a comma-separated flag value, dropping empty items.
func splitList(s string) []string {
	var out []string
	for _, f := range strings.Split(s, ",") {
		if f = strings.TrimSpace(f); f != "" {
			out = append(out, f)
		}
	}
	return out
}

// compatLine is the line credcompat and compat.py print per fetch.
var compatLine = regexp.MustCompile(`^compat client=(\S+) at=(\d+) (?:serial=([A-Za-z0-9]+) expires=(\d+)|error=(.*))$`)

// CompatResult is what one client's lines say.
type CompatResult struct {
	Fetches int
	Serials []string // the different serials, in the order first seen
	Errors  []string // the error lines
	Expired []string // the lines of a credential whose expiry was not after the fetch's start
}

// ParseCompat reads the lines a compat client printed (credcompat,
// compat.py): every line must be one of the client's.
func ParseCompat(client string, out []byte) (CompatResult, error) {
	var res CompatResult
	seen := map[string]bool{}
	sc := bufio.NewScanner(bytes.NewReader(out))
	for sc.Scan() {
		l := sc.Text()
		if strings.TrimSpace(l) == "" {
			continue
		}
		m := compatLine.FindStringSubmatch(l)
		if m == nil {
			return res, fmt.Errorf("not a compat line: %q", l)
		}
		if m[1] != client {
			return res, fmt.Errorf("a line of client %s, not %s: %q", m[1], client, l)
		}
		res.Fetches++
		if m[5] != "" {
			res.Errors = append(res.Errors, l)
			continue
		}
		at, _ := strconv.ParseInt(m[2], 10, 64)
		exp, _ := strconv.ParseInt(m[4], 10, 64)
		if exp <= at {
			res.Expired = append(res.Expired, l)
		}
		if !seen[m[3]] {
			seen[m[3]] = true
			res.Serials = append(res.Serials, m[3])
		}
	}
	return res, sc.Err()
}
