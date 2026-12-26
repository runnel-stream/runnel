// Package harness runs whole pipelines locally as OS processes against an
// S3-compatible object store. It plays the operator: it starts the
// coordinator and one shim per node, issues a fresh token for every attempt,
// restarts failed nodes and decides when a run has failed.
//
// With Options.Coordinators above 1 it starts several coordinator
// processes, each with its own members file, addresses and member ID, all
// sharing the bucket, auth file and topology directory. Shims have
// coordinator 0 as home; the single-coordinator methods act on it.
//
// Concurrency model: one supervising goroutine per node; every piece of run
// state lives in Run and is guarded by Run.mu. Cluster.mu guards the auth
// file, the members files and the coordinator processes. Run.mu may be held
// while taking Cluster.mu, never the reverse.
package harness

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/member"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/pki"
	"runnel.stream/runnel/internal/shim"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// EnvS3Endpoint names the MinIO endpoint used when Options.S3 is nil.
var EnvS3Endpoint = names.EnvPrefix + "TEST_S3_ENDPOINT"

const (
	// Namespace is the namespace of every run.
	Namespace = "e2e"
	// DefaultMaxRestarts is used when Options.MaxRestarts is nil.
	DefaultMaxRestarts = 3

	backoffMin   = 100 * time.Millisecond
	backoffMax   = 2 * time.Second
	startTimeout = 30 * time.Second
	// statusRetry bounds retrying the coordinator's status endpoint while it
	// is unreachable, before the last known progress is used.
	statusRetry = 5 * time.Second
)

var (
	coordinatorBin = names.Product + "-coordinator"
	shimBin        = names.Product + "-shim"
)

// packages, relative to the module root, are built once per test binary
// into one directory: the binaries and the test programs.
var packages = []string{"./cmd/...", "./test/progs/..."}

var build struct {
	once sync.Once
	dir  string
	err  error
}

func buildBinaries() (string, error) {
	build.once.Do(func() {
		dir, err := os.MkdirTemp("", names.Product+"-harness-")
		if err != nil {
			build.err = err
			return
		}
		build.dir = dir
		root, err := moduleRoot()
		if err != nil {
			build.err = err
			return
		}
		cmd := exec.Command("go", append([]string{"build", "-o", dir + "/"}, packages...)...)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			build.err = fmt.Errorf("building %v: %v\n%s", packages, err, out)
		}
	})
	return build.dir, build.err
}

// moduleRoot is the nearest directory at or above the working directory
// holding a go.mod.
func moduleRoot() (string, error) {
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
			return "", errors.New("harness: no go.mod above the working directory")
		}
		dir = parent
	}
}

// Main runs the tests of a package using the harness and removes the
// binaries it built. Call it from TestMain.
func Main(m *testing.M) {
	code := m.Run()
	if build.dir != "" {
		_ = os.RemoveAll(build.dir)
	}
	os.Exit(code)
}

// Options configures a Cluster.
type Options struct {
	// S3 supplies the endpoint, region, credentials and addressing; its
	// Bucket is ignored, as Start always creates a fresh bucket. Nil uses
	// MinIO at $RUNNEL_TEST_S3_ENDPOINT and skips the test when it is unset.
	S3 *objstore.S3Config
	// MaxRestarts is how many counted failures without progress a node may
	// have in a row; nil selects DefaultMaxRestarts. See Restarts.
	MaxRestarts *int
	// Segment's SegmentBytes and SegmentAge are passed to the coordinator;
	// zero keeps its defaults.
	Segment stream.Options
	// SegmentCacheBytes is the coordinators' --segment-cache-bytes, a
	// quantity such as "64Mi" or "0"; empty keeps their default.
	SegmentCacheBytes string
	// MemoryLimit is the coordinators' --memory-limit, a quantity such as
	// "2Gi"; empty passes none.
	MemoryLimit string
	// StoreGate puts a proxy between each coordinator and the object
	// store, one per coordinator, for Cluster.HoldWrites, DelayWritesN and
	// RefusedCreatesN.
	StoreGate bool
	// TLS creates a certificate authority in the cluster's directory, has
	// the coordinator serve TLS with its certificate (--tls-dir) and gives
	// every shim its bundle and the coordinator's name. Without it the
	// coordinator runs with --plaintext.
	TLS bool
	// Coordinators is how many coordinator processes run; zero means 1.
	// Above 1, each gets --members-file and --member-id, and every members
	// file starts with all of them; see SetMembers.
	Coordinators int
	// BatchAge is the coordinators' --batch-age; zero keeps their default.
	BatchAge time.Duration
	// BatchLeaseGrace is the coordinators' --batch-lease-grace; zero selects
	// DefaultBatchLeaseGrace, short so that a killed replica's batch is
	// handed out again quickly.
	BatchLeaseGrace time.Duration
	// RetentionSweep, RetentionAdopt and RetentionDefault are the
	// coordinators' --retention-sweep, --retention-adopt and
	// --retention-default; zero keeps their defaults, and a negative
	// RetentionSweep or RetentionAdopt passes 0 (never).
	RetentionSweep, RetentionAdopt, RetentionDefault time.Duration
	// TrimInterval is the coordinators' --trim-interval; zero keeps their
	// default, negative passes 0 (never).
	TrimInterval time.Duration
	// TrimSettle is the coordinators' --trim-settle, the trim gate's
	// settle period; zero keeps their default (at least 2 minutes). Every
	// coordinator the harness starts is of this version, so a short one is
	// safe here.
	TrimSettle time.Duration
	// DropShimFrames puts a proxy between every shim and the first
	// coordinator that drops the frames of these types the shims send, as
	// if lost on the way; see Cluster.DroppedShimFrames. Not with TLS.
	DropShimFrames []wire.Type
	// WithoutTrimCap lists coordinators the members files list without the
	// trim capability (names.CapTrim), as a coordinator of the previous
	// version is listed: while one is a member, every coordinator's trim
	// gate stays closed. Needs Coordinators above 1; see AnnounceTrim.
	WithoutTrimCap []int
}

// DefaultBatchLeaseGrace is the --batch-lease-grace of the coordinators when
// Options.BatchLeaseGrace is zero.
const DefaultBatchLeaseGrace = 2 * time.Second

// Restarts returns a pointer to n, for Options.MaxRestarts.
func Restarts(n int) *int { return &n }

// Cluster is one or more coordinator processes with their bucket, auth file
// and topology directory.
type Cluster struct {
	t           testing.TB
	opts        Options
	maxRestarts int
	// startTimeout bounds waiting for a started coordinator to serve.
	startTimeout time.Duration
	bin          string // directory of the built binaries
	s3           objstore.S3Config
	store        *objstore.S3
	prefix       string
	dir          string
	auth         string // auth file
	topo         string // topology directory
	coords       []*coordinator
	http         *http.Client
	tlsDir       string // the coordinator's --tls-dir; empty without Options.TLS
	caFile       string // the shims' CA bundle; empty without Options.TLS
	apiToken     string // the static bearer token of every coordinator's API
	apiTokenFile string

	mu        sync.Mutex
	starts    int // coordinator processes started
	tokens    map[string]identity
	authMtime time.Time
	runs      int
	ca        pki.State // with Options.TLS

	filter *frameFilter // with Options.DropShimFrames
}

// coordinator is one coordinator of the cluster. proc is guarded by
// Cluster.mu; the rest never changes.
type coordinator struct {
	id      string     // member ID
	addr    string     // listen address
	debug   string     // debug status address
	metrics string     // metrics address (--metrics-listen)
	api     string     // API address (--api-listen), for ReplicaFailed
	members string     // members file; empty with a single coordinator
	gate    *storeGate // nil without Options.StoreGate
	proc    *process
	// noTrimCap: the members files list it without the trim capability
	// (Options.WithoutTrimCap, until AnnounceTrim).
	noTrimCap bool
	// memberIDs are the coordinators its members file lists now.
	memberIDs []int
}

// shimAddr is the address the shims dial: the first coordinator's, or the
// frame filter in front of it (Options.DropShimFrames).
func (c *Cluster) shimAddr() string {
	if c.filter != nil {
		return c.filter.addr()
	}
	return c.coords[0].addr
}

// DroppedShimFrames is how many frames Options.DropShimFrames dropped.
func (c *Cluster) DroppedShimFrames() int {
	if c.filter == nil {
		return 0
	}
	return c.filter.droppedFrames()
}

// identity is a token's entry in the auth file (see coord.NewFileAuth).
type identity struct {
	Namespace string `json:"namespace"`
	RunUID    string `json:"runUID"`
	Node      string `json:"node"`
	Attempt   int    `json:"attempt"`
	Slot      *int   `json:"slot,omitempty"` // replicas of a parallel node only
}

// Start builds the binaries (once per test binary), creates a fresh bucket
// and starts the coordinator. Everything is removed at test cleanup.
func Start(t testing.TB, o Options) *Cluster {
	t.Helper()
	var s3c objstore.S3Config
	if o.S3 != nil {
		s3c = *o.S3
	} else {
		endpoint := os.Getenv(EnvS3Endpoint)
		if endpoint == "" {
			t.Skipf("%s not set", EnvS3Endpoint)
		}
		s3c = objstore.S3Config{Endpoint: endpoint, Region: "us-east-1",
			AccessKey: "minioadmin", SecretKey: "minioadmin", PathStyle: true}
	}
	maxRestarts := DefaultMaxRestarts
	if o.MaxRestarts != nil {
		maxRestarts = *o.MaxRestarts
	}
	bin, err := buildBinaries()
	if err != nil {
		t.Fatal(err)
	}
	s3c.Bucket = names.Product + "-e2e-" + randHex(8)
	dir := t.TempDir()
	c := &Cluster{
		t: t, opts: o, maxRestarts: maxRestarts, startTimeout: startTimeout, bin: bin, s3: s3c, prefix: names.Product, dir: dir,
		auth: filepath.Join(dir, "auth.json"), topo: filepath.Join(dir, "topology"),
		http:     &http.Client{Timeout: 2 * time.Second},
		tokens:   map[string]identity{},
		apiToken: randHex(16), apiTokenFile: filepath.Join(dir, "api-token"),
	}
	if err := os.WriteFile(c.apiTokenFile, []byte(c.apiToken), 0o600); err != nil {
		t.Fatal(err)
	}
	n := max(o.Coordinators, 1)
	all := make([]int, n)
	for i := range n {
		co := &coordinator{id: "c" + strconv.Itoa(i), addr: freeAddr(t), debug: freeAddr(t), api: freeAddr(t), metrics: freeAddr(t)}
		if n > 1 {
			co.members = filepath.Join(dir, fmt.Sprintf("members-%d.json", i))
		}
		c.coords = append(c.coords, co)
		all[i] = i
	}
	for _, id := range o.WithoutTrimCap {
		if n < 2 || id < 0 || id >= n {
			t.Fatalf("harness: WithoutTrimCap %d needs Coordinators above 1 and above it", id)
		}
		c.coords[id].noTrimCap = true
	}
	c.createBucket()
	for _, co := range c.coords {
		if !o.StoreGate {
			break
		}
		if co.gate, err = startStoreGate(s3c.Endpoint); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(co.gate.close)
	}
	if len(o.DropShimFrames) > 0 {
		if o.TLS {
			t.Fatal("harness: DropShimFrames works only without TLS")
		}
		if c.filter, err = startFrameFilter(c.coords[0].addr, o.DropShimFrames); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.filter.close)
	}
	if err := os.MkdirAll(c.topo, 0o700); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	err = c.writeAuthLocked()
	if err == nil && o.TLS {
		err = c.createCALocked()
	}
	for i := 0; err == nil && n > 1 && i < n; i++ {
		err = c.writeMembersLocked(i, all)
	}
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	// Registered before the coordinators start, so that no failure can
	// leave one running.
	t.Cleanup(func() {
		for i := range c.coords {
			c.KillCoordinatorN(i)
		}
	})
	for i := range c.coords {
		c.StartCoordinatorN(i)
	}
	return c
}

// Prog returns the path of a built test program under test/progs.
func (c *Cluster) Prog(name string) string { return filepath.Join(c.bin, name) }

// createBucket creates the cluster's bucket and removes it, with its
// objects, at cleanup.
func (c *Cluster) createBucket() {
	ctx := context.Background()
	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(c.s3.Region),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(c.s3.AccessKey, c.s3.SecretKey, "")))
	if err != nil {
		c.t.Fatal(err)
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		if c.s3.Endpoint != "" {
			o.BaseEndpoint = aws.String(c.s3.Endpoint)
		}
		o.UsePathStyle = c.s3.PathStyle
	})
	if c.store, err = objstore.NewS3(ctx, c.s3); err != nil {
		c.t.Fatal(err)
	}
	if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(c.s3.Bucket)}); err != nil {
		c.t.Fatalf("creating bucket %s: %v", c.s3.Bucket, err)
	}
	c.t.Cleanup(func() {
		objs, err := c.store.List(ctx, "")
		if err != nil {
			c.t.Errorf("listing bucket %s: %v", c.s3.Bucket, err)
			return
		}
		for _, o := range objs {
			if err := c.store.Delete(ctx, o.Key); err != nil {
				c.t.Errorf("deleting %s: %v", o.Key, err)
				return
			}
		}
		if _, err := client.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(c.s3.Bucket)}); err != nil {
			c.t.Errorf("deleting bucket %s: %v", c.s3.Bucket, err)
		}
	})
}

// Prefix is the key prefix of every object the cluster's coordinators
// write (their --prefix).
func (c *Cluster) Prefix() string { return c.prefix }

// StoredBytes is the total size of the objects whose keys begin with prefix
// ("" for the whole bucket), from a paged listing of the store, so that a
// bucket of any size is summed without holding its listing. It returns an
// error rather than failing the test, so that a sampler may call it.
func (c *Cluster) StoredBytes(prefix string) (int64, error) {
	var total int64
	err := c.store.ListPages(context.Background(), prefix, "", func(page []objstore.ObjectInfo) error {
		for _, o := range page {
			total += o.Size
		}
		return nil
	})
	return total, err
}

// StartCoordinator starts coordinator 0; see StartCoordinatorN.
func (c *Cluster) StartCoordinator() {
	c.t.Helper()
	c.StartCoordinatorN(0)
}

// StartCoordinatorN starts a process for coordinator i on its address and
// debug address and waits until it serves. On failure the process is
// killed and waited for before the test fails.
func (c *Cluster) StartCoordinatorN(i int) {
	c.t.Helper()
	co := c.coordinator(i)
	endpoint := c.s3.Endpoint
	if co.gate != nil {
		endpoint = "http://" + co.gate.addr
	}
	args := []string{
		"--listen", co.addr, "--debug-status-addr", co.debug, "--metrics-listen", co.metrics,
		"--s3-endpoint", endpoint, "--s3-bucket", c.s3.Bucket, "--s3-region", c.s3.Region,
		"--s3-path-style=" + strconv.FormatBool(c.s3.PathStyle), "--prefix", c.prefix,
		"--auth-file", c.auth, "--topology-dir", c.topo,
	}
	if co.members != "" {
		args = append(args, "--members-file", co.members, "--member-id", co.id)
	}
	if c.tlsDir != "" {
		args = append(args, "--tls-dir", c.tlsDir)
	} else {
		args = append(args, "--plaintext")
	}
	if co.api != "" {
		args = append(args, "--api-listen", co.api, "--api-token-file", c.apiTokenFile)
	}
	if c.opts.BatchAge > 0 {
		args = append(args, "--batch-age", c.opts.BatchAge.String())
	}
	grace := c.opts.BatchLeaseGrace
	if grace <= 0 {
		grace = DefaultBatchLeaseGrace
	}
	args = append(args, "--batch-lease-grace", grace.String())
	if seg := c.opts.Segment; seg.SegmentBytes > 0 {
		args = append(args, "--segment-bytes", strconv.Itoa(seg.SegmentBytes))
	}
	if seg := c.opts.Segment; seg.SegmentAge > 0 {
		args = append(args, "--segment-age", seg.SegmentAge.String())
	}
	if q := c.opts.SegmentCacheBytes; q != "" {
		args = append(args, "--segment-cache-bytes", q)
	}
	if q := c.opts.MemoryLimit; q != "" {
		args = append(args, "--memory-limit", q)
	}
	for _, f := range []struct {
		name string
		d    time.Duration
	}{
		{"--retention-sweep", c.opts.RetentionSweep},
		{"--retention-adopt", c.opts.RetentionAdopt},
		{"--retention-default", c.opts.RetentionDefault},
		{"--trim-interval", c.opts.TrimInterval},
		{"--trim-settle", c.opts.TrimSettle},
	} {
		switch {
		case f.d > 0:
			args = append(args, f.name, f.d.String())
		case f.d < 0:
			args = append(args, f.name, "0")
		}
	}
	cmd := exec.Command(filepath.Join(c.bin, coordinatorBin), args...)
	cmd.Env = append(os.Environ(), "AWS_ACCESS_KEY_ID="+c.s3.AccessKey, "AWS_SECRET_ACCESS_KEY="+c.s3.SecretKey)

	name := "coordinator"
	if len(c.coords) > 1 {
		name += strconv.Itoa(i)
	}
	c.mu.Lock()
	if co.proc != nil {
		c.mu.Unlock()
		c.t.Fatalf("harness: %s already running", name)
	}
	p, err := startProcess(c.t, cmd, name)
	if err == nil {
		co.proc = p
		c.starts++
	}
	c.mu.Unlock()
	if err != nil {
		c.t.Fatal(err)
	}

	// Poll without c.mu, so that supervisors keep issuing tokens.
	if err := c.awaitServing(co, p); err != nil {
		c.stopCoordinator(co, p)
		c.t.Fatal(err)
	}
}

// coordinator returns coordinator i, failing the test if there is none.
func (c *Cluster) coordinator(i int) *coordinator {
	c.t.Helper()
	if i < 0 || i >= len(c.coords) {
		c.t.Fatalf("harness: no coordinator %d of %d", i, len(c.coords))
	}
	return c.coords[i]
}

// Scrape returns coordinator i's metrics in Prometheus text format, as its
// --metrics-listen endpoint serves them.
func (c *Cluster) Scrape(i int) string {
	c.t.Helper()
	co := c.coordinator(i)
	resp, err := http.Get("http://" + co.metrics + names.MetricsPath)
	if err != nil {
		c.t.Fatalf("harness: scraping coordinator %d: %v", i, err)
	}
	defer resp.Body.Close()
	var b bytes.Buffer
	if _, err := b.ReadFrom(resp.Body); err != nil || resp.StatusCode != http.StatusOK {
		c.t.Fatalf("harness: scraping coordinator %d: %s %v", i, resp.Status, err)
	}
	return b.String()
}

// awaitServing waits until co's process p answers on its debug address.
// The debug listener opens after the shim listener, so any answer means the
// coordinator serves.
func (c *Cluster) awaitServing(co *coordinator, p *process) error {
	deadline := time.Now().Add(c.startTimeout)
	for {
		resp, err := c.http.Get("http://" + co.debug + "/status")
		if err == nil {
			resp.Body.Close()
			return nil
		}
		select {
		case <-p.done:
			return fmt.Errorf("harness: coordinator exited during startup: %v", p.cmd.ProcessState)
		case <-time.After(20 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("harness: coordinator not serving after %v: %v", c.startTimeout, err)
		}
	}
}

// KillCoordinator kills coordinator 0; see KillCoordinatorN.
func (c *Cluster) KillCoordinator() { c.KillCoordinatorN(0) }

// KillCoordinatorN SIGKILLs coordinator i's process, if it runs, and waits
// for it to exit.
func (c *Cluster) KillCoordinatorN(i int) {
	c.t.Helper()
	co := c.coordinator(i)
	c.mu.Lock()
	p := co.proc
	c.mu.Unlock()
	if p != nil {
		c.stopCoordinator(co, p)
	}
}

// CoordinatorRestarts returns how many coordinator processes were started
// after the first one of each coordinator.
func (c *Cluster) CoordinatorRestarts() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return max(c.starts-len(c.coords), 0)
}

// CoordinatorPID returns the process ID of coordinator 0, or 0 while it
// does not run.
func (c *Cluster) CoordinatorPID() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p := c.coords[0].proc; p != nil {
		return p.cmd.Process.Pid
	}
	return 0
}

// stopCoordinator SIGKILLs p, waits for it and its log, and forgets it if
// it is still co's process.
func (c *Cluster) stopCoordinator(co *coordinator, p *process) {
	p.kill()
	<-p.done
	c.mu.Lock()
	if co.proc == p {
		co.proc = nil
	}
	c.mu.Unlock()
}

// SetMembers replaces coordinator of's members file with the coordinators
// ids (none: the membership is not known). The file is replaced atomically;
// the coordinator reads it again within its poll interval. It needs
// Options.Coordinators above 1.
func (c *Cluster) SetMembers(of int, ids ...int) {
	c.t.Helper()
	c.coordinator(of)
	for _, id := range ids {
		c.coordinator(id)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.coords) < 2 {
		c.t.Fatal("harness: SetMembers needs Options.Coordinators above 1")
	}
	if err := c.writeMembersLocked(of, ids); err != nil {
		c.t.Fatal(err)
	}
}

// SetMembersAll is SetMembers for every coordinator, whether it runs or
// not.
func (c *Cluster) SetMembersAll(ids ...int) {
	c.t.Helper()
	for of := range c.coords {
		c.SetMembers(of, ids...)
	}
}

// members returns the coordinators ids as members.
func (c *Cluster) members(ids []int) []member.Member {
	ms := make([]member.Member, 0, len(ids))
	for _, id := range ids {
		// Every coordinator the harness starts is of this version; one in
		// Options.WithoutTrimCap is listed as if it were not.
		m := member.Member{ID: c.coords[id].id, ShimAddr: c.coords[id].addr, Caps: []string{names.CapTrim}}
		if c.coords[id].noTrimCap {
			m.Caps = nil
		}
		ms = append(ms, m)
	}
	return ms
}

// AnnounceTrim lists coordinator id with the trim capability from now on
// (it was in Options.WithoutTrimCap): every members file is written again
// with its current members, as when a member of the previous version is
// replaced by one of this version.
func (c *Cluster) AnnounceTrim(id int) {
	c.t.Helper()
	c.coordinator(id)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.coords[id].noTrimCap = false
	for of, co := range c.coords {
		if co.members == "" {
			continue
		}
		if err := c.writeMembersLocked(of, co.memberIDs); err != nil {
			c.t.Fatal(err)
		}
	}
}

// writeMembersLocked replaces coordinator of's members file atomically: a
// temporary file in the same directory, renamed over it.
func (c *Cluster) writeMembersLocked(of int, ids []int) error {
	data, err := json.Marshal(c.members(ids))
	if err != nil {
		return err
	}
	path := c.coords[of].members
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	c.coords[of].memberIDs = slices.Clone(ids)
	return nil
}

// OwnerOf returns which of the coordinators ids owns run by rendezvous
// hashing (member.Rendezvous over member.RunKey).
func (c *Cluster) OwnerOf(run *Run, ids ...int) int {
	c.t.Helper()
	for _, id := range ids {
		c.coordinator(id)
	}
	m, ok := member.Rendezvous(c.members(ids), member.RunKey(Namespace, run.uid))
	if !ok {
		c.t.Fatal("harness: OwnerOf needs at least one coordinator")
	}
	for i, co := range c.coords {
		if co.id == m.ID {
			return i
		}
	}
	panic("unreachable")
}

// Holder returns, in order, the running coordinators whose debug status
// holds run: they hold at least one of its nodes. A coordinator that does
// not run holds nothing. A running one that does not answer fails the test
// at once, so call Holder from the test goroutine and only where no poll
// surrounds it; a poll uses TryHolder.
func (c *Cluster) Holder(run *Run) []int {
	c.t.Helper()
	out, err := c.TryHolder(run)
	if err != nil {
		c.t.Fatal(err)
	}
	return out
}

// TryHolder is Holder, but a running coordinator that does not answer is
// an error the caller may retry.
func (c *Cluster) TryHolder(run *Run) ([]int, error) {
	var out []int
	for i, debug := range c.runningDebug() {
		if debug == "" {
			continue
		}
		for _, node := range run.order {
			_, found, err := c.statusAt(debug, run.uid, node)
			if err != nil {
				return nil, fmt.Errorf("harness: coordinator %d: %w", i, err)
			}
			if found {
				out = append(out, i)
				break
			}
		}
	}
	return out, nil
}

// HoldWrites makes coordinator 0's writes of every object whose key ends
// in key wait: held is closed when the first one arrives. release refuses
// those waiting with 503 (a live coordinator retries) and lets all later
// ones through. A held write is therefore never forwarded, whether or not
// the coordinator that sent it is still alive. It requires Options.StoreGate.
func (c *Cluster) HoldWrites(key string) (held <-chan struct{}, release func()) {
	c.t.Helper()
	g := c.coords[0].gate
	if g == nil {
		c.t.Fatal("harness: HoldWrites needs Options.StoreGate")
	}
	h := g.hold(key)
	return h.held, func() { g.unhold(h) }
}

// DelayWritesN makes coordinator i's writes of every object whose key
// starts with prefix wait; held returns their keys so far, in the order
// they arrived. release forwards each waiting write to the store unchanged,
// even when the coordinator has given up on it since, as a network
// delivers a request already sent, and returns once the store has answered
// them all; later writes pass. It requires Options.StoreGate.
func (c *Cluster) DelayWritesN(i int, prefix string) (held func() []string, release func()) {
	c.t.Helper()
	g := c.coordinator(i).gate
	if g == nil {
		c.t.Fatal("harness: DelayWritesN needs Options.StoreGate")
	}
	d := g.delay(prefix)
	return d.keys, func() { g.undelay(d) }
}

// RefusedCreatesN returns the keys of coordinator i's conditional creates
// (PUT with If-None-Match) that the store refused with 412, as its gate saw
// them, in order. It requires Options.StoreGate.
func (c *Cluster) RefusedCreatesN(i int) []string {
	c.t.Helper()
	g := c.coordinator(i).gate
	if g == nil {
		c.t.Fatal("harness: RefusedCreatesN needs Options.StoreGate")
	}
	return g.refusedKeys()
}

// ObjectDigest returns the length and SHA-256 of the object at key, read
// straight from the store; found is false when there is none. It fails the
// test on a store error, so it must run on the test's goroutine; inside a
// require.Eventually condition use TryObjectDigest.
func (c *Cluster) ObjectDigest(key string) (d Digest, found bool) {
	c.t.Helper()
	d, found, err := c.TryObjectDigest(key)
	if err != nil {
		c.t.Fatal(err)
	}
	return d, found
}

// TryObjectDigest is ObjectDigest that returns a store error instead of
// failing the test: safe off the test's goroutine.
func (c *Cluster) TryObjectDigest(key string) (d Digest, found bool, err error) {
	data, _, err := c.store.Get(context.Background(), key)
	if errors.Is(err, objstore.ErrNotFound) {
		return d, false, nil
	}
	if err != nil {
		return d, false, fmt.Errorf("harness: reading %s: %w", key, err)
	}
	return Digest{Len: uint64(len(data)), SHA256: sha256.Sum256(data)}, true, nil
}

// runningDebug returns the debug address of every coordinator, empty for
// those that do not run.
func (c *Cluster) runningDebug() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.coords))
	for i, co := range c.coords {
		if co.proc != nil {
			out[i] = co.debug
		}
	}
	return out
}

// issueToken registers a fresh token for id in the auth file and writes it
// to its own token file, whose path it returns.
func (c *Cluster) issueToken(id identity) (string, error) {
	tok := randHex(16)
	c.mu.Lock()
	c.tokens[tok] = id
	err := c.writeAuthLocked()
	c.mu.Unlock()
	if err != nil {
		return "", err
	}
	name := fmt.Sprintf("%s.%d.token", id.Node, id.Attempt)
	if id.Slot != nil {
		name = fmt.Sprintf("%s.r%d.%d.token", id.Node, *id.Slot, id.Attempt)
	}
	path := filepath.Join(c.dir, "runs", id.RunUID, name)
	return path, os.WriteFile(path, []byte(tok), 0o600)
}

// writeAuthLocked replaces the auth file atomically. The coordinator
// re-reads it when its modification time changes, so every write gets a
// strictly later one, even on file systems with coarse timestamps.
func (c *Cluster) writeAuthLocked() error {
	data, err := json.Marshal(c.tokens)
	if err != nil {
		return err
	}
	tmp := c.auth + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, c.auth); err != nil {
		return err
	}
	mtime := time.Now()
	if !c.authMtime.IsZero() && mtime.Before(c.authMtime.Add(time.Second)) {
		mtime = c.authMtime.Add(time.Second)
	}
	c.authMtime = mtime
	return os.Chtimes(c.auth, mtime, mtime)
}

// Validities of the harness's certificate authority, short enough that
// RotateCA can step it past a rotation with certificates that are all valid
// now: the CA is created caAge ago, so that it is past half its life.
const (
	caValidity = 4 * time.Hour
	caAge      = 3 * time.Hour
)

func caOptions(now time.Time) pki.Options {
	return pki.Options{CAValidity: caValidity, LeafValidity: caValidity, Propagation: time.Hour,
		DNSNames: pki.CoordinatorDNSNames(), Now: func() time.Time { return now }}
}

// createCALocked creates the certificate authority and writes its files.
func (c *Cluster) createCALocked() error {
	c.tlsDir, c.caFile = filepath.Join(c.dir, names.CoordinatorTLSSecret), filepath.Join(c.dir, names.CABundleKey)
	if err := os.MkdirAll(c.tlsDir, 0o700); err != nil {
		return err
	}
	s, _, err := pki.Step(pki.State{}, caOptions(time.Now().Add(-caAge)))
	if err != nil {
		return err
	}
	c.ca = s
	return c.writeCALocked()
}

// RotateCA steps the certificate authority past a rotation: a new CA is
// created, published and then signs a new serving certificate, while the
// old CA stays in the bundle. It rewrites the coordinator's certificate and
// the shims' bundle; the coordinator reloads them, and shims read the bundle
// at their next dial. It needs Options.TLS.
func (c *Cluster) RotateCA() {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tlsDir == "" {
		c.t.Fatal("harness: RotateCA needs Options.TLS")
	}
	s := c.ca
	for _, now := range []time.Time{time.Now().Add(-time.Hour), time.Now()} {
		var err error
		if s, _, err = pki.Step(s, caOptions(now)); err != nil {
			c.t.Fatal(err)
		}
	}
	if s.Next != nil || len(s.Retired) != 1 || bytes.Equal(s.Current.CertPEM, c.ca.Current.CertPEM) {
		c.t.Fatal("harness: the certificate authority did not rotate")
	}
	c.ca = s
	if err := c.writeCALocked(); err != nil {
		c.t.Fatal(err)
	}
}

// writeCALocked writes the serving certificate and key, then the bundle,
// each replaced atomically.
func (c *Cluster) writeCALocked() error {
	for _, f := range []struct {
		path string
		data []byte
	}{
		{filepath.Join(c.tlsDir, names.TLSCertKey), c.ca.Leaf.CertPEM},
		{filepath.Join(c.tlsDir, names.TLSKeyKey), c.ca.Leaf.KeyPEM},
		{c.caFile, c.ca.Bundle()},
	} {
		tmp := f.path + ".tmp"
		if err := os.WriteFile(tmp, f.data, 0o600); err != nil {
			return err
		}
		if err := os.Rename(tmp, f.path); err != nil {
			return err
		}
	}
	return nil
}

// shimEnv is the environment that gives a shim the cluster's CA bundle and
// the coordinator's name, empty without Options.TLS.
func (c *Cluster) shimEnv() []string {
	if c.caFile == "" {
		return nil
	}
	return []string{shim.EnvCAFile + "=" + c.caFile, shim.EnvServerName + "=" + names.CoordinatorServerName}
}

// status asks the coordinators for a node's status. found is false when
// none holds the node; err reports an unreachable coordinator. A single
// coordinator is asked whether or not its process runs. Of several, those
// that run are asked, and err is set only when none of them holds the node
// and one could not be asked, or none runs. When several hold the node
// (both believe they own the run), the status of the newest attempt wins,
// and of one attempt the connected one.
func (c *Cluster) status(runUID, node string) (st coord.NodeStatus, found bool, err error) {
	if len(c.coords) == 1 {
		return c.statusAt(c.coords[0].debug, runUID, node)
	}
	var errs []error
	running := false
	for _, debug := range c.runningDebug() {
		if debug == "" {
			continue
		}
		running = true
		s, ok, err := c.statusAt(debug, runUID, node)
		switch {
		case err != nil:
			errs = append(errs, err)
		case ok && (!found || s.Attempt > st.Attempt || s.Attempt == st.Attempt && s.Connected && !st.Connected):
			st, found = s, true
		}
	}
	switch {
	case !running:
		return st, false, errors.New("harness: no coordinator runs")
	case !found && len(errs) > 0:
		return st, false, errors.Join(errs...)
	}
	return st, found, nil
}

// statusAt asks the coordinator whose debug status address is debug for a
// node's status.
func (c *Cluster) statusAt(debug, runUID, node string) (st coord.NodeStatus, found bool, err error) {
	q := url.Values{"namespace": {Namespace}, "run": {runUID}, "node": {node}}
	resp, err := c.http.Get("http://" + debug + "/status?" + q.Encode())
	if err != nil {
		return st, false, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		return st, true, json.NewDecoder(resp.Body).Decode(&st)
	case http.StatusNotFound:
		return st, false, nil
	default:
		return st, false, fmt.Errorf("status: %s", resp.Status)
	}
}

// writeTopology writes <topology-dir>/<namespace>/<runUID>.json in the
// format of coord.NewFileTopology.
func (c *Cluster) writeTopology(t coord.RunTopology) error {
	type edge struct {
		Node     string  `json:"node"`
		Port     string  `json:"port"`
		LagLimit *uint64 `json:"lagLimit,omitempty"`
	}
	type parallel struct {
		MaxReplicas  int    `json:"maxReplicas"`
		BatchBytes   uint64 `json:"batchBytes"`
		Process      string `json:"process"`
		BatchTimeout string `json:"batchTimeout,omitempty"`
		MaxFailures  int    `json:"maxFailures,omitempty"`
	}
	type fileNode struct {
		ID       string    `json:"id"`
		Mode     string    `json:"mode"`
		Outputs  []string  `json:"outputs"`
		Input    *edge     `json:"input,omitempty"`
		Parallel *parallel `json:"parallel,omitempty"`
	}
	f := struct {
		Namespace    string     `json:"namespace"`
		RunUID       string     `json:"runUID"`
		Run          string     `json:"run,omitempty"`
		Pipeline     string     `json:"pipeline,omitempty"`
		Nodes        []fileNode `json:"nodes"`
		TrimConsumed bool       `json:"trimConsumed,omitempty"`
		Ended        bool       `json:"ended,omitempty"`
	}{Namespace: t.Namespace, RunUID: t.RunUID, Run: t.Run, Pipeline: t.Pipeline,
		TrimConsumed: t.TrimConsumed, Ended: t.Ended}
	for _, n := range t.Nodes {
		fn := fileNode{ID: n.ID, Mode: string(n.Mode), Outputs: n.Outputs}
		if n.Input != nil {
			fn.Input = &edge{Node: n.Input.Node, Port: n.Input.Port, LagLimit: n.Input.LagLimit}
		}
		if p := n.Parallel; p != nil {
			fn.Parallel = &parallel{MaxReplicas: p.MaxReplicas, BatchBytes: p.BatchBytes, Process: p.Process, MaxFailures: p.MaxFailures}
			if p.BatchTimeout > 0 {
				fn.Parallel.BatchTimeout = p.BatchTimeout.String()
			}
		}
		f.Nodes = append(f.Nodes, fn)
	}
	data, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Join(c.topo, t.Namespace)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	// Written whole under another name and renamed, so a coordinator never
	// reads half a file (Release rewrites it while coordinators run).
	tmp := filepath.Join(dir, "."+t.RunUID+".json.tmp")
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, t.RunUID+".json"))
}

// freeAddr returns a loopback address with a currently free port.
func freeAddr(t testing.TB) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
