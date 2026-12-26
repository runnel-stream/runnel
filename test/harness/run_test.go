package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/shim"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// exited runs a process to completion, optionally sending it sig first, and
// returns its wait status.
func exited(t *testing.T, sig syscall.Signal, args ...string) *os.ProcessState {
	t.Helper()
	cmd := exec.Command(args[0], args[1:]...)
	require.NoError(t, cmd.Start())
	if sig != 0 {
		require.NoError(t, cmd.Process.Signal(sig))
	}
	_ = cmd.Wait()
	return cmd.ProcessState
}

func TestCountedFailure(t *testing.T) {
	failed := exited(t, 0, "sh", "-c", "exit 3")
	sigkilled := exited(t, syscall.SIGKILL, "sleep", "60")
	sigtermed := exited(t, syscall.SIGTERM, "sleep", "60")

	// Only a SIGKILL death that Run.Kill asked for is uncounted.
	require.False(t, countedFailure(true, sigkilled))
	require.True(t, countedFailure(false, sigkilled), "SIGKILL from elsewhere")
	// The attempt failed on its own before the kill landed.
	require.True(t, countedFailure(true, failed))
	require.True(t, countedFailure(false, failed))
	require.True(t, countedFailure(true, sigtermed))
	// The shim was told to stop (Run.Terminate, or from elsewhere).
	terminated := exited(t, 0, "sh", "-c", "exit "+strconv.Itoa(shim.ExitTerminated))
	require.False(t, countedFailure(false, terminated))
	require.False(t, countedFailure(true, terminated))
}

// statusServer serves the given node statuses in turn on /status, the last
// one repeatedly.
func statusServer(t *testing.T, sts ...coord.NodeStatus) string {
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		st := sts[0]
		if len(sts) > 1 {
			sts = sts[1:]
		}
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(st)
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://")
}

// TestProgressWaitsForTheAttemptToEnd: progress is read only once the
// coordinator shows that the failed attempt's session ended; until then it
// may not yet hold everything the attempt delivered.
func TestProgressWaitsForTheAttemptToEnd(t *testing.T) {
	port := func(released uint64) []coord.PortStatus {
		return []coord.PortStatus{{Name: "output", Durable: released, Released: released}}
	}
	cases := []struct {
		name string
		sts  []coord.NodeStatus
		want uint64
	}{
		{"connected until it ends", []coord.NodeStatus{
			{Attempt: 2, Connected: true, Ports: port(0)},
			{Attempt: 2, Connected: true, Ports: port(0)},
			{Attempt: 2, Connected: false, Ports: port(640)},
		}, 640},
		// The failed attempt never reached the coordinator: it still shows
		// the previous one, which will not change.
		{"status shows the previous attempt", []coord.NodeStatus{{Attempt: 1, Connected: true, Ports: port(100)}}, 100},
		{"a newer attempt", []coord.NodeStatus{{Attempt: 3, Connected: true, Ports: port(200)}}, 200},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &Cluster{t: t, coords: []*coordinator{{debug: statusServer(t, tc.sts...)}}, http: &http.Client{Timeout: time.Second}}
			r := &Run{c: c, uid: "u", stop: make(chan struct{})}
			n := &node{spec: Node{ID: "n"}, outputs: []string{"output"}}
			got, ok := r.progress(n, 2)
			require.True(t, ok)
			require.Equal(t, tc.want, got)
		})
	}
}

// M2: an exit superseded by a newer attempt is uninteresting; the newest
// attempt itself superseded is a permanent failure.
func TestExitOutcome(t *testing.T) {
	require.Equal(t, outcomeDone, exitOutcome(0, 2, 2))
	require.Equal(t, outcomePermanent, exitOutcome(shim.ExitFatal, 2, 2))
	require.Equal(t, outcomePermanent, exitOutcome(shim.ExitNonDeterministic, 2, 2))
	require.Equal(t, outcomeRestart, exitOutcome(1, 2, 2))
	require.Equal(t, outcomeRestart, exitOutcome(shim.ExitTerminated, 2, 2))
	require.Equal(t, outcomeRestart, exitOutcome(-1, 2, 2))
	require.Equal(t, outcomeIgnore, exitOutcome(shim.ExitSuperseded, 1, 2))
	require.Equal(t, outcomePermanent, exitOutcome(shim.ExitSuperseded, 2, 2))
}

// TestProgressOfASinkIsItsInput: a node no other node reads from is judged
// by its input position, any other node by its released output (spec
// section 8, the operator's rule).
func TestProgressOfASinkIsItsInput(t *testing.T) {
	st := coord.NodeStatus{Attempt: 2, Connected: false, InputPosition: 900,
		Ports: []coord.PortStatus{{Name: "output", Durable: 7, Released: 7}}}
	c := &Cluster{t: t, coords: []*coordinator{{debug: statusServer(t, st)}}, http: &http.Client{Timeout: time.Second}}
	r := &Run{c: c, uid: "u", stop: make(chan struct{})}

	sink := &node{spec: Node{ID: "n", Input: &coord.EdgeRef{Node: "up", Port: "output"}}, outputs: []string{"output"}, sink: true}
	got, ok := r.progress(sink, 2)
	require.True(t, ok)
	require.EqualValues(t, 900, got)

	inner := &node{spec: Node{ID: "n", Input: &coord.EdgeRef{Node: "up", Port: "output"}}, outputs: []string{"output"}}
	got, ok = r.progress(inner, 2)
	require.True(t, ok)
	require.EqualValues(t, 7, got)

	require.Equal(t, map[string]bool{"a": false, "b": false, "c": true, "d": false},
		sinks([]Node{{ID: "a"}, {ID: "b", Input: &coord.EdgeRef{Node: "a"}}, {ID: "c", Input: &coord.EdgeRef{Node: "b"}}, {ID: "d"}}))
}

// StoredBytes sums a prefix by a paged listing; ExitCodes records how every
// attempt ended, a killed one as -1.
func TestStoredBytesAndExitCodes(t *testing.T) {
	c := Start(t, Options{})
	r := c.Run([]Node{
		{ID: "gen", Cmd: []string{c.Prog("gen"), "-bytes", "300000", "-seed", "3"}},
		{ID: "load", Cmd: []string{c.Prog("ctl"), "discard"}, NoOutputs: true,
			Input: &coord.EdgeRef{Node: "gen", Port: "output"}},
	})
	require.NoError(t, r.Wait(time.Minute))
	objs, err := c.Store().List(context.Background(), r.StreamPrefix("gen", "output"))
	require.NoError(t, err)
	var want int64
	for _, o := range objs {
		want += o.Size
	}
	got, err := c.StoredBytes(r.StreamPrefix("gen", "output"))
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.GreaterOrEqual(t, got, int64(300000))
	all, err := c.StoredBytes("")
	require.NoError(t, err)
	require.GreaterOrEqual(t, all, got)
	require.Equal(t, []int{0}, r.ExitCodes("gen"))

	k := c.Run([]Node{{ID: "idle", Cmd: []string{c.Prog("ctl"), "ignore-stdin"}, Mode: stream.ModeCheckpoint}})
	require.Eventually(t, func() bool { return k.Kill("idle") }, 10*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool { return k.Attempts("idle") == 2 }, 10*time.Second, 20*time.Millisecond)
	k.Stop()
	require.Equal(t, -1, k.ExitCodes("idle")[0])
}

// fatalRecorder is a testing.TB whose Fatal and Fatalf record the message
// and stop the calling goroutine's function by a panic that sealedFails
// recovers, so that a test can assert that a helper fails its test.
type fatalRecorder struct {
	testing.TB
	msg string
}

type fatalStop struct{}

func (f *fatalRecorder) Helper() {}

func (f *fatalRecorder) Fatal(args ...any) { f.msg = fmt.Sprint(args...); panic(fatalStop{}) }

func (f *fatalRecorder) Fatalf(format string, args ...any) {
	f.msg = fmt.Sprintf(format, args...)
	panic(fatalStop{})
}

// TestSealedFailsOnAStreamItCannotRead: Run.Sealed answers "not sealed"
// for a stream that holds nothing yet, and fails the test, rather than
// answering "not sealed", for a stream whose sealed.json cannot be parsed.
func TestSealedFailsOnAStreamItCannotRead(t *testing.T) {
	endpoint := os.Getenv(EnvS3Endpoint)
	if endpoint == "" {
		t.Skipf("%s not set", EnvS3Endpoint)
	}
	c := &Cluster{t: t, prefix: names.Product, s3: objstore.S3Config{Endpoint: endpoint, Region: "us-east-1",
		AccessKey: "minioadmin", SecretKey: "minioadmin", PathStyle: true, Bucket: names.Product + "-e2e-" + randHex(8)}}
	c.createBucket()
	r := &Run{c: c, uid: "u", nodes: map[string]*node{}}
	sealedFails := func(node string) (sealed bool, msg string) {
		rec := &fatalRecorder{TB: t}
		c.t = rec
		defer func() {
			c.t = t
			if v := recover(); v != nil {
				if _, ok := v.(fatalStop); !ok {
					panic(v)
				}
				msg = rec.msg
			}
		}()
		return r.Sealed(node, "output"), ""
	}

	sealed, msg := sealedFails("empty")
	require.Empty(t, msg)
	require.False(t, sealed)

	ctx := context.Background()
	key := stream.SealedKey(c.prefix, r.key("broken", "output"))
	data := []byte("not a sealed marker")
	require.NoError(t, c.store.PutIfAbsent(ctx, key, data, wire.CRC32C(data)))
	_, msg = sealedFails("broken")
	require.Contains(t, msg, "harness: reading broken/output")
	require.Contains(t, msg, key)
}
