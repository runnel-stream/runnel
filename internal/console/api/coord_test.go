package api

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes"

	"runnel.stream/runnel/internal/console/server"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/test/envtest"
)

// fakeCoordinator stands in for the coordinator's read and queue APIs over
// TLS: one run "etl-1" in namespace "cinelabs-dev" whose port read/out
// holds data, and a queue "inbox" whose pushes it records.
type fakeCoordinator struct {
	srv *httptest.Server

	mu       sync.Mutex
	data     []byte
	trimmed  uint64
	sealed   bool
	tokens   []string // the bearer of every request, in order
	pushes   [][]byte // the body of every push
	reads    []string // the query of every stream read
	pushCode int      // when set, pushes answer this status
	stale    bool     // the listing shows the stream untrimmed, as before a trim
	head     uint64   // the end of the kept head below the trim point (0: none)
	// failAfter stream reads are answered, the rest fail with 500 (-1:
	// none fail).
	failAfter int
	// While gate is set, a stream read sends on entered and then waits
	// for gate before it is answered.
	gate    chan struct{}
	entered chan struct{}
	// onRead, when set, is called with the count of stream reads so far,
	// the lock held, before each read is answered.
	onRead func(n int)
}

func newFakeCoordinator(t *testing.T) *fakeCoordinator {
	t.Helper()
	f := &fakeCoordinator{failAfter: -1}
	mux := http.NewServeMux()
	const run = names.ReadAPIPrefix + "/namespaces/cinelabs-dev/runs/etl-1"
	mux.HandleFunc("GET "+run+"/streams", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		trimmed := f.trimmed
		if f.stale {
			trimmed = 0
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"streams": []map[string]any{{
			"node": "read", "port": "out", "mode": "replay", "length": len(f.data), "released": len(f.data),
			"sealed": f.sealed, "trimmed": trimmed}}})
	})
	mux.HandleFunc("GET "+run+"/streams/{node}/{port}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		gate, entered := f.gate, f.entered
		f.mu.Unlock()
		if gate != nil {
			entered <- struct{}{}
			<-gate
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		f.reads = append(f.reads, r.URL.RawQuery)
		if f.onRead != nil {
			f.onRead(len(f.reads))
		}
		if f.failAfter == 0 {
			http.Error(w, "disk on fire", http.StatusInternalServerError)
			return
		}
		if f.failAfter > 0 {
			f.failAfter--
		}
		if r.PathValue("node") != "read" || r.PathValue("port") != "out" {
			http.Error(w, "port not found", http.StatusNotFound)
			return
		}
		offset, err := strconv.ParseUint(r.URL.Query().Get("offset"), 10, 64)
		require.NoError(t, err)
		limit, err := strconv.ParseUint(r.URL.Query().Get("limit"), 10, 64)
		require.NoError(t, err)
		require.LessOrEqual(t, limit, uint64(16<<20), "within the read API's own cut")
		released := uint64(len(f.data))
		w.Header().Set(names.HeaderReleased, strconv.FormatUint(released, 10))
		w.Header().Set(names.HeaderSealed, strconv.FormatBool(f.sealed))
		end := offset + min(limit, released-offset)
		switch {
		case offset < f.head && f.head < f.trimmed:
			// Read from the kept head: the answer ends where it does.
			_, _ = w.Write(f.data[offset:min(end, f.head)])
			return
		case offset < f.trimmed:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusGone)
			_ = json.NewEncoder(w).Encode(map[string]uint64{"trimmed": f.trimmed})
			return
		case offset > released:
			http.Error(w, "beyond released", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		_, _ = w.Write(f.data[offset:end])
	})
	mux.HandleFunc("GET "+names.ReadAPIPrefix+"/namespaces/{ns}/runs/{run}/streams", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "run not found", http.StatusNotFound)
	})
	mux.HandleFunc("POST "+names.QueueAPIPrefix+"/namespaces/{ns}/queues/{queue}/items", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if r.PathValue("ns") != "cinelabs-dev" || r.PathValue("queue") != "inbox" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"no queue","reason":"no_queue"}`))
			return
		}
		if f.pushCode != 0 {
			w.Header().Set("Retry-After", "2")
			http.Error(w, "busy", f.pushCode)
			return
		}
		require.Equal(t, "application/jsonl", r.Header.Get("Content-Type"))
		var body bytes.Buffer
		_, _ = body.ReadFrom(r.Body)
		f.pushes = append(f.pushes, body.Bytes())
		w.Header().Set("Content-Type", "application/jsonl")
		sc := bufio.NewScanner(bytes.NewReader(body.Bytes()))
		i := 0
		for sc.Scan() {
			var it queue.PushItem
			require.NoError(t, json.Unmarshal(sc.Bytes(), &it))
			res := queue.PushResult{ID: fmt.Sprintf("id-%d", i), Result: "created", State: queue.StateWaiting}
			if it.Key == "dup" {
				res.Result = "exists"
			}
			if string(it.Params) == "[]" {
				res = queue.PushResult{ID: fmt.Sprintf("id-%d", i), Result: "error", Error: "params must be an object"}
			}
			b, _ := json.Marshal(res)
			_, _ = w.Write(append(b, '\n'))
			i++
		}
	})
	f.srv = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.tokens = append(f.tokens, r.Header.Get("Authorization"))
		f.mu.Unlock()
		mux.ServeHTTP(w, r)
	}))
	f.srv.StartTLS()
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeCoordinator) set(data []byte, trimmed uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.data, f.trimmed = data, trimmed
}

// setHead holds data trimmed below trimmed, its kept head ending at head.
func (f *fakeCoordinator) setHead(data []byte, head, trimmed uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.data, f.head, f.trimmed = data, head, trimmed
}

// setSealed holds data, untrimmed and sealed.
func (f *fakeCoordinator) setSealed(data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.data, f.trimmed, f.sealed = data, 0, true
}

// lastRead is the query of the last stream read.
func (f *fakeCoordinator) lastRead() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reads[len(f.reads)-1]
}

func (f *fakeCoordinator) lastToken() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.tokens[len(f.tokens)-1]
}

// coordEnv is the API with a coordinator: the fake's CA in a file, the
// console's coordinator token in another.
type coordEnv struct {
	*env
	fake      *fakeCoordinator
	tokenFile string
}

func startCoord(t *testing.T) *coordEnv {
	t.Helper()
	return startCoordConfig(t, func(*Config) {})
}

// startCoordConfig is startCoord with its Config changed by mod first.
func startCoordConfig(t *testing.T, mod func(*Config)) *coordEnv {
	t.Helper()
	t.Parallel()
	cfg, c := envtest.Start(t)
	cs, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	dir := t.TempDir()
	file := filepath.Join(dir, "token")
	require.NoError(t, os.WriteFile(file, []byte(testToken), 0o600))
	fake := newFakeCoordinator(t)
	caFile := filepath.Join(dir, "ca.crt")
	require.NoError(t, os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: fake.srv.Certificate().Raw}), 0o600))
	tokenFile := filepath.Join(dir, "coordinator-token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("console-token-1\n"), 0o600))
	coord, err := NewCoordinator(fake.srv.URL, tokenFile, caFile)
	require.NoError(t, err)
	s := server.New(server.Config{Addr: "127.0.0.1:0", TokenFile: file, Client: c})
	e := &env{t: t, cfg: cfg, c: c, clock: time.Unix(1_800_000_000, 0)}
	cc := Config{Client: c, Reader: c, Pods: cs.CoreV1(), Now: func() time.Time { return e.clock }, Coordinator: coord}
	mod(&cc)
	Register(s, cc)
	e.h = s.Handler()
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	return &coordEnv{env: e, fake: fake, tokenFile: tokenFile}
}

type sampleJSON struct {
	Records   []string `json:"records"`
	Truncated bool     `json:"truncated"`
}

const (
	streamPath   = "/api/envs/cinelabs/dev/runs/etl-1/streams/read/out"
	bytesPath    = streamPath + "/bytes"
	downloadPath = streamPath + "/download"
)

// lines is n records "rec-<i>", each ended by a newline.
func lines(n int) []byte {
	var b bytes.Buffer
	for i := range n {
		fmt.Fprintf(&b, "rec-%d\n", i)
	}
	return b.Bytes()
}

func TestCoordinatorURLDefault(t *testing.T) {
	require.Equal(t, "https://"+names.CoordinatorServerName+":"+strconv.Itoa(names.APIPort), names.ConsoleCoordinatorURL)
}

func TestStreamSampleHead(t *testing.T) {
	e := startCoord(t)
	e.fake.set(lines(5), 0)
	w := e.do("GET", streamPath+"?mode=head&records=3", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	s := decodeBody[sampleJSON](t, w)
	require.Equal(t, []string{"rec-0", "rec-1", "rec-2"}, s.Records)
	require.True(t, s.Truncated)
	require.Equal(t, "Bearer console-token-1", e.fake.lastToken())

	// All of it: not truncated. head is the default mode.
	s = decodeBody[sampleJSON](t, e.do("GET", streamPath+"?records=10", ""))
	require.Equal(t, []string{"rec-0", "rec-1", "rec-2", "rec-3", "rec-4"}, s.Records)
	require.False(t, s.Truncated)

	// A trimmed stream begins at its trim point.
	data := lines(5)
	e.fake.set(data, uint64(len("rec-0\nrec-1\n")))
	s = decodeBody[sampleJSON](t, e.do("GET", streamPath+"?mode=head&records=2", ""))
	require.Equal(t, []string{"rec-2", "rec-3"}, s.Records)
	require.True(t, s.Truncated)
	// Trimmed since the listing: the read's 410 names the new start.
	e.fake.mu.Lock()
	e.fake.stale = true
	e.fake.mu.Unlock()
	s = decodeBody[sampleJSON](t, e.do("GET", streamPath+"?mode=head&records=2", ""))
	require.Equal(t, []string{"rec-2", "rec-3"}, s.Records)
	e.fake.mu.Lock()
	e.fake.stale = false
	e.fake.mu.Unlock()

	// Binary records are base64, valid UTF-8 ones strings.
	e.fake.set([]byte("héllo\n\xff\xfe\x00\n"), 0)
	s = decodeBody[sampleJSON](t, e.do("GET", streamPath+"?mode=head", ""))
	require.Equal(t, []string{"héllo", "base64:" + base64.StdEncoding.EncodeToString([]byte("\xff\xfe\x00"))}, s.Records)
	require.False(t, s.Truncated)

	// An empty stream.
	e.fake.set(nil, 0)
	s = decodeBody[sampleJSON](t, e.do("GET", streamPath, ""))
	require.Equal(t, []string{}, s.Records)
	require.False(t, s.Truncated)
}

// TestStreamSampleKeptHead: a head sample of a trimmed stream whose head
// is kept (retention.recordBytes) shows the kept head; the short answer
// and the 410 after it say that the head ends there, and the sample says
// so.
func TestStreamSampleKeptHead(t *testing.T) {
	e := startCoord(t)
	data := lines(10)
	e.fake.set(data, uint64(len(lines(6))))
	e.fake.mu.Lock()
	e.fake.head = uint64(len(lines(2)))
	e.fake.mu.Unlock()
	w := e.do("GET", streamPath+"?mode=head&records=5", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var s struct {
		Records      []string `json:"records"`
		Truncated    bool     `json:"truncated"`
		KeptHeadEnds bool     `json:"keptHeadEnds"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &s))
	require.Equal(t, []string{"rec-0", "rec-1"}, s.Records)
	require.True(t, s.Truncated)
	require.True(t, s.KeptHeadEnds)

	// No kept head: the stream from its trim point, as before.
	e.fake.mu.Lock()
	e.fake.head = 0
	e.fake.mu.Unlock()
	s.KeptHeadEnds = false
	require.NoError(t, json.Unmarshal(e.do("GET", streamPath+"?mode=head&records=2", "").Body.Bytes(), &s))
	require.Equal(t, []string{"rec-6", "rec-7"}, s.Records)
	require.False(t, s.KeptHeadEnds)
}

func TestStreamSampleTail(t *testing.T) {
	e := startCoord(t)
	e.fake.set(lines(5), 0)
	w := e.do("GET", streamPath+"?mode=tail&records=2", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	s := decodeBody[sampleJSON](t, w)
	require.Equal(t, []string{"rec-3", "rec-4"}, s.Records)
	require.True(t, s.Truncated)

	s = decodeBody[sampleJSON](t, e.do("GET", streamPath+"?mode=tail&records=200", ""))
	require.Equal(t, []string{"rec-0", "rec-1", "rec-2", "rec-3", "rec-4"}, s.Records)
	require.False(t, s.Truncated)

	// A long stream: the tail reads only its end, and drops the record
	// the read began inside.
	e.fake.set(lines(100_000), 0)
	s = decodeBody[sampleJSON](t, e.do("GET", streamPath+"?mode=tail&records=3", ""))
	require.Equal(t, []string{"rec-99997", "rec-99998", "rec-99999"}, s.Records)
	require.True(t, s.Truncated)
	e.fake.mu.Lock()
	last := e.fake.reads[len(e.fake.reads)-1]
	e.fake.mu.Unlock()
	require.NotContains(t, last, "offset=0&", "the tail does not read from the start")
}

// Review Focus 5: huge outputs are cut within the bounds, truncated.
func TestStreamSampleBounded(t *testing.T) {
	e := startCoord(t)
	e.fake.set(lines(1000), 0)
	for _, mode := range []string{"head", "tail"} {
		s := decodeBody[sampleJSON](t, e.do("GET", streamPath+"?mode="+mode+"&records=1000", ""))
		require.Len(t, s.Records, maxSampleRecords, mode)
		require.True(t, s.Truncated, mode)
	}
	s := decodeBody[sampleJSON](t, e.do("GET", streamPath+"?mode=head&records=1000", ""))
	require.Equal(t, "rec-0", s.Records[0])
	require.Equal(t, "rec-199", s.Records[199])

	// One record of 10 MiB: cut at 256 KiB, in either mode.
	big := bytes.Repeat([]byte("x"), 10<<20)
	e.fake.set(append(append([]byte("small\n"), big...), '\n'), 0)
	for _, mode := range []string{"head", "tail"} {
		w := e.do("GET", streamPath+"?mode="+mode+"&records=200", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		s := decodeBody[sampleJSON](t, w)
		total := 0
		for _, r := range s.Records {
			total += len(r)
		}
		require.LessOrEqual(t, total, maxSampleBytes, mode)
		require.Greater(t, total, maxSampleBytes/2, mode)
		require.True(t, s.Truncated, mode)
		require.Less(t, w.Body.Len(), maxSampleBytes+4096, mode)
	}
	// Records whose characters JSON escapes (control characters as
	// \u0001, and <, >, & as encoding/json writes them): the bound holds
	// for the escaped size, so for the body.
	wide := bytes.Repeat([]byte("\x01<&\"\\\t"), 200_000)
	e.fake.set(append(append(append([]byte("\x02\x03\n"), wide...), '\n'), wide[:1000]...), 0)
	for _, mode := range []string{"head", "tail"} {
		w := e.do("GET", streamPath+"?mode="+mode+"&records=200", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		s := decodeBody[sampleJSON](t, w)
		require.True(t, s.Truncated, mode)
		escaped := 0
		for _, r := range s.Records {
			require.False(t, strings.HasPrefix(r, "base64:"), "%s: valid UTF-8 stays text", mode)
			b, err := json.Marshal(r)
			require.NoError(t, err)
			escaped += len(b) - 2
		}
		require.LessOrEqual(t, escaped, maxSampleBytes, mode)
		if mode == "head" {
			require.Greater(t, escaped, maxSampleBytes-64, "head: the bound is filled")
		}
		require.Less(t, w.Body.Len(), maxSampleBytes+4096, mode)
	}
	// A wide binary record: base64 within the bound too.
	e.fake.set(append(bytes.Repeat([]byte{0xff}, 1<<20), '\n'), 0)
	s = decodeBody[sampleJSON](t, e.do("GET", streamPath+"?mode=head", ""))
	require.Len(t, s.Records, 1)
	require.True(t, strings.HasPrefix(s.Records[0], "base64:"))
	require.LessOrEqual(t, len(s.Records[0]), maxSampleBytes)
	require.True(t, s.Truncated)
	// The reads asked for no more than the bound and a little.
	e.fake.mu.Lock()
	defer e.fake.mu.Unlock()
	for _, q := range e.fake.reads {
		vals, err := urlQuery(q)
		require.NoError(t, err)
		limit, err := strconv.Atoi(vals)
		require.NoError(t, err)
		require.LessOrEqual(t, limit, maxSampleBytes+maxSampleRecords+1, q)
	}
}

// urlQuery is the limit of a read's query.
func urlQuery(q string) (string, error) {
	for _, kv := range strings.Split(q, "&") {
		if v, ok := strings.CutPrefix(kv, "limit="); ok {
			return v, nil
		}
	}
	return "", fmt.Errorf("no limit in %q", q)
}

func TestStreamSampleErrors(t *testing.T) {
	e := startCoord(t)
	e.fake.set(lines(3), 0)
	for _, c := range []struct {
		path string
		code int
	}{
		{"/api/envs/cinelabs/dev/runs/etl-1/streams/read/nope", http.StatusNotFound},
		{"/api/envs/cinelabs/dev/runs/other/streams/read/out", http.StatusNotFound},
		{"/api/envs/cinelabs/prod/runs/etl-1/streams/read/out", http.StatusNotFound},
		{streamPath + "?mode=middle", http.StatusBadRequest},
		{streamPath + "?records=0", http.StatusBadRequest},
		{streamPath + "?records=x", http.StatusBadRequest},
	} {
		w := e.do("GET", c.path, "")
		require.Equal(t, c.code, w.Code, "%s: %s", c.path, w.Body.String())
		require.NotEmpty(t, errorOf(t, w), c.path)
	}
}

func TestStreamBytesRange(t *testing.T) {
	e := startCoord(t)
	e.fake.set(lines(5), 0) // "rec-0\n…rec-4\n", 30 bytes
	w := e.do("GET", bytesPath+"?offset=6&limit=12", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "rec-1\nrec-2\n", w.Body.String())
	require.Equal(t, "application/octet-stream", w.Header().Get("Content-Type"))
	require.Equal(t, "30", w.Header().Get("Runnel-Released"))
	require.Equal(t, "false", w.Header().Get("Runnel-Sealed"))
	require.Empty(t, w.Header().Get("Runnel-Head-End"))

	// Defaults: from 0, a 256 KiB page.
	w = e.do("GET", bytesPath, "")
	require.Equal(t, string(lines(5)), w.Body.String())
	require.Contains(t, e.fake.lastRead(), "limit=262144")

	// At the end: 200 and nothing, the way to ask for news.
	w = e.do("GET", bytesPath+"?offset=30", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Empty(t, w.Body.String())

	// limit is cut to 1 MiB.
	e.do("GET", bytesPath+"?limit=99999999", "")
	require.Contains(t, e.fake.lastRead(), "limit=1048576")

	// Beyond the end.
	require.Equal(t, http.StatusRequestedRangeNotSatisfiable, e.do("GET", bytesPath+"?offset=31", "").Code)
	// Malformed.
	require.Equal(t, http.StatusBadRequest, e.do("GET", bytesPath+"?offset=-1", "").Code)
	require.Equal(t, http.StatusBadRequest, e.do("GET", bytesPath+"?limit=x", "").Code)
}

func TestStreamBytesTrimmedAndHead(t *testing.T) {
	e := startCoord(t)
	data := lines(5)
	e.fake.set(data, 12) // trimmed below "rec-2"
	w := e.do("GET", bytesPath+"?offset=0", "")
	require.Equal(t, http.StatusGone, w.Code)
	require.Equal(t, uint64(12), decodeBody[struct {
		Trimmed uint64 `json:"trimmed"`
	}](t, w).Trimmed)
	require.Equal(t, "rec-2\nrec-3\nrec-4\n", e.do("GET", bytesPath+"?offset=12", "").Body.String())

	// A kept head of 6 bytes below a trim point of 18.
	e.fake.setHead(data, 6, 18)
	w = e.do("GET", bytesPath+"?offset=0", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "rec-0\n", w.Body.String())
	require.Equal(t, "6", w.Header().Get("Runnel-Head-End"))
	require.Equal(t, http.StatusGone, e.do("GET", bytesPath+"?offset=6", "").Code)
}

func TestStreamBytesSealedBinaryAndErrors(t *testing.T) {
	e := startCoord(t)
	e.fake.setSealed([]byte("a\n\xff\xfe\n"))
	w := e.do("GET", bytesPath, "")
	require.Equal(t, "true", w.Header().Get("Runnel-Sealed"))
	require.Equal(t, []byte("a\n\xff\xfe\n"), w.Body.Bytes()) // bytes as they are
	require.Equal(t, http.StatusNotFound, e.do("GET", "/api/envs/cinelabs/dev/runs/etl-1/streams/read/nope/bytes", "").Code)
	require.Equal(t, http.StatusNotFound, e.do("GET", "/api/envs/cinelabs/dev/runs/Bad_Name/streams/read/out/bytes", "").Code)
}

// limit=0 is how the console asks for the released end and sealed flag
// alone: 200 with the headers and no body where the offset can be read,
// 410 with the trim point where it was trimmed.
func TestStreamBytesLimitZero(t *testing.T) {
	e := startCoord(t)
	e.fake.set(lines(5), 0)
	w := e.do("GET", bytesPath+"?offset=0&limit=0", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Empty(t, w.Body.Bytes())
	require.Equal(t, "30", w.Header().Get("Runnel-Released"))
	require.Equal(t, "false", w.Header().Get("Runnel-Sealed"))
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Empty(t, w.Header().Get("Runnel-Head-End"), "no answer is short of a limit of 0")
	require.Contains(t, e.fake.lastRead(), "limit=0")

	e.fake.set(lines(5), 12) // trimmed below "rec-2", no kept head
	w = e.do("GET", bytesPath+"?offset=0&limit=0", "")
	require.Equal(t, http.StatusGone, w.Code)
	body := decodeBody[struct {
		Error   string  `json:"error"`
		Trimmed *uint64 `json:"trimmed"`
	}](t, w)
	require.NotEmpty(t, body.Error)
	require.NotNil(t, body.Trimmed)
	require.Equal(t, uint64(12), *body.Trimmed)
}

type pushAnswer struct {
	Results []queue.PushResult `json:"results"`
}

func TestPushItemsForwards(t *testing.T) {
	e := startCoord(t)
	const path = "/api/envs/cinelabs/dev/queues/inbox/items"
	w := e.do("POST", path, `{"items":[{"key":"a","data":{"n":1}},{"data":{"n":2}},{"key":"dup","data":{}},{"data":[]}]}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	ans := decodeBody[pushAnswer](t, w)
	require.Equal(t, []queue.PushResult{
		{ID: "id-0", Result: "created", State: queue.StateWaiting},
		{ID: "id-1", Result: "created", State: queue.StateWaiting},
		{ID: "id-2", Result: "exists", State: queue.StateWaiting},
		{ID: "id-3", Result: "error", Error: "params must be an object"},
	}, ans.Results)
	require.Equal(t, "Bearer console-token-1", e.fake.lastToken())
	e.fake.mu.Lock()
	require.Len(t, e.fake.pushes, 1)
	require.Equal(t, `{"key":"a","params":{"n":1}}`+"\n"+`{"params":{"n":2}}`+"\n"+`{"key":"dup","params":{}}`+"\n"+`{"params":[]}`+"\n",
		string(e.fake.pushes[0]))
	e.fake.mu.Unlock()

	// Bounds and shape.
	many := `{"items":[` + strings.TrimSuffix(strings.Repeat(`{"data":{}},`, maxPushItems+1), ",") + `]}`
	huge := `{"items":[{"data":{"s":"` + strings.Repeat("x", 1<<20) + `"}}]}`
	for _, c := range []struct {
		what, path, body string
		code             int
	}{
		{"too many items", path, many, http.StatusBadRequest},
		{"over 1 MiB", path, huge, http.StatusRequestEntityTooLarge},
		{"no items", path, `{"items":[]}`, http.StatusBadRequest},
		{"no data", path, `{"items":[{"key":"a"}]}`, http.StatusBadRequest},
		{"an unknown field", path, `{"items":[{"data":{},"x":1}]}`, http.StatusBadRequest},
		{"no such queue", "/api/envs/cinelabs/dev/queues/other/items", `{"items":[{"data":{}}]}`, http.StatusNotFound},
		{"an environment that is not ready", "/api/envs/cinelabs/prod/queues/inbox/items", `{"items":[{"data":{}}]}`, http.StatusNotFound},
	} {
		w := e.do("POST", c.path, c.body)
		require.Equal(t, c.code, w.Code, "%s: %s", c.what, w.Body.String())
		require.NotEmpty(t, errorOf(t, w), c.what)
	}
	e.fake.mu.Lock()
	require.Len(t, e.fake.pushes, 1, "nothing refused reached the queue")
	e.fake.pushCode = http.StatusServiceUnavailable
	e.fake.mu.Unlock()
	w = e.do("POST", path, `{"items":[{"data":{}}]}`)
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
	require.Equal(t, "2", w.Header().Get("Retry-After"))

	// A refusal names the console's own RoleBinding.
	e.fake.mu.Lock()
	e.fake.pushCode = http.StatusForbidden
	e.fake.mu.Unlock()
	w = e.do("POST", path, `{"items":[{"data":{}}]}`)
	require.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), names.ConsoleBinding(names.QueuePusherRole))
}

// A read API's 403 names the console's own RoleBinding.
func TestReadErrorForbiddenNamesBinding(t *testing.T) {
	ce := readError(&http.Response{StatusCode: http.StatusForbidden, Status: "403 Forbidden", Header: http.Header{}}, []byte("no"))
	require.Equal(t, http.StatusForbidden, ce.code)
	require.Contains(t, ce.msg, names.ConsoleBinding(names.StreamReaderRole))
}

func TestCoordinatorTokenRotation(t *testing.T) {
	e := startCoord(t)
	e.fake.set(lines(1), 0)
	require.Equal(t, http.StatusOK, e.do("GET", streamPath, "").Code)
	require.Equal(t, "Bearer console-token-1", e.fake.lastToken())
	// The kubelet replaces the projected token: the next request sends it.
	require.NoError(t, os.WriteFile(e.tokenFile, []byte("console-token-2"), 0o600))
	require.Equal(t, http.StatusOK, e.do("GET", streamPath, "").Code)
	require.Equal(t, "Bearer console-token-2", e.fake.lastToken())
	require.Equal(t, http.StatusOK, e.do("POST", "/api/envs/cinelabs/dev/queues/inbox/items", `{"items":[{"data":{}}]}`).Code)
	require.Equal(t, "Bearer console-token-2", e.fake.lastToken())

	// A missing token file fails the request, not the console.
	require.NoError(t, os.Remove(e.tokenFile))
	w := e.do("GET", streamPath, "")
	require.Equal(t, http.StatusBadGateway, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "token")
}

func TestStreamDownload(t *testing.T) {
	e := startCoord(t)
	big := bytes.Repeat([]byte("0123456789abcde\n"), 200_000) // 3.2 MB: four ranges
	e.fake.set(big, 0)
	w := e.do("GET", downloadPath, "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, big, w.Body.Bytes())
	require.Equal(t, "application/x-ndjson", w.Header().Get("Content-Type"))
	require.Equal(t, `attachment; filename=etl-1-read-out.ndjson`, w.Header().Get("Content-Disposition"))
	require.Empty(t, w.Header().Get("Content-Length"))

	// Trimmed start: from the trim point.
	e.fake.set(lines(5), 12)
	require.Equal(t, "rec-2\nrec-3\nrec-4\n", e.do("GET", downloadPath, "").Body.String())

	// Kept head, then the rest; the gap is not marked.
	e.fake.setHead(lines(5), 6, 18)
	require.Equal(t, "rec-0\nrec-3\nrec-4\n", e.do("GET", downloadPath, "").Body.String())

	// Empty stream: an empty file.
	e.fake.set(nil, 0)
	w = e.do("GET", downloadPath, "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Empty(t, w.Body.Bytes())

	// Unknown port: an error, not an empty file.
	require.Equal(t, http.StatusNotFound, e.do("GET", "/api/envs/cinelabs/dev/runs/etl-1/streams/read/nope/download", "").Code)
}

// Clients that ask for a download and stop reading are cut once a write
// makes no progress within the write deadline: they do not hold the
// download slots for good.
func TestStreamDownloadCutsStalledClient(t *testing.T) {
	e := startCoordConfig(t, func(c *Config) { c.downloadWriteTimeout = time.Second })
	e.fake.set(bytes.Repeat([]byte("0123456789abcde\n"), 2<<20), 0) // 32 MiB: more than the sockets buffer
	srv := httptest.NewServer(e.h)
	t.Cleanup(srv.Close)
	for range maxDownloads {
		conn, err := net.Dial("tcp", srv.Listener.Addr().String())
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		_, err = fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: 127.0.0.1:8081\r\nAuthorization: Bearer %s\r\n\r\n", downloadPath, testToken)
		require.NoError(t, err)
		// The answer has begun (its slot is held); then nothing more is read.
		status, err := bufio.NewReaderSize(conn, 16).ReadString('\n')
		require.NoError(t, err)
		require.Contains(t, status, "200")
	}
	require.Equal(t, http.StatusTooManyRequests, e.do("GET", downloadPath, "").Code)
	// The slots are given back when the stalled writes are cut. Asked in
	// this goroutine, not by require.Eventually: a download still running
	// after the test would read from a closed coordinator.
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if e.do("GET", downloadPath, "").Code == http.StatusOK {
			break
		}
		require.True(t, time.Now().Before(deadline), "the stalled downloads were never cut")
	}
}

// A kept head that ends on a range boundary: the read at its end is 410,
// not a short answer, and the download goes on from the trim point.
func TestStreamDownloadKeptHeadOnRangeBoundary(t *testing.T) {
	e := startCoord(t)
	for _, head := range []uint64{downloadRangeBytes, 2 * downloadRangeBytes} {
		data := bytes.Repeat([]byte("0123456789abcde\n"), int(head)/16+100_000)
		trimmed := head + 16*5_000
		e.fake.setHead(data, head, trimmed)
		w := e.do("GET", downloadPath, "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		want := append(append([]byte{}, data[:head]...), data[trimmed:]...)
		require.Equal(t, len(want), w.Body.Len(), "head %d", head)
		require.Equal(t, want, w.Body.Bytes(), "head %d", head)
	}
}

// A trim that overtakes the download, no kept head involved, breaks it.
func TestStreamDownloadAbortsOnTrimOvertaking(t *testing.T) {
	e := startCoord(t)
	big := bytes.Repeat([]byte("0123456789abcde\n"), 250_000) // 4 MB: four ranges
	e.fake.set(big, 0)
	e.fake.mu.Lock()
	e.fake.onRead = func(n int) {
		if n == 2 { // the second range: trimmed past it since the first
			e.fake.trimmed = 3 << 20
		}
	}
	e.fake.mu.Unlock()
	ts := httptest.NewServer(e.h)
	t.Cleanup(ts.Close)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+downloadPath, nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := ts.Client().Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Equal(t, big[:downloadRangeBytes], body, "the first range went out")
}

// More than maxDownloads at once: 429 until one ends.
func TestStreamDownloadLimit(t *testing.T) {
	e := startCoord(t)
	e.fake.set(lines(5), 0)
	gate := make(chan struct{})
	e.fake.mu.Lock()
	e.fake.gate, e.fake.entered = gate, make(chan struct{}, maxDownloads)
	e.fake.mu.Unlock()
	// maxDownloads downloads hold the limiter's slots, each waiting in its
	// first read.
	done := make(chan *httptest.ResponseRecorder, maxDownloads)
	for range maxDownloads {
		go func() { done <- e.do("GET", downloadPath, "") }()
	}
	for range maxDownloads {
		select {
		case <-e.fake.entered:
		case <-time.After(30 * time.Second):
			t.Fatal("the downloads did not reach the coordinator")
		}
	}
	w := e.do("GET", downloadPath, "")
	require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
	require.Equal(t, "5", w.Header().Get("Retry-After"))
	require.Equal(t, "too many downloads at once; try again shortly", errorOf(t, w))

	// One ends: its slot is free again.
	gate <- struct{}{}
	w = <-done
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, lines(5), w.Body.Bytes())
	e.fake.mu.Lock()
	e.fake.gate = nil
	e.fake.mu.Unlock()
	w = e.do("GET", downloadPath, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, lines(5), w.Body.Bytes())

	close(gate)
	require.Equal(t, http.StatusOK, (<-done).Code)
}

// A failure after the first byte went out breaks the download: the
// browser never sees a short file as a complete one.
func TestStreamDownloadAbortsOnFailure(t *testing.T) {
	e := startCoord(t)
	big := bytes.Repeat([]byte("0123456789abcde\n"), 100_000) // 1.6 MB: two ranges
	e.fake.set(big, 0)
	e.fake.mu.Lock()
	e.fake.failAfter = 1
	e.fake.mu.Unlock()
	ts := httptest.NewServer(e.h)
	t.Cleanup(ts.Close)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+downloadPath, nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := ts.Client().Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Equal(t, big[:downloadRangeBytes], body, "the first range went out")
}

// Without a coordinator configured, the routes say so.
func TestCoordinatorRoutesWithoutCoordinator(t *testing.T) {
	e := start(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	w := e.do("GET", streamPath, "")
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
	w = e.do("GET", bytesPath, "")
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
	w = e.do("GET", downloadPath, "")
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
	w = e.do("POST", "/api/envs/cinelabs/dev/queues/inbox/items", `{"items":[{"data":{}}]}`)
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
}

// The coordinator's certificate must chain to the CA file: a server whose
// certificate the file does not hold is refused.
func TestCoordinatorTLSVerified(t *testing.T) {
	t.Parallel()
	other := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(other.Close)
	dir := t.TempDir()
	fake := newFakeCoordinator(t)
	caFile := filepath.Join(dir, "ca.crt")
	require.NoError(t, os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: fake.srv.Certificate().Raw}), 0o600))
	tokenFile := filepath.Join(dir, "t")
	require.NoError(t, os.WriteFile(tokenFile, []byte("x"), 0o600))
	// No CA file yet: each request fails, naming it.
	c, err := NewCoordinator(other.URL, tokenFile, filepath.Join(dir, "missing.crt"))
	require.NoError(t, err)
	_, err = c.streams(t.Context(), "cinelabs-dev", "etl-1")
	require.Error(t, err)
	require.Contains(t, err.Error(), "missing.crt")
	// The system's roots do not hold httptest's CA: refused.
	c, err = NewCoordinator(fake.srv.URL, tokenFile, "")
	require.NoError(t, err)
	_, err = c.streams(t.Context(), "cinelabs-dev", "etl-1")
	require.Error(t, err)
	require.Contains(t, err.Error(), "certificate")
	// The file holds it: accepted.
	c, err = NewCoordinator(fake.srv.URL, tokenFile, caFile)
	require.NoError(t, err)
	_, err = c.streams(t.Context(), "cinelabs-dev", "etl-1")
	require.NoError(t, err)

	_, err = NewCoordinator("ftp://x", tokenFile, caFile)
	require.Error(t, err)
}

// TestErrorFieldIsCapped: the "error" field of a coordinator's error body
// is shown cut at maxErrorBytes, as the body itself.
func TestErrorFieldIsCapped(t *testing.T) {
	body, err := json.Marshal(map[string]string{"error": strings.Repeat("e", 3000)})
	require.NoError(t, err)
	require.Len(t, errorField(body, "msg"), maxErrorBytes)
	require.Equal(t, "short", errorField([]byte(`{"error":"short"}`), "msg"))
	require.Equal(t, "msg", errorField([]byte(`not json`), "msg"))
}
