package bucket

import (
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	neturl "net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/option"

	"runnel.stream/runnel/rills/internal/gcsfake"
	"runnel.stream/runnel/rills/internal/gcsx"
	"runnel.stream/runnel/rills/internal/s3fake"
)

func open(t *testing.T, url string) Store {
	t.Helper()
	u, err := Parse(url)
	if err != nil {
		t.Fatal(err)
	}
	s, err := Open(t.Context(), u, "eu-west-1", "runnel-test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// fakes starts both stand-ins with objects in the bucket b. s3fake hides
// the machine's AWS configuration, and with an emulator the GCS client looks
// for no credentials.
func fakes(t *testing.T, objects map[string]string) (*gcsfake.Server, *s3fake.Fake) {
	t.Helper()
	in := map[string]string{"b/": ""}
	for k, v := range objects {
		in["b/"+k] = v
	}
	s := s3fake.New(t, in)
	s.MinPart = 1
	if len(objects) > 0 {
		delete(in, "b/")
	}
	shield(t)
	return gcsfake.New(t, in), s
}

// shield keeps the clients from this machine's credentials.
func shield(t *testing.T) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Cleanup(gcsx.AllowTestEmulator()) // a metadata server is named: the emulator holds all the same
	t.Setenv("GCE_METADATA_HOST", "127.0.0.1:1")
	for _, k := range []string{"AWS_SHARED_CREDENTIALS_FILE", "AWS_CONFIG_FILE"} {
		p := filepath.Join(home, k)
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(k, p)
	}
}

// each runs f against both clouds.
func each(t *testing.T, objects map[string]string, f func(t *testing.T, s Store, get func(key string) (string, bool))) {
	t.Run("gs", func(t *testing.T) {
		g, _ := fakes(t, objects)
		f(t, open(t, "gs://b/"), func(key string) (string, bool) {
			o := g.Get("b", key)
			if o == nil {
				return "", false
			}
			return string(o.Data), true
		})
	})
	t.Run("s3", func(t *testing.T) {
		_, s := fakes(t, objects)
		f(t, open(t, "s3://b/"), func(key string) (string, bool) {
			body, _, ok := s.Object("b", key)
			return body, ok
		})
		if n := s.Uploads(); n != 0 {
			t.Errorf("%d uploads left open", n)
		}
	})
}

func smallParts(t *testing.T) {
	before := partSize
	partSize = 256 << 10
	t.Cleanup(func() { partSize = before })
}

func stallAfter(t *testing.T, d time.Duration) {
	before := stall
	stall = d
	t.Cleanup(func() { stall = before })
}

func file(t *testing.T) *os.File {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "f"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	return f
}

func content(t *testing.T, f *os.File) string {
	t.Helper()
	b, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func fine() error { return nil }

// text is n bytes that differ from part to part.
func text(n int) string {
	var b strings.Builder
	for i := 0; b.Len() < n; i++ {
		b.WriteString(string(rune('a'+i%26)) + "0123456789"[:i%10])
	}
	return b.String()[:n]
}

var sizes = []int{0, 5, 256 << 10, 256<<10 + 1, 512 << 10, 700 << 10}

// Nothing is written when the check fails or the content ends early, and an
// object that was there stays.
func TestPutCheck(t *testing.T) {
	smallParts(t)
	each(t, map[string]string{"k": "old"}, func(t *testing.T, s Store, get func(string) (string, bool)) {
		for _, n := range sizes[1:] {
			r := strings.NewReader(strings.Repeat("x", n))
			calls := 0
			err := s.Put(context.Background(), "k", r, int64(n), func() error { calls++; return ErrChanged })
			if !errors.Is(err, ErrChanged) || calls != 1 {
				t.Errorf("%d: %v after %d checks", n, err, calls)
			}
			err = s.Put(context.Background(), "k", r, int64(n)+1, func() error { return nil })
			if !errors.Is(err, ErrChanged) {
				t.Errorf("%d, short: %v", n, err)
			}
			if got, _ := get("k"); got != "old" {
				t.Errorf("%d: the object is now %d bytes", n, len(got))
			}
		}
	})
}

// The check sees the content read to its end.
func TestPutChecksLast(t *testing.T) {
	smallParts(t)
	each(t, nil, func(t *testing.T, s Store, get func(string) (string, bool)) {
		for _, n := range sizes {
			r := &counting{r: strings.NewReader(text(n))}
			err := s.Put(t.Context(), "k", r, int64(n), func() error {
				if r.end != int64(n) {
					t.Errorf("%d: checked after %d bytes", n, r.end)
				}
				if _, ok := get("k"); ok {
					t.Errorf("%d: checked after the object was made", n)
				}
				return nil
			})
			if err != nil {
				t.Error(err)
			}
			if err := s.Delete(t.Context(), "k"); err != nil {
				t.Error(err)
			}
		}
	})
}

type counting struct {
	r   io.ReaderAt
	end int64
}

func (c *counting) ReadAt(p []byte, off int64) (int, error) {
	n, err := c.r.ReadAt(p, off)
	c.end = max(c.end, off+int64(n))
	return n, err
}

// A Put that is cancelled, at any point, returns soon, and leaves neither an
// object nor an open upload.
func TestPutCancelled(t *testing.T) {
	smallParts(t)
	each(t, map[string]string{"k": "old"}, func(t *testing.T, s Store, get func(string) (string, bool)) {
		for _, n := range sizes {
			ctx, cancel := context.WithCancel(t.Context())
			start := time.Now()
			err := s.Put(ctx, "k", strings.NewReader(text(n)), int64(n), func() error { cancel(); return nil })
			if !errors.Is(err, context.Canceled) || time.Since(start) > 2*time.Second {
				t.Errorf("%d: %v after %v", n, err, time.Since(start))
			}
			if got, _ := get("k"); got != "old" {
				t.Errorf("%d: the object is now %d bytes", n, len(got))
			}
		}
		for _, part := range []int64{0, 256 << 10, 512 << 10} {
			ctx, cancel := context.WithCancel(t.Context())
			err := s.Put(ctx, "k", cancelling{strings.NewReader(text(700 << 10)), part, cancel}, 700<<10, fine)
			if !errors.Is(err, context.Canceled) {
				t.Errorf("at %d: %v", part, err)
			}
			if got, _ := get("k"); got != "old" {
				t.Errorf("at %d: the object is now %d bytes", part, len(got))
			}
		}
	})
}

// cancelling cancels when it is read from at.
type cancelling struct {
	r      io.ReaderAt
	at     int64
	cancel func()
}

func (c cancelling) ReadAt(p []byte, off int64) (int, error) {
	if off >= c.at {
		c.cancel()
	}
	return c.r.ReadAt(p, off)
}

func TestPartFor(t *testing.T) {
	for _, size := range []int64{1, partSize * 10000, partSize*10000 + 1, 5 << 40} {
		p := partFor(size)
		if p < partSize || (size+p-1)/p > 10000 {
			t.Errorf("%d bytes: parts of %d", size, p)
		}
	}
}

func TestPutGet(t *testing.T) {
	smallParts(t)
	const key = "a b/é+%2F"
	each(t, nil, func(t *testing.T, s Store, get func(string) (string, bool)) {
		f := file(t)
		for _, n := range sizes {
			want := text(n)
			if err := s.Put(t.Context(), key, strings.NewReader(want), int64(n), fine); err != nil {
				t.Fatalf("%d: %v", n, err)
			}
			if got, ok := get(key); !ok || got != want {
				t.Errorf("%d: the bucket holds %d other bytes", n, len(got))
			}
			if err := s.Get(t.Context(), key, f); err != nil {
				t.Fatalf("%d: %v", n, err)
			}
			if got := content(t, f); got != want {
				t.Errorf("%d: got %d other bytes", n, len(got))
			}
		}
		// f holds the object and nothing of what it held before.
		if err := s.Put(t.Context(), key, strings.NewReader("ab"), 2, fine); err != nil {
			t.Fatal(err)
		}
		if err := s.Get(t.Context(), key, f); err != nil || content(t, f) != "ab" {
			t.Errorf("a shorter one: %v, %d bytes", err, len(content(t, f)))
		}
	})
}

func TestListDelete(t *testing.T) {
	each(t, map[string]string{"p/a": "1", "p/b/c": "22", "p/d": "", "q": "4"}, func(t *testing.T, s Store, get func(string) (string, bool)) {
		got, err := s.List(t.Context(), "p/")
		at := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC) // the fakes'
		if want := []Object{{"p/a", 1, at}, {"p/b/c", 2, at}, {"p/d", 0, at}}; err != nil || !slices.Equal(got, want) {
			t.Errorf("%v, %v", got, err)
		}
		for range 2 {
			if err := s.Delete(t.Context(), "p/a"); err != nil {
				t.Error(err)
			}
		}
		if _, ok := get("p/a"); ok {
			t.Error("still there")
		}
		if _, ok := get("p/d"); !ok {
			t.Error("another one is gone")
		}
	})
}

func TestParse(t *testing.T) {
	for in, want := range map[string]URL{
		"gs://b/ckpt/run 1/": {"gs", "b", "ckpt/run 1/"},
		"s3://b/":            {"s3", "b", ""},
		"s3://b/code.zip":    {"s3", "b", "code.zip"},
	} {
		if got, err := Parse(in); err != nil || got != want {
			t.Errorf("%s: %+v, %v", in, got, err)
		}
	}
	for _, in := range []string{"", "b/k", "http://b/k", "gs://b", "gs:///k", "gs://b//", "gs://b//k", "gs://b/a//", "gs://b/../k",
		"gs://b/k/..", "s3://b/a/./k", "s3://b--x-s3/k", "s3://b--xa-s3/k", "gs://b/\xff"} {
		if got, err := Parse(in); err == nil {
			t.Errorf("%q: %+v", in, got)
		}
	}
	if got := (URL{"gs", "b", "p/"}).Log("p/a\nb"); got != `"gs://b/p/a\nb"` {
		t.Error(got)
	}
	if got := (URL{"s3", "b", "p/"}).Log("p/a"); got != "s3://b/p/a" {
		t.Error(got)
	}
}

// Without a credential of the node's nothing leaves the process: neither
// client asks the machine's metadata server.
func TestNoMachineIdentity(t *testing.T) {
	fakes(t, nil)
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	for _, k := range []string{"GCE_METADATA_HOST", "GOOGLE_APPLICATION_CREDENTIALS", "STORAGE_EMULATOR_HOST",
		"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_EC2_METADATA_DISABLED"} {
		t.Setenv(k, "")
	}
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	t.Setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT", srv.URL)
	// A GCS client that is made here would ask the real metadata server.
	made := newClient
	defer func() { newClient = made }()
	newClient = func(context.Context, string, ...option.ClientOption) (*storage.Client, error) {
		t.Error("a GCS client is made: it looks for the machine's metadata server")
		return nil, errors.New("not in a test")
	}
	for in, want := range map[string]string{
		"gs://b/": "gs://b/: no Google credentials: give the node a gcp credential",
		"s3://b/": "s3://b/: no AWS credentials: give the node an aws credential",
	} {
		u, err := Parse(in)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := Open(t.Context(), u, "eu-west-1", "runnel-test"); err == nil || err.Error() != want {
			t.Errorf("%s: %v", in, err)
		}
	}
	if n := requests.Load(); n != 0 {
		t.Errorf("%d requests left", n)
	}
}

func TestRetries(t *testing.T) {
	const secret = "ya29.token"
	g, a := fakes(t, map[string]string{"k": "content"})
	for url, c := range map[string]struct {
		cut           func(times int)
		reads, writes func() int
		refuse        func()
	}{
		"gs://b/": {func(n int) { g.CutBody(3, n) }, func() int { return g.Requests("read") }, func() int { return g.Requests("write") },
			func() { g.Fail("write", 403, secret) }},
		"s3://b/": {func(n int) { a.CutBody("b", "k", 3, n) }, func() int { return a.Requests("GetObject") }, func() int { return a.Requests("PutObject") },
			func() { a.Deny("PutObject") }},
	} {
		s, f := open(t, url), file(t)
		c.cut(1)
		if err := s.Get(t.Context(), "k", f); err != nil || content(t, f) != "content" || c.reads() != 2 {
			t.Errorf("%s cut once: %v, %q after %d requests", url, err, content(t, f), c.reads())
		}
		c.cut(100)
		if err := s.Get(t.Context(), "k", f); err == nil || !strings.HasPrefix(err.Error(), url+"k: ") || c.reads() != 2+3 {
			t.Errorf("%s cut always: %v after %d requests", url, err, c.reads()-2)
		}
		c.refuse()
		err := s.Put(t.Context(), "k", strings.NewReader("new"), 3, fine)
		if err == nil || !strings.HasPrefix(err.Error(), url+"k: ") || c.writes() != 1 ||
			strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), s3fake.RequestID) {
			t.Errorf("%s refused: %v after %d requests", url, err, c.writes())
		}
	}
}

// A passing failure is made good, in one request and in several.
func TestPutRetries(t *testing.T) {
	smallParts(t)
	for name, start := range map[string]func(testing.TB, map[string]string) *gcsfake.Server{"http": gcsfake.New, "http2": gcsfake.NewHTTP2} {
		t.Run(name, func(t *testing.T) {
			for _, n := range sizes {
				g := start(t, map[string]string{"b/k": "old"})
				shield(t)
				s := open(t, "gs://b/")
				want := text(n)
				g.Drop("write", 1)
				if err := s.Put(t.Context(), "k", strings.NewReader(want), int64(n), fine); err != nil || string(g.Get("b", "k").Data) != want {
					t.Errorf("%d, dropped: %v, %d bytes", n, err, len(g.Get("b", "k").Data))
				}
				g.FailTimes("write", 503, "", 2)
				if err := s.Put(t.Context(), "k", strings.NewReader(want), int64(n), fine); err != nil || string(g.Get("b", "k").Data) != want {
					t.Errorf("%d, 503: %v, %d bytes", n, err, len(g.Get("b", "k").Data))
				}
			}
		})
	}
	t.Run("s3", func(t *testing.T) {
		_, a := fakes(t, map[string]string{"k": "old"})
		s := open(t, "s3://b/")
		a.DropAnswer("PutObject", 1)
		a.DropAnswer("UploadPart", 1)
		for _, n := range sizes {
			if err := s.Put(t.Context(), "k", strings.NewReader(text(n)), int64(n), fine); err != nil {
				t.Errorf("%d: %v", n, err)
			}
			if got, _, _ := a.Object("b", "k"); got != text(n) {
				t.Errorf("%d: %d other bytes", n, len(got))
			}
		}
		a.FailPart(2)
		if err := s.Put(t.Context(), "k", strings.NewReader(text(700<<10)), 700<<10, fine); err == nil || a.Uploads() != 0 {
			t.Errorf("a part that fails: %v, %d uploads left", err, a.Uploads())
		}
		if got, _, _ := a.Object("b", "k"); got != text(700<<10) {
			t.Errorf("the object is now %d bytes", len(got))
		}
	})
}

// A connection that is dead ends in an error, and soon.
func TestStall(t *testing.T) {
	smallParts(t)
	stallAfter(t, 50*time.Millisecond)
	g, a := fakes(t, map[string]string{"k": "content"})
	for _, op := range []string{"read", "write", "list", "delete"} {
		g.Delay(op, 10*time.Second)
	}
	for _, op := range []string{"GetObject", "PutObject", "ListObjectsV2", "DeleteObject", "CreateMultipartUpload"} {
		a.Delay(op, 10*time.Second)
	}
	for _, url := range []string{"gs://b/", "s3://b/"} {
		s := open(t, url)
		for name, f := range map[string]func() error{
			"get":    func() error { return s.Get(t.Context(), "k", file(t)) },
			"list":   func() error { _, err := s.List(t.Context(), ""); return err },
			"delete": func() error { return s.Delete(t.Context(), "k") },
			"put":    func() error { return s.Put(t.Context(), "k", strings.NewReader("x"), 1, fine) },
			"upload": func() error { return s.Put(t.Context(), "k", strings.NewReader(text(700<<10)), 700<<10, fine) },
		} {
			start := time.Now()
			if err := f(); err == nil || !strings.Contains(err.Error(), "no byte") || !strings.HasPrefix(err.Error(), url) {
				t.Errorf("%s %s: %v", url, name, err)
			}
			if d := time.Since(start); d > 5*time.Second {
				t.Errorf("%s %s took %v", url, name, d)
			}
		}
	}
}

// So does an upload whose chunks get no answer.
func TestChunkStalls(t *testing.T) {
	smallParts(t)
	stallAfter(t, 100*time.Millisecond)
	fakes(t, nil)
	var starts, chunks atomic.Int32
	done := make(chan struct{})
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		if r.URL.Query().Get("upload_id") == "" {
			starts.Add(1)
			w.Header().Set("Location", srv.URL+r.URL.Path+"?uploadType=resumable&upload_id=1")
			return
		}
		chunks.Add(1)
		select {
		case <-r.Context().Done():
		case <-done:
		}
	}))
	defer srv.Close()
	defer close(done)
	t.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(srv.URL, "http://"))
	start := time.Now()
	err := open(t, "gs://b/").Put(t.Context(), "k", strings.NewReader(text(700<<10)), 700<<10, fine)
	if err == nil || err.Error() != "gs://b/k: no byte sent or received for 100ms" || time.Since(start) > 5*time.Second {
		t.Errorf("%v after %v", err, time.Since(start))
	}
	if starts.Load() != 1 || chunks.Load() < 1 {
		t.Errorf("%d uploads, %d chunks sent", starts.Load(), chunks.Load())
	}
}

// Over TLS the SDK sends its checksums after the content.
func TestPutTLS(t *testing.T) {
	smallParts(t)
	a := s3fake.NewTLS(t, map[string]string{"b/": ""})
	shield(t)
	a.MinPart = 1
	s := open(t, "s3://b/")
	for _, n := range sizes {
		if err := s.Put(t.Context(), "k", strings.NewReader(text(n)), int64(n), fine); err != nil {
			t.Fatal(err)
		}
		if got, _, _ := a.Object("b", "k"); got != text(n) {
			t.Errorf("%d: %d other bytes", n, len(got))
		}
	}
	if a.TrailerBodies() == 0 {
		t.Error("no body came with a trailer: the test shows nothing")
	}
}

// A failure of the file here is told as such, and is not tried again.
func TestGetLocalFailure(t *testing.T) {
	each(t, map[string]string{"k": "content"}, func(t *testing.T, s Store, _ func(string) (string, bool)) {
		f := file(t)
		f.Close()
		if err := s.Get(t.Context(), "k", f); !errors.Is(err, os.ErrClosed) || !strings.Contains(err.Error(), "://b/k: ") {
			t.Errorf("%v", err)
		}
	})
}

// A slow transfer that goes on is not a dead one.
func TestSlowIsNotStalled(t *testing.T) {
	stallAfter(t, 300*time.Millisecond)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "10")
		for range 10 {
			io.WriteString(w, "x")
			http.NewResponseController(w).Flush()
			time.Sleep(100 * time.Millisecond)
		}
	}))
	defer srv.Close()
	fakes(t, nil)
	t.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(srv.URL, "http://"))
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	for _, url := range []string{"gs://b/", "s3://b/"} {
		f := file(t)
		if err := open(t, url).Get(t.Context(), "k", f); err != nil || content(t, f) != strings.Repeat("x", 10) {
			t.Errorf("%s: %v, %q", url, err, content(t, f))
		}
	}
}

// Both clouds are told who asks.
func TestAgent(t *testing.T) {
	var agent atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		agent.Store(r.UserAgent())
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	fakes(t, nil)
	t.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(srv.URL, "http://"))
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	for _, url := range []string{"gs://b/", "s3://b/"} {
		_ = open(t, url).Delete(t.Context(), "k")
		if ua, _ := agent.Swap("").(string); !strings.Contains(ua, "runnel-test") {
			t.Errorf("%s: User-Agent %q", url, ua)
		}
	}
}

// A change of its storage class does not make an old object the newest.
func TestListTime(t *testing.T) {
	g, _ := fakes(t, map[string]string{"k": "x"})
	made := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	g.SetCreated("b", "k", made)
	g.SetUpdated("b", "k", made.Add(time.Hour))
	got, err := open(t, "gs://b/").List(t.Context(), "")
	if err != nil || len(got) != 1 || !got[0].Updated.Equal(made) {
		t.Errorf("%v, %v", got, err)
	}
}

// The path of the local file may break a log line.
func TestLocalPathNotTold(t *testing.T) {
	each(t, map[string]string{"k": "content"}, func(t *testing.T, s Store, _ func(string) (string, bool)) {
		f, err := os.Create(filepath.Join(t.TempDir(), "two\nlines"))
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
		for what, err := range map[string]error{
			"get": s.Get(t.Context(), "k", f),
			"put": s.Put(t.Context(), "k", f, 3, fine),
		} {
			if !errors.Is(err, os.ErrClosed) || strings.Contains(err.Error(), "two") || strings.Contains(err.Error(), "\n") {
				t.Errorf("%s: %q", what, err)
			}
		}
	})
}

func TestGetNotExist(t *testing.T) {
	each(t, map[string]string{"k": "x"}, func(t *testing.T, s Store, _ func(string) (string, bool)) {
		if err := s.Get(t.Context(), "none", file(t)); !errors.Is(err, ErrNotExist) || !strings.Contains(err.Error(), "://b/none: ") {
			t.Errorf("%v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := s.Get(ctx, "none", file(t)); errors.Is(err, ErrNotExist) {
			t.Errorf("stopped: %v", err)
		}
	})
	for _, url := range []string{"gs://b/", "s3://b/"} {
		g, a := fakes(t, map[string]string{"k": "x"})
		g.Fail("read", 403, "")
		a.Deny("GetObject")
		if err := open(t, url).Get(t.Context(), "k", file(t)); err == nil || errors.Is(err, ErrNotExist) {
			t.Errorf("%s refused: %v", url, err)
		}
	}
}

// On GCS the version this Store read or wrote is the one it deletes.
func TestDeleteReplaced(t *testing.T) {
	smallParts(t)
	g, _ := fakes(t, map[string]string{"k": "x"})
	s := open(t, "gs://b/")
	do := map[string]func() error{
		"read":    func() error { return s.Get(t.Context(), "k", file(t)) },
		"wrote":   func() error { return s.Put(t.Context(), "k", strings.NewReader("y"), 1, fine) },
		"written": func() error { return s.Put(t.Context(), "k", strings.NewReader(text(700<<10)), 700<<10, fine) },
	}
	for name, f := range do {
		g.Put("b", "k", []byte("x"), "")
		if err := f(); err != nil {
			t.Fatal(err)
		}
		g.Put("b", "k", []byte("another's"), "")
		if err := s.Delete(t.Context(), "k"); !errors.Is(err, ErrReplaced) || g.Get("b", "k") == nil {
			t.Errorf("%s: %v", name, err)
		}
		if err := f(); err != nil {
			t.Fatal(err)
		}
		if err := s.Delete(t.Context(), "k"); err != nil || g.Get("b", "k") != nil {
			t.Errorf("%s, not replaced: %v", name, err)
		}
	}
	// It is gone, so whatever is there next has no version to match.
	g.Put("b", "k", []byte("x"), "")
	if err := s.Delete(t.Context(), "k"); err != nil || g.Get("b", "k") != nil {
		t.Errorf("%v", err)
	}
}

// GCS is told the checksum of an object sent at once, and refuses another.
func TestSendsCRC32C(t *testing.T) {
	fakes(t, nil)
	var sent atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		sent.Store(string(b))
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	t.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(srv.URL, "http://"))
	_ = open(t, "gs://b/").Put(t.Context(), "k", strings.NewReader("123456789"), 9, fine)
	if got, _ := sent.Load().(string); !strings.Contains(got, `"crc32c":"4waSgw=="`) { // 0xe3069283
		t.Errorf("sent %q", got)
	}
}

// An object that says it is gzip comes as it is stored.
func TestGetGzip(t *testing.T) {
	fakes(t, nil)
	var packed strings.Builder
	z := gzip.NewWriter(&packed)
	io.WriteString(z, "content")
	z.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("X-Goog-Stored-Content-Encoding", "gzip")
		io.WriteString(w, packed.String())
	}))
	defer srv.Close()
	t.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(srv.URL, "http://"))
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	for _, url := range []string{"gs://b/", "s3://b/"} {
		f := file(t)
		if err := open(t, url).Get(t.Context(), "k", f); err != nil || content(t, f) != packed.String() {
			t.Errorf("%s: %v, %q", url, err, content(t, f))
		}
	}
}

// proxied puts a proxy before s3fake, which gives see every request and its
// body; what see answers with true goes no further.
func proxied(t *testing.T, see func(w http.ResponseWriter, r *http.Request, body string) bool) {
	to, err := neturl.Parse(os.Getenv("AWS_ENDPOINT_URL_S3"))
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(to)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil || see(w, r, string(b)) {
			return
		}
		r.Body = io.NopCloser(strings.NewReader(string(b)))
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
}

// S3 is asked to check each part, and told all checksums at the end.
func TestPartChecksums(t *testing.T) {
	smallParts(t)
	_, a := fakes(t, nil)
	var algorithm, complete atomic.Value
	proxied(t, func(_ http.ResponseWriter, r *http.Request, body string) bool {
		q := r.URL.Query()
		if q.Has("uploads") {
			algorithm.Store(r.Header.Get("X-Amz-Checksum-Algorithm"))
		} else if r.Method == http.MethodPost {
			complete.Store(body)
		}
		return false
	})
	if err := open(t, "s3://b/").Put(t.Context(), "k", strings.NewReader(text(700<<10)), 700<<10, fine); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := a.Object("b", "k"); got != text(700<<10) || algorithm.Load() != "CRC32" ||
		strings.Count(complete.Load().(string), "<ChecksumCRC32>") != 3 {
		t.Errorf("%d bytes, algorithm %v, completed with %v", len(got), algorithm.Load(), complete.Load())
	}
}

// buffers notes the memory each read goes to.
type buffers struct {
	r    io.ReaderAt
	seen []*byte
}

func (b *buffers) ReadAt(p []byte, off int64) (int, error) {
	b.seen = append(b.seen, &p[0])
	return b.r.ReadAt(p, off)
}

// The transport may still read the content of an attempt that was cut off,
// so the next part gets memory of its own.
func TestFreshBufferAfterRetry(t *testing.T) {
	smallParts(t)
	stallAfter(t, 200*time.Millisecond)
	_, a := fakes(t, nil)
	var parts atomic.Int32
	proxied(t, func(_ http.ResponseWriter, r *http.Request, _ string) bool {
		if r.URL.Query().Get("partNumber") == "1" && parts.Add(1) == 1 {
			<-r.Context().Done()
			return true
		}
		return false
	})
	r := &buffers{r: strings.NewReader(text(700 << 10))}
	if err := open(t, "s3://b/").Put(t.Context(), "k", r, 700<<10, fine); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := a.Object("b", "k"); got != text(700<<10) || parts.Load() != 2 {
		t.Errorf("%d bytes after %d tries of part 1", len(got), parts.Load())
	}
	if len(r.seen) != 3 || r.seen[1] == r.seen[0] {
		t.Errorf("part 2 is read to the memory of part 1: %v", r.seen)
	}
}
