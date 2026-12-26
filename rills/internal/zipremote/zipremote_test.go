package zipremote_test

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/zipfake"
	"runnel.stream/runnel/rills/internal/zipremote"
)

func random(n int) []byte {
	r := rand.New(rand.NewPCG(1, 2))
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

// options point at s with a fast retry wait and a credential cred/token.
func options(t *testing.T, s *zipfake.Server, log *bytes.Buffer) zipremote.Options {
	t.Helper()
	dir := t.TempDir()
	os.MkdirAll(filepath.Join(dir, "cred"), 0o755)
	os.WriteFile(filepath.Join(dir, "cred", "token"), []byte("TOKEN123\n"), 0o600)
	return zipremote.Options{URL: s.URL, CredentialsDir: dir, Transport: s.Transport(),
		RetryWait: time.Millisecond, Log: log, Name: "zip-test"}
}

func open(t *testing.T, o zipremote.Options) *zipremote.Archive {
	t.Helper()
	if err := o.Validate(); err != nil {
		t.Fatal(err)
	}
	a, err := zipremote.Open(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func read(t *testing.T, a *zipremote.Archive, name string) []byte {
	t.Helper()
	for _, f := range a.Files() {
		if f.Name == name {
			var buf bytes.Buffer
			n, err := a.Read(context.Background(), f, &buf)
			if err != nil {
				t.Fatalf("read %s: %v", name, err)
			}
			if n != int64(buf.Len()) {
				t.Fatalf("read %s: returned %d, wrote %d", name, n, buf.Len())
			}
			return buf.Bytes()
		}
	}
	t.Fatalf("no file %s", name)
	return nil
}

func TestListsStoreAndDeflate(t *testing.T) {
	big := random(3 << 20)
	s := zipfake.New(t, zipfake.File{Name: "a.txt", Content: []byte("hello\n")},
		zipfake.File{Name: "dir/"},
		zipfake.File{Name: "dir/b.bin", Content: big, Method: zip.Deflate})
	var log bytes.Buffer
	a := open(t, options(t, s, &log))
	want := map[string]uint64{"a.txt": 6, "dir/": 0, "dir/b.bin": 3 << 20}
	if len(a.Files()) != len(want) {
		t.Fatalf("got %d files, want %d", len(a.Files()), len(want))
	}
	for _, f := range a.Files() {
		if size, ok := want[f.Name]; !ok || f.UncompressedSize64 != size {
			t.Errorf("file %s size %d, want %d", f.Name, f.UncompressedSize64, size)
		}
	}
	if got := zipremote.Method(a.Files()[2]); got != "deflate" {
		t.Errorf("method %q, want deflate", got)
	}
	if got := read(t, a, "a.txt"); string(got) != "hello\n" {
		t.Errorf("a.txt is %q", got)
	}
	if got := read(t, a, "dir/b.bin"); !bytes.Equal(got, big) {
		t.Error("dir/b.bin differs")
	}
	if req, n := a.Stats(); req == 0 || n >= int64(len(s.Zip))*2 {
		t.Errorf("stats: %d requests, %d bytes for a %d byte zip", req, n, len(s.Zip))
	}
}

func TestNoRangeSupportFailsWithoutReading(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a.txt", Content: random(1 << 20)})
	s.NoRange = true
	var log bytes.Buffer
	_, err := zipremote.Open(context.Background(), options(t, s, &log))
	if err == nil || !strings.Contains(err.Error(), "does not support range requests") {
		t.Fatalf("got %v", err)
	}
	if n := s.NoRangeBodyRead(); n != 0 {
		t.Errorf("read %d bytes of the 200 body", n)
	}
}

func TestRedirectDropsAuthAndKeepsAddress(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a.txt", Content: []byte("hello\n")},
		zipfake.File{Name: "b.bin", Content: random(1 << 20), Method: zip.Deflate})
	s.RedirectVia = true
	var log bytes.Buffer
	o := options(t, s, &log)
	o.Auth = &zipremote.Auth{Credential: "cred", Type: "bearer"}
	o.Headers = map[string]string{"X-Custom": "yes"}
	a := open(t, o)
	if got := read(t, a, "a.txt"); string(got) != "hello\n" {
		t.Errorf("a.txt is %q", got)
	}
	if !s.SeenAuthOn(s.Host()) || !s.SeenHeaderOn(s.Host(), "X-Custom") {
		t.Error("host A did not get the auth and headers")
	}
	for _, h := range []string{"Authorization", "X-Custom", "Referer"} {
		if s.SeenHeaderOn(s.StorageHost(), h) {
			t.Errorf("host B got %s", h)
		}
	}
	if n := s.RequestsOn(s.Host()); n != 1 {
		t.Errorf("host A got %d requests, want 1", n)
	}
	if s.RequestsOn(s.StorageHost()) < 2 {
		t.Error("host B did not serve the reads")
	}
}

func TestExpiredAddressResolvesAgain(t *testing.T) {
	big := random(3 << 20)
	s := zipfake.New(t, zipfake.File{Name: "big.bin", Content: big, Method: zip.Deflate})
	s.RedirectVia = true
	s.ExpireAfter = 3
	var log bytes.Buffer
	a := open(t, options(t, s, &log))
	if got := read(t, a, "big.bin"); !bytes.Equal(got, big) {
		t.Error("big.bin differs")
	}
	if n := s.RequestsOn(s.Host()); n != 2 {
		t.Errorf("host A got %d requests, want 2", n)
	}
}

func TestBreakMidStreamResumes(t *testing.T) {
	big := random(3 << 20)
	s := zipfake.New(t, zipfake.File{Name: "big.bin", Content: big, Method: zip.Deflate})
	s.BreakAfter = 1 << 20
	var log bytes.Buffer
	a := open(t, options(t, s, &log))
	if got := read(t, a, "big.bin"); !bytes.Equal(got, big) {
		t.Error("big.bin differs")
	}
	if !strings.Contains(log.String(), "resuming") {
		t.Errorf("the stream did not break and resume; log:\n%s", log.String())
	}
}

func TestThrottleRetries(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a.txt", Content: []byte("hello\n")})
	s.Throttle = 2
	var log bytes.Buffer
	a := open(t, options(t, s, &log))
	if got := read(t, a, "a.txt"); string(got) != "hello\n" {
		t.Errorf("a.txt is %q", got)
	}

	s = zipfake.New(t, zipfake.File{Name: "a.txt", Content: []byte("hello\n")})
	s.Throttle = 6
	_, err := zipremote.Open(context.Background(), options(t, s, &log))
	if err == nil || !strings.Contains(err.Error(), "429") {
		t.Fatalf("got %v", err)
	}
	if n := s.Requests(); n != 5 {
		t.Errorf("%d tries, want 5", n)
	}
}

func TestChangedZipFails(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a.txt", Content: []byte("hello\n")})
	s.ChangeAfter = 2
	var log bytes.Buffer
	a, err := zipremote.Open(context.Background(), options(t, s, &log))
	if err == nil {
		_, err = a.Read(context.Background(), a.Files()[0], &bytes.Buffer{})
	}
	if err == nil || !strings.Contains(err.Error(), "changed during the run") {
		t.Fatalf("got %v", err)
	}
}

// A change seen while reading a file names the file.
func TestChangedZipNamesTheFile(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a.txt", Content: []byte("hello\n")})
	s.ChangeAfter = 3 // the size, the index block, the local header
	var log bytes.Buffer
	a := open(t, options(t, s, &log))
	_, err := a.Read(context.Background(), a.Files()[0], &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "changed during the run") || !strings.HasPrefix(err.Error(), "a.txt: ") {
		t.Fatalf("got %v", err)
	}
}

// A stream that keeps breaking fails after 5 tries, naming the file.
func TestBrokenStreamNamesTheFile(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a.bin", Content: random(1 << 20)})
	var log bytes.Buffer
	a := open(t, options(t, s, &log))
	s.Set(func(s *zipfake.Server) { s.BreakAfter, s.BreakTimes = 1<<10, 100 })
	before := s.Requests()
	_, err := a.Read(context.Background(), a.Files()[0], &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "after 5 tries") || !strings.HasPrefix(err.Error(), "a.bin: ") {
		t.Fatalf("got %v", err)
	}
	if n := s.Requests() - before; n != 6 {
		t.Errorf("%d requests, want 6 (the local header, 5 tries)", n)
	}
}

// Tries are counted anew once a resumed stream has delivered 1 MiB: a
// stream that breaks more than 5 times with that much between breaks is
// read whole; one with less between breaks still fails after 5 tries.
func TestTriesCountedAnewAfterProgress(t *testing.T) {
	big := random(8 << 20)
	s := zipfake.New(t, zipfake.File{Name: "big.bin", Content: big})
	var log bytes.Buffer
	a := open(t, options(t, s, &log))
	s.Set(func(s *zipfake.Server) { s.BreakAfter, s.BreakTimes = 1<<20+1<<18, 6 })
	if got := read(t, a, "big.bin"); !bytes.Equal(got, big) {
		t.Error("big.bin differs")
	}
	if n := strings.Count(log.String(), "resuming"); n != 6 {
		t.Errorf("%d breaks, want 6; log:\n%s", n, log.String())
	}

	s = zipfake.New(t, zipfake.File{Name: "big.bin", Content: big})
	a = open(t, options(t, s, &log))
	s.Set(func(s *zipfake.Server) { s.BreakAfter, s.BreakTimes = 1<<20-1, 100 })
	before := s.Requests()
	_, err := a.Read(context.Background(), a.Files()[0], &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "after 5 tries") {
		t.Fatalf("got %v", err)
	}
	if n := s.Requests() - before; n != 6 {
		t.Errorf("%d requests, want 6 (the local header, 5 tries)", n)
	}
}

// slowWriter pauses before each MiB it is given.
type slowWriter struct {
	bytes.Buffer
	pause time.Duration
}

func (w *slowWriter) Write(p []byte) (int, error) {
	if w.Len()/(1<<20) != (w.Len()+len(p))/(1<<20) || w.Len() == 0 {
		time.Sleep(w.pause)
	}
	return w.Buffer.Write(p)
}

// A consumer that pauses longer than the stall timeout between reads is
// not a stall: no break, no extra request.
func TestSlowConsumerIsNotAStall(t *testing.T) {
	zipremote.SetStallTimeout(t, 100*time.Millisecond)
	big := random(4 << 20)
	s := zipfake.New(t, zipfake.File{Name: "big.bin", Content: big})
	var log bytes.Buffer
	a := open(t, options(t, s, &log))
	before := s.Requests()
	w := &slowWriter{pause: 300 * time.Millisecond}
	if _, err := a.Read(context.Background(), a.Files()[0], w); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(w.Bytes(), big) {
		t.Error("big.bin differs")
	}
	if strings.Contains(log.String(), "resuming") {
		t.Errorf("the stream broke; log:\n%s", log.String())
	}
	if n := s.Requests() - before; n != 2 {
		t.Errorf("%d requests, want 2 (the local header, the file)", n)
	}
}

// silent holds back every answer (mode 1) or every answer's body (mode 2)
// until its request is cancelled; a held body then fails with the cause.
type silent struct {
	base http.RoundTripper
	mode *atomic.Int32
}

func (s silent) RoundTrip(r *http.Request) (*http.Response, error) {
	if s.mode.Load() == 1 {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	resp, err := s.base.RoundTrip(r)
	if err == nil && s.mode.Load() == 2 {
		resp.Body = &held{ReadCloser: resp.Body, ctx: r.Context()}
	}
	return resp, err
}

type held struct {
	io.ReadCloser
	ctx context.Context
}

func (h *held) Read(p []byte) (int, error) {
	<-h.ctx.Done()
	return 0, context.Cause(h.ctx)
}

// A server that sends nothing trips the stall timer, for the headers and
// for the body.
func TestSilentServerStalls(t *testing.T) {
	zipremote.SetStallTimeout(t, 50*time.Millisecond)
	s := zipfake.New(t, zipfake.File{Name: "a.bin", Content: random(1 << 16)})
	var log bytes.Buffer
	var mode atomic.Int32
	o := options(t, s, &log)
	o.Transport = silent{base: s.Transport(), mode: &mode}
	a := open(t, o)

	mode.Store(2)
	_, err := a.Read(context.Background(), a.Files()[0], &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "after 5 tries") || !strings.Contains(err.Error(), "no answer for 50ms") {
		t.Fatalf("body: got %v", err)
	}

	mode.Store(1)
	_, err = zipremote.Open(context.Background(), o)
	if err == nil || !strings.Contains(err.Error(), "no answer for 50ms") {
		t.Fatalf("headers: got %v", err)
	}
}

func TestRedirectLoopIsNotRetried(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a.txt", Content: []byte("hello\n")})
	s.RedirectLoop = true
	var log bytes.Buffer
	_, err := zipremote.Open(context.Background(), options(t, s, &log))
	if err == nil || !strings.Contains(err.Error(), "redirects") {
		t.Fatalf("got %v", err)
	}
	if n := s.Requests(); n != 10 {
		t.Errorf("%d requests, want 10 (one chain)", n)
	}
}

func TestReadOutlivesOpenContext(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a.txt", Content: []byte("hello\n")})
	var log bytes.Buffer
	ctx, cancel := context.WithCancel(context.Background())
	a, err := zipremote.Open(ctx, options(t, s, &log))
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if got := read(t, a, "a.txt"); string(got) != "hello\n" {
		t.Errorf("a.txt is %q", got)
	}
	// A cancelled Read stops before its local header is fetched.
	before := s.Requests()
	ctx, cancel = context.WithCancel(context.Background())
	cancel()
	if _, err := a.Read(ctx, a.Files()[0], &bytes.Buffer{}); !errors.Is(err, context.Canceled) {
		t.Errorf("got %v, want context.Canceled", err)
	}
	if s.Requests() != before {
		t.Error("a cancelled Read sent requests")
	}
}

func TestZip64Index(t *testing.T) {
	files := make([]zipfake.File, 70000)
	for i := range files {
		files[i] = zipfake.File{Name: "f/" + strings.Repeat("x", i%7) + string(rune('a'+i%26)) + "-" + strconv.Itoa(i)}
	}
	s := zipfake.NewZip64(t, files...)
	var log bytes.Buffer
	a := open(t, options(t, s, &log))
	if n := len(a.Files()); n != 70000 {
		t.Fatalf("got %d files, want 70000", n)
	}
}

func TestRefusals(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "secret.txt", Content: []byte("x"), Encrypted: true},
		zipfake.File{Name: "odd.bin", Content: []byte("x"), Method: 12},
		zipfake.File{Name: "bad.txt", Content: []byte("hello"), BadCRC: true})
	var log bytes.Buffer
	a := open(t, options(t, s, &log))
	for _, f := range a.Files() {
		_, err := a.Read(context.Background(), f, &bytes.Buffer{})
		if err == nil || !strings.Contains(err.Error(), f.Name) {
			t.Errorf("%s: got %v", f.Name, err)
		}
	}
	if got := zipremote.Method(a.Files()[1]); got != "other:12" {
		t.Errorf("method %q, want other:12", got)
	}

	for _, c := range []struct {
		o    zipremote.Options
		want string
	}{
		{zipremote.Options{URL: "ftp://x"}, "http or https"},
		{zipremote.Options{URL: "https://"}, "http or https"},
		{zipremote.Options{URL: "https://user:pass@x/a.zip"}, "use auth"},
		{zipremote.Options{URL: "http://x", Auth: &zipremote.Auth{Credential: "c", Type: "bearer"}}, "config: auth needs an https url"},
		{zipremote.Options{URL: "https://x", Auth: &zipremote.Auth{Credential: "../c", Type: "bearer"}}, "not a credential name"},
		{zipremote.Options{URL: "https://x", Auth: &zipremote.Auth{Credential: "c", Type: "magic"}}, "auth.type"},
		{zipremote.Options{URL: "https://x", Auth: &zipremote.Auth{Credential: "c", Type: "header"}}, "auth.header"},
		{zipremote.Options{URL: "https://x", Auth: &zipremote.Auth{Credential: "c", Type: "basic", Key: "k"}}, "auth.key"},
		{zipremote.Options{URL: "https://x", Headers: map[string]string{"Range": "bytes=0-"}}, "headers.Range"},
		{zipremote.Options{URL: "https://x", Headers: map[string]string{"a b": "1"}}, "not a header name"},
	} {
		err := c.o.Validate()
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%+v: got %v, want %q", c.o, err, c.want)
		}
	}
}

func TestMissingCredentialFile(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a.txt", Content: []byte("hello\n")})
	var log bytes.Buffer
	o := options(t, s, &log)
	o.Auth = &zipremote.Auth{Credential: "cred", Type: "bearer", Key: "other"}
	_, err := zipremote.Open(context.Background(), o)
	if err == nil || !strings.Contains(err.Error(), "cred/other") {
		t.Fatalf("got %v", err)
	}
	if s.Requests() != 0 {
		t.Error("a request was sent without its auth")
	}
}

func TestLogsHaveNoQueryOrSecrets(t *testing.T) {
	big := random(2 << 20)
	s := zipfake.New(t, zipfake.File{Name: "big.bin", Content: big})
	s.RedirectVia = true
	s.ExpireAfter = 2
	s.Throttle = 1
	s.BreakAfter = 1 << 19
	var log bytes.Buffer
	o := options(t, s, &log)
	o.URL += "?sig=SECRET"
	o.Auth = &zipremote.Auth{Credential: "cred", Type: "bearer"}
	a := open(t, o)
	read(t, a, "big.bin")
	if log.Len() == 0 {
		t.Fatal("nothing was logged")
	}
	for _, bad := range []string{"SECRET", "TOKEN123", "sig="} {
		if strings.Contains(log.String(), bad) {
			t.Errorf("the log holds %q:\n%s", bad, log.String())
		}
	}

	// Errors are shown too: they must not hold the query either.
	s = zipfake.New(t, zipfake.File{Name: "a.txt", Content: []byte("hello\n")})
	s.NoRange = true
	o.URL, o.Transport = s.URL+"?sig=SECRET", s.Transport()
	_, err := zipremote.Open(context.Background(), o)
	if err == nil || strings.Contains(err.Error(), "SECRET") {
		t.Errorf("got %v", err)
	}
}
