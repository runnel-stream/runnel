package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"runnel.stream/runnel/rills/internal/rilltest"
	"runnel.stream/runnel/rills/internal/s3fake"
)

const cfgK = `{"bucket":"b","key":"k"}`

func runWrite(t *testing.T, ctx context.Context, cfg string, in io.Reader) (int, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(ctx, rilltest.Config(t, cfg), in, &out, &errb)
	if out.Len() != 0 {
		t.Fatalf("stdout %q", out.String())
	}
	return code, errb.String()
}

// smallParts makes parts n bytes and an upload at most max of them.
func smallParts(t *testing.T, f *s3fake.Fake, n, max int) {
	oldSize, oldMax := partSize, maxParts
	t.Cleanup(func() { partSize, maxParts = oldSize, oldMax })
	partSize, maxParts = func(int) int { return n }, max
	f.MinPart = n
}

// intercept puts a server in front of the fake. It answers the requests f
// returns true for; the fake gets the others.
func intercept(t *testing.T, f func(w http.ResponseWriter, r *http.Request) bool) {
	t.Helper()
	u, err := url.Parse(os.Getenv("AWS_ENDPOINT_URL_S3"))
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(u)
	proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) { w.WriteHeader(http.StatusBadGateway) }
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !f(w, r) {
			proxy.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
}

func isPart(r *http.Request, n string) bool { return r.URL.Query().Get("partNumber") == n }

func isCreate(r *http.Request) bool {
	return r.Method == http.MethodPost && r.URL.Query().Has("uploads")
}

func isComplete(r *http.Request) bool {
	return r.Method == http.MethodPost && r.URL.Query().Has("uploadId")
}

func isAbort(r *http.Request) bool { return r.Method == http.MethodDelete }

// nothingLeft checks that there is no object b/k and no open upload.
func nothingLeft(t *testing.T, f *s3fake.Fake) {
	t.Helper()
	if body, _, ok := f.Object("b", "k"); ok || f.Uploads() != 0 {
		t.Fatalf("object %v %q, %d open uploads", ok, body, f.Uploads())
	}
}

func TestSmall(t *testing.T) {
	for name, tc := range map[string]struct{ cfg, in, wantType, wantLog string }{
		"given type":    {`{"bucket":"b","key":"k","contentType":"application/x-ndjson"}`, "{\"n\":1}\n", "application/x-ndjson", "wrote 8 bytes to s3://b/k"},
		"detected text": {cfgK, "a,b\n", "text/plain; charset=utf-8", "wrote 4 bytes to s3://b/k"},
		"detected gzip": {cfgK, "\x1f\x8b\x08\x00", "application/x-gzip", "wrote 4 bytes to s3://b/k"},
		"empty":         {cfgK, "", "text/plain; charset=utf-8", "wrote 0 bytes to s3://b/k"},
	} {
		t.Run(name, func(t *testing.T) {
			f := s3fake.New(t, map[string]string{"b/": ""})
			code, errb := runWrite(t, t.Context(), tc.cfg, strings.NewReader(tc.in))
			if code != 0 || errb != "s3-write: "+tc.wantLog+"\n" {
				t.Fatalf("exit %d, stderr %q", code, errb)
			}
			body, ct, ok := f.Object("b", "k")
			if !ok || body != tc.in || ct != tc.wantType {
				t.Fatalf("object %v %q, type %q", ok, body, ct)
			}
			if p, c := f.Requests("PutObject"), f.Requests("CreateMultipartUpload"); p != 1 || c != 0 {
				t.Fatalf("%d PutObject, %d CreateMultipartUpload", p, c)
			}
		})
	}
}

// The input's end decides between one PutObject and parts, however the
// input is cut up when it arrives.
func TestParts(t *testing.T) {
	const size = 1000
	for name, tc := range map[string]struct{ n, puts, parts int }{
		"one byte less":     {size - 1, 1, 0},
		"exactly one part":  {size, 1, 0},
		"one byte more":     {size + 1, 0, 2},
		"exactly two parts": {2 * size, 0, 2},
		"three parts":       {2*size + 10, 0, 3},
	} {
		in := bytes.Repeat([]byte("0123456789abcdefg\n"), tc.n/18+1)[:tc.n]
		for how, r := range map[string]io.Reader{
			"whole": bytes.NewReader(in), "bytes": iotest.OneByteReader(bytes.NewReader(in)),
			"end with data": iotest.DataErrReader(bytes.NewReader(in)),
		} {
			t.Run(name+", "+how, func(t *testing.T) {
				f := s3fake.New(t, map[string]string{"b/": ""})
				smallParts(t, f, size, maxParts)
				code, errb := runWrite(t, t.Context(), cfgK, r)
				body, ct, _ := f.Object("b", "k")
				if code != 0 || body != string(in) || ct != "text/plain; charset=utf-8" {
					t.Fatalf("exit %d, %d bytes of type %q, stderr %q", code, len(body), ct, errb)
				}
				if p, u := f.Requests("PutObject"), f.Requests("UploadPart"); p != tc.puts || u != tc.parts || f.Uploads() != 0 {
					t.Fatalf("%d PutObject, %d UploadPart, %d open uploads", p, u, f.Uploads())
				}
			})
		}
	}
}

// partSizeMiB as it is, over S3's own smallest part.
func TestPartSizeFromConfig(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	in := bytes.Repeat([]byte("0123456789abcde\n"), (11<<20)/16)
	code, errb := runWrite(t, t.Context(), `{"bucket":"b","key":"k","partSizeMiB":5,"contentType":"x/y"}`, bytes.NewReader(in))
	body, ct, _ := f.Object("b", "k")
	if code != 0 || body != string(in) || ct != "x/y" || f.Requests("UploadPart") != 3 {
		t.Fatalf("exit %d, %d bytes, type %q, %d parts: %s", code, len(body), ct, f.Requests("UploadPart"), errb)
	}
}

// The upload is made with a checksum algorithm, and completing it names
// each part's checksum.
func TestChecksums(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	smallParts(t, f, 4, maxParts)
	// The SDK sends no checksum by itself then: the rill asks for them.
	t.Setenv("AWS_REQUEST_CHECKSUM_CALCULATION", "when_required")
	var created, completed string
	intercept(t, func(_ http.ResponseWriter, r *http.Request) bool {
		if isCreate(r) {
			created = r.Header.Get("X-Amz-Checksum-Algorithm")
		}
		if isComplete(r) {
			b, _ := io.ReadAll(r.Body)
			completed = string(b)
			r.Body = io.NopCloser(bytes.NewReader(b))
		}
		return false
	})
	code, errb := runWrite(t, t.Context(), cfgK, strings.NewReader("aaaabbbbc"))
	if code != 0 || created != "CRC32" || strings.Count(completed, "<ChecksumCRC32>") != 3 {
		t.Fatalf("exit %d, algorithm %q, completed %s: %s", code, created, completed, errb)
	}
}

func TestFailedPart(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	smallParts(t, f, 4, maxParts)
	f.FailPart(2)
	code, errb := runWrite(t, t.Context(), cfgK, strings.NewReader("aaaabbbbcccc"))
	if code != 1 || !strings.HasPrefix(errb, "s3-write: writing s3://b/k: part 2: InternalError: ") {
		t.Fatalf("exit %d, stderr %q", code, errb)
	}
	nothingLeft(t, f)
}

func TestEarlierObjectSurvives(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/k": "old"})
	smallParts(t, f, 4, maxParts)
	f.FailPart(3)
	if code, errb := runWrite(t, t.Context(), cfgK, strings.NewReader("aaaabbbbcccc")); code != 1 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	if body, _, _ := f.Object("b", "k"); body != "old" || f.Uploads() != 0 {
		t.Fatalf("object %q, %d open uploads", body, f.Uploads())
	}
	if code, errb := runWrite(t, t.Context(), cfgK, strings.NewReader("new")); code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	if body, _, _ := f.Object("b", "k"); body != "new" {
		t.Fatalf("object %q", body)
	}
}

func TestInputErrorFails(t *testing.T) {
	broken := errors.New("broken pipe of the input")
	for name, in := range map[string]string{"first part": "aa", "at a part's end": "aaaa", "later part": "aaaabbbbc"} {
		// io.ErrUnexpectedEOF is an error of the input too, not its end.
		for _, cause := range []error{broken, io.ErrUnexpectedEOF} {
			t.Run(name+", "+cause.Error(), func(t *testing.T) {
				f := s3fake.New(t, map[string]string{"b/": ""})
				smallParts(t, f, 4, maxParts)
				code, errb := runWrite(t, t.Context(), cfgK, io.MultiReader(strings.NewReader(in), iotest.ErrReader(cause)))
				if code != 1 || errb != "s3-write: reading the input: "+cause.Error()+"\n" {
					t.Fatalf("exit %d, stderr %q", code, errb)
				}
				nothingLeft(t, f)
			})
		}
	}
}

func TestTooManyParts(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	smallParts(t, f, 1, 3)
	if code, errb := runWrite(t, t.Context(), cfgK, strings.NewReader("abc")); code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	f = s3fake.New(t, map[string]string{"b/": ""})
	f.MinPart = 1
	code, errb := runWrite(t, t.Context(), cfgK, strings.NewReader("abcd"))
	if code != 1 || !strings.Contains(errb, "3 parts") || !strings.Contains(errb, "partSizeMiB") {
		t.Fatalf("exit %d: %s", code, errb)
	}
	nothingLeft(t, f)
}

// S3 can answer the completion with 200 and an error in the body.
func TestCompleteFails(t *testing.T) {
	for name, status := range map[string]int{"error in a 200": http.StatusOK, "refused": http.StatusForbidden} {
		t.Run(name, func(t *testing.T) {
			f := s3fake.New(t, map[string]string{"b/": ""})
			smallParts(t, f, 4, maxParts)
			intercept(t, func(w http.ResponseWriter, r *http.Request) bool {
				if !isComplete(r) {
					return false
				}
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(status)
				io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>`+"\n"+`<Error><Code>InternalError</Code><Message>m</Message></Error>`)
				return true
			})
			code, errb := runWrite(t, t.Context(), cfgK, strings.NewReader("aaaabbbb"))
			if code != 1 || !strings.HasPrefix(errb, "s3-write: writing s3://b/k: completing the upload: InternalError: ") {
				t.Fatalf("exit %d, stderr %q", code, errb)
			}
			nothingLeft(t, f)
		})
	}
}

// The last request is done but its answer is lost: the node fails, and says
// that the object may be there.
func TestLostAnswer(t *testing.T) {
	const hint = "the object may have been written, whole"
	for name, tc := range map[string]struct {
		in, op string
		times  int
		code   int
		want   string
	}{
		"put":                 {"aa", "PutObject", 100, 1, "writing s3://b/k: "},
		"put, retried":        {"aa", "PutObject", 1, 0, "wrote 2 bytes"},
		"completion":          {"aaaabb", "CompleteMultipartUpload", 100, 1, "writing s3://b/k: completing the upload: "},
		"completion, retried": {"aaaabb", "CompleteMultipartUpload", 1, 1, "writing s3://b/k: completing the upload: NoSuchUpload: "},
	} {
		t.Run(name, func(t *testing.T) {
			f := s3fake.New(t, map[string]string{"b/": ""})
			smallParts(t, f, 4, maxParts)
			f.DropAnswer(tc.op, tc.times)
			code, errb := runWrite(t, t.Context(), cfgK, strings.NewReader(tc.in))
			if code != tc.code || !strings.HasPrefix(errb, "s3-write: "+tc.want) || strings.Contains(errb, hint) != (code == 1) || strings.Count(errb, "\n") != 1 {
				t.Fatalf("exit %d, stderr %q", code, errb)
			}
			if body, _, _ := f.Object("b", "k"); body != tc.in || f.Uploads() != 0 {
				t.Fatalf("object %q, %d open uploads", body, f.Uploads())
			}
		})
	}
}

// No hint when S3 refused the last request, when an earlier one was lost,
// or when there were no credentials to send it with.
func TestNoHint(t *testing.T) {
	for name, tc := range map[string]struct {
		in    string
		setup func(*testing.T, *s3fake.Fake)
	}{
		"put refused":        {"aa", func(_ *testing.T, f *s3fake.Fake) { f.Deny("PutObject") }},
		"completion refused": {"aaaabb", func(_ *testing.T, f *s3fake.Fake) { f.Deny("CompleteMultipartUpload") }},
		"part lost":          {"aaaabb", func(_ *testing.T, f *s3fake.Fake) { f.DropAnswer("UploadPart", 100) }},
		"no credentials": {"aa", func(t *testing.T, _ *s3fake.Fake) {
			t.Setenv("AWS_ACCESS_KEY_ID", "")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			f := s3fake.New(t, map[string]string{"b/": ""})
			smallParts(t, f, 4, maxParts)
			tc.setup(t, f)
			code, errb := runWrite(t, t.Context(), cfgK, strings.NewReader(tc.in))
			if code != 1 || strings.Contains(errb, "may have been written") {
				t.Fatalf("exit %d, stderr %q", code, errb)
			}
			nothingLeft(t, f)
		})
	}
}

// As in production: over TLS the SDK sends bodies aws-chunked, with the
// checksum behind them.
func TestTLS(t *testing.T) {
	for name, tc := range map[string]struct {
		in     string
		bodies int
	}{"put": {"aa", 1}, "three parts": {"aaaabbbbc", 3}} {
		t.Run(name, func(t *testing.T) {
			f := s3fake.NewTLS(t, map[string]string{"b/": ""})
			smallParts(t, f, 4, maxParts)
			code, errb := runWrite(t, t.Context(), cfgK, strings.NewReader(tc.in))
			if body, _, _ := f.Object("b", "k"); code != 0 || body != tc.in || f.Uploads() != 0 {
				t.Fatalf("exit %d, object %q, %d open uploads, stderr %q", code, body, f.Uploads(), errb)
			}
			if n := f.TrailerBodies(); n != tc.bodies {
				t.Fatalf("%d bodies with a trailing checksum, want %d", n, tc.bodies)
			}
		})
	}
}

func TestAbortFails(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	smallParts(t, f, 4, maxParts)
	f.Deny("UploadPart")
	f.Deny("AbortMultipartUpload")
	code, errb := runWrite(t, t.Context(), cfgK, strings.NewReader("aaaabbbb"))
	if code != 1 || !strings.Contains(errb, "s3-write: aborting the upload to s3://b/k failed: AccessDenied: ") ||
		!strings.Contains(errb, "s3-write: writing s3://b/k: part 1: AccessDenied: ") {
		t.Fatalf("exit %d, stderr %q", code, errb)
	}
	for _, bad := range []string{"upload-1", "uploadId", "http://", s3fake.RequestID, s3fake.HostID, s3fake.AccessKeyID, s3fake.SecretAccessKey} {
		if strings.Contains(errb, bad) {
			t.Fatalf("stderr %q contains %q", errb, bad)
		}
	}
}

// An upload that is gone already leaves nothing to clean up.
func TestAbortOfGoneUpload(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	smallParts(t, f, 4, maxParts)
	f.Deny("UploadPart")
	intercept(t, func(w http.ResponseWriter, r *http.Request) bool {
		if isAbort(r) {
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, `<Error><Code>NoSuchUpload</Code></Error>`)
		}
		return isAbort(r)
	})
	code, errb := runWrite(t, t.Context(), cfgK, strings.NewReader("aaaabbbb"))
	if code != 1 || strings.Contains(errb, "aborting") {
		t.Fatalf("exit %d, stderr %q", code, errb)
	}
}

func TestStoppedBeforeStart(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	code, errb := runWrite(t, ctx, cfgK, strings.NewReader("a\n"))
	if code != 0 || !strings.Contains(errb, "s3://b/k not written") {
		t.Fatalf("exit %d, stderr %q", code, errb)
	}
	nothingLeft(t, f)
}

// A stop is obeyed while the input is silent: the node is killed if it
// waits for more, and the upload would stay.
func TestStoppedWhileInputIsSilent(t *testing.T) {
	for name, in := range map[string]string{"first part": "aa", "at a part's end": "aaaa", "later part": "aaaabbbbc"} {
		t.Run(name, func(t *testing.T) {
			f := s3fake.New(t, map[string]string{"b/": ""})
			smallParts(t, f, 4, maxParts)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			pr, pw := io.Pipe()
			defer pw.Close()
			go func() {
				io.WriteString(pw, in)
				cancel()
			}()
			code, errb := runWrite(t, ctx, cfgK, pr)
			if code != 0 || errb != "s3-write: stopped before the end of the input: s3://b/k not written\n" {
				t.Fatalf("exit %d, stderr %q", code, errb)
			}
			nothingLeft(t, f)
		})
	}
}

// A stop during a request of the upload: the abort still goes out, and
// after the request has returned.
func TestStoppedDuringRequest(t *testing.T) {
	for name, tc := range map[string]struct {
		during func(*http.Request) bool
		log    string
	}{
		"create":   {isCreate, "not written"},
		"part":     {func(r *http.Request) bool { return isPart(r, "2") }, "not written"},
		"complete": {isComplete, "may have been written"},
	} {
		t.Run(name, func(t *testing.T) {
			f := s3fake.New(t, map[string]string{"b/": ""})
			smallParts(t, f, 4, maxParts)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			intercept(t, func(_ http.ResponseWriter, r *http.Request) bool {
				if !tc.during(r) {
					return false
				}
				cancel()
				if isCreate(r) {
					return false // S3 makes the upload all the same
				}
				io.Copy(io.Discard, r.Body)
				<-r.Context().Done() // until the client gives the request up
				return true
			})
			code, errb := runWrite(t, ctx, cfgK, strings.NewReader("aaaabbbbcc"))
			if code != 0 || !strings.Contains(errb, tc.log) {
				t.Fatalf("exit %d, stderr %q", code, errb)
			}
			nothingLeft(t, f)
			if n := f.Requests("AbortMultipartUpload"); n != 1 {
				t.Fatalf("%d aborts", n)
			}
		})
	}
}

// A stop after the object was made does not say it was not written.
func TestLateStop(t *testing.T) {
	for name, in := range map[string]string{"put": "aa", "parts": "aaaabb"} {
		t.Run(name, func(t *testing.T) {
			f := s3fake.New(t, map[string]string{"b/": ""})
			smallParts(t, f, 4, maxParts)
			ctx, cancel := context.WithCancel(t.Context())
			afterWrite = cancel
			defer func() { afterWrite = func() {} }()
			code, errb := runWrite(t, ctx, cfgK, strings.NewReader(in))
			if body, _, _ := f.Object("b", "k"); code != 0 || body != in || !strings.Contains(errb, "wrote ") {
				t.Fatalf("exit %d, object %q, stderr %q", code, body, errb)
			}
		})
	}
}

// graced outlives the stop by its grace, and no more.
func TestGraced(t *testing.T) {
	parent, stop := context.WithCancel(t.Context())
	ctx, cancel := graced(parent, 20*time.Millisecond)
	defer cancel()
	stop()
	if ctx.Err() != nil {
		t.Fatal("ended with the stop")
	}
	select {
	case <-ctx.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("did not end")
	}
}

func TestRefused(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	smallParts(t, f, 4, maxParts)
	f.Deny("PutObject")
	f.Deny("CreateMultipartUpload")
	for name, tc := range map[string]struct{ cfg, in, want string }{
		"put denied":       {cfgK, "a", "writing s3://b/k: AccessDenied: "},
		"multipart denied": {cfgK, "aaaab", "writing s3://b/k: starting the upload: AccessDenied: "},
		"no bucket":        {`{"bucket":"nope","key":"a\nb"}`, "aaaab", ""},
	} {
		t.Run(name, func(t *testing.T) {
			code, errb := runWrite(t, t.Context(), tc.cfg, strings.NewReader(tc.in))
			if code != 1 || !strings.HasPrefix(errb, "s3-write: "+tc.want) || strings.Count(errb, "\n") != 1 {
				t.Fatalf("exit %d, stderr %q", code, errb)
			}
			for _, bad := range []string{s3fake.RequestID, s3fake.HostID, s3fake.AccessKeyID, s3fake.SecretAccessKey} {
				if strings.Contains(errb, bad) {
					t.Fatalf("stderr %q contains %q", errb, bad)
				}
			}
		})
	}
}

func TestMissingBucketFails(t *testing.T) {
	s3fake.New(t, nil)
	code, errb := runWrite(t, t.Context(), `{"bucket":"nope","key":"k"}`, strings.NewReader("a"))
	if code != 1 || errb != "s3-write: writing s3://nope/k: NoSuchBucket: no such bucket\n" {
		t.Fatalf("exit %d, stderr %q", code, errb)
	}
}

func TestOddKeys(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	smallParts(t, f, 4, maxParts)
	for key, js := range map[string]string{"/lead": "/lead", "a b+c%2F": "a b+c%2F", "ü": "ü", "x\ny": `x\ny`} {
		for _, in := range []string{"aa", "aaaabb"} {
			code, errb := runWrite(t, t.Context(), `{"bucket":"b","key":"`+js+`"}`, strings.NewReader(in))
			if body, _, _ := f.Object("b", key); code != 0 || body != in || strings.Count(errb, "\n") != 1 {
				t.Fatalf("%q: exit %d, object %q, stderr %q", key, code, body, errb)
			}
		}
	}
}

func TestBadConfig(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	for name, tc := range map[string]struct{ cfg, want string }{
		"no bucket":   {`{"key":"k"}`, "bucket and key are required"},
		"no key":      {`{"bucket":"b"}`, "bucket and key are required"},
		"part 4":      {`{"bucket":"b","key":"k","partSizeMiB":4}`, "partSizeMiB is 4, want 5 to 256"},
		"part 257":    {`{"bucket":"b","key":"k","partSizeMiB":257}`, "partSizeMiB is 257, want 5 to 256"},
		"part 0":      {`{"bucket":"b","key":"k","partSizeMiB":0}`, "partSizeMiB is 0, want 5 to 256"},
		"unknown key": {`{"bucket":"b","object":"k"}`, `"object"`},
	} {
		t.Run(name, func(t *testing.T) {
			code, errb := runWrite(t, t.Context(), tc.cfg, strings.NewReader("a"))
			if code != 1 || !strings.HasPrefix(errb, "s3-write: config") || !strings.Contains(errb, tc.want) {
				t.Fatalf("exit %d: %s", code, errb)
			}
			nothingLeft(t, f)
		})
	}
}

// The config's region is used: here the environment has none.
func TestConfigRegion(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	code, errb := runWrite(t, t.Context(), `{"bucket":"b","key":"k","region":"eu-west-1"}`, strings.NewReader("a"))
	if body, _, _ := f.Object("b", "k"); code != 0 || body != "a" {
		t.Fatalf("exit %d, object %q, stderr %q", code, body, errb)
	}
}

func TestNoRegion(t *testing.T) {
	s3fake.New(t, map[string]string{"b/": ""})
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	code, errb := runWrite(t, t.Context(), cfgK, strings.NewReader("a"))
	if code != 1 || errb != "s3-write: config: region is required (or set AWS_REGION)\n" {
		t.Fatalf("exit %d: %q", code, errb)
	}
}
