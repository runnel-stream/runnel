package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"runnel.stream/runnel/rills/internal/rilltest"
	"runnel.stream/runnel/rills/internal/s3fake"
	"runnel.stream/runnel/rills/internal/s3x"
)

func init() { resumeWait = time.Millisecond }

func runRead(t *testing.T, cfg string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(t.Context(), rilltest.Config(t, cfg), &out, &errb)
	return code, out.String(), errb.String()
}

func TestReadObjects(t *testing.T) {
	s3fake.New(t, map[string]string{
		"b/in/2.ndjson": "{\"n\":2}\n", "b/in/1.ndjson": "{\"n\":1}\n", "b/in/": "",
		"b/in/sub/3.ndjson": "{\"n\":3}\n", "b/other": "x", "b/with space": "sp\n",
		"b/a+b": "plus\n", "b/a%2Fb": "percent\n", "b/ü": "umlaut\n", "b//lead": "lead\n",
	})
	for name, tc := range map[string]struct{ cfg, want string }{
		"key":  {`{"bucket":"b","key":"in/1.ndjson"}`, "{\"n\":1}\n"},
		"keys": {`{"bucket":"b","keys":["in/2.ndjson","in/1.ndjson","with space"]}`, "{\"n\":2}\n{\"n\":1}\nsp\n"},
		// Four keys under in/, the placeholder in/ too: more than one page.
		"prefix":        {`{"bucket":"b","prefix":"in/"}`, "{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n"},
		"odd keys":      {`{"bucket":"b","keys":["a+b","a%2Fb","ü","/lead"]}`, "plus\npercent\numlaut\nlead\n"},
		"odd prefix":    {`{"bucket":"b","prefix":"a%"}`, "percent\n"},
		"slash prefix":  {`{"bucket":"b","prefix":"/"}`, "lead\n"},
		"region":        {`{"bucket":"b","key":"other","region":"eu-west-1"}`, "x"},
		"whole bucket":  {`{"bucket":"b","prefix":""}`, "lead\npercent\nplus\n{\"n\":1}\n{\"n\":2}\n{\"n\":3}\nxsp\numlaut\n"},
		"joined as is":  {`{"bucket":"b","keys":["other","other"]}`, "xx"},
		"an empty list": {`{"bucket":"b","keys":[]}`, ""},
	} {
		t.Run(name, func(t *testing.T) {
			code, out, errb := runRead(t, tc.cfg)
			if code != 0 || out != tc.want || errb != "" {
				t.Fatalf("exit %d, stdout %q, stderr %s", code, out, errb)
			}
		})
	}
}

func TestMissingObjectFails(t *testing.T) {
	s3fake.New(t, map[string]string{"b/a": "a\n"})
	code, out, errb := runRead(t, `{"bucket":"b","keys":["a","nope"]}`)
	if code != 1 || out != "a\n" || errb != "s3-read: s3://b/nope: NoSuchKey: no such object\n" {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

func TestMissingBucketFails(t *testing.T) {
	s3fake.New(t, map[string]string{"b/a": "a\n"})
	for cfg, want := range map[string]string{
		`{"bucket":"nope","key":"a"}`:     "s3-read: s3://nope/a: NoSuchBucket: no such bucket\n",
		`{"bucket":"nope","prefix":"p/"}`: "s3-read: listing s3://nope/p/: NoSuchBucket: no such bucket\n",
	} {
		code, out, errb := runRead(t, cfg)
		if code != 1 || out != "" || errb != want {
			t.Fatalf("%s: exit %d, stdout %q, stderr %q", cfg, code, out, errb)
		}
	}
}

func TestAccessDenied(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/a": "a\n"})
	check := func(cfg, url string) {
		t.Helper()
		code, out, errb := runRead(t, cfg)
		if code != 1 || out != "" || !strings.Contains(errb, url) || !strings.Contains(errb, "AccessDenied") {
			t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
		}
		for _, bad := range []string{s3fake.RequestID, s3fake.HostID, s3fake.AccessKeyID, s3fake.SecretAccessKey} {
			if strings.Contains(errb, bad) {
				t.Fatalf("stderr %q contains %q", errb, bad)
			}
		}
	}
	f.Deny("GetObject")
	check(`{"bucket":"b","key":"a"}`, "s3://b/a")
	f.Deny("ListObjectsV2")
	check(`{"bucket":"b","prefix":"in/"}`, "s3://b/in/")
}

// An object cut off midway fails the node; what came is written.
func TestBrokenBodyFails(t *testing.T) {
	s3fake.New(t, nil)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "10")
		w.Write([]byte("half"))
	}))
	defer srv.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	code, out, errb := runRead(t, `{"bucket":"b","key":"a"}`)
	if code != 1 || out != "half" || errb != "s3-read: s3://b/a: unexpected EOF\n" {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

// big is 8 MiB without a period, larger than any buffer between S3 and
// stdout.
func big() string {
	var b strings.Builder
	for i := 0; b.Len() < 8<<20; i++ {
		b.WriteString(strconv.Itoa(i))
	}
	return b.String()
}

func TestResume(t *testing.T) {
	const small = "0123456789"
	for name, tc := range map[string]struct {
		body               string
		after, times, gets int
	}{
		"once":             {small, 4, 1, 2},
		"twice":            {small, 4, 2, 3},
		"every byte":       {small, 1, 9, 10}, // more cuts than resumeTries, each after progress
		"at the start":     {small, 0, 3, 4},
		"at the last byte": {small, 9, 1, 2},
		"large":            {big(), 3<<20 + 7, 2, 3},
		"empty object":     {"", 0, 0, 1},
	} {
		t.Run(name, func(t *testing.T) {
			f := s3fake.New(t, map[string]string{"b/a": "first\n", "b/k": tc.body, "b/z": "last\n"})
			f.CutBody("b", "k", tc.after, tc.times)
			code, out, errb := runRead(t, `{"bucket":"b","keys":["a","k","z"]}`)
			if code != 0 || out != "first\n"+tc.body+"last\n" {
				t.Fatalf("exit %d, %d bytes, stderr %q", code, len(out), errb)
			}
			if n := f.Requests("GetObject"); n != tc.gets+2 {
				t.Fatalf("%d GetObject", n)
			}
			if n := strings.Count(errb, "s3-read: s3://b/k: connection lost after "); n != tc.times {
				t.Fatalf("stderr %q", errb)
			}
		})
	}
}

func TestResumeGivesUp(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/k": "0123456789"})
	f.CutBody("b", "k", 0, 1000)
	code, out, errb := runRead(t, `{"bucket":"b","key":"k"}`)
	if code != 1 || out != "" || !strings.HasSuffix(errb, "s3-read: s3://b/k: unexpected EOF (gave up after 5 tries to resume at byte 0)\n") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
	if n := f.Requests("GetObject"); n != 1+resumeTries {
		t.Fatalf("%d GetObject", n)
	}
}

// writeFunc is called with each write.
type writeFunc func(p []byte) (int, error)

func (f writeFunc) Write(p []byte) (int, error) { return f(p) }

func TestObjectChangedMidway(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/k": big()})
	f.CutBody("b", "k", 6<<20, 1)
	client, err := s3x.New(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	var out, errb bytes.Buffer
	replaced := false
	code := run(t.Context(), rilltest.Config(t, `{"bucket":"b","key":"k"}`), writeFunc(func(p []byte) (int, error) {
		if !replaced {
			replaced = true
			if _, err := client.PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String("b"), Key: aws.String("k"),
				Body: strings.NewReader(strings.Repeat("Z", 8<<20))}); err != nil {
				t.Error(err)
			}
		}
		return out.Write(p)
	}), &errb)
	if code != 1 || !strings.HasSuffix(errb.String(), "s3-read: s3://b/k: the object changed while it was being read\n") || strings.Contains(out.String(), "Z") {
		t.Fatalf("exit %d, stderr %q", code, errb.String())
	}
}

// Refused for good while resuming: no more tries.
func TestDeniedMidway(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/k": big()})
	f.CutBody("b", "k", 6<<20, 1)
	var errb bytes.Buffer
	code := run(t.Context(), rilltest.Config(t, `{"bucket":"b","key":"k"}`), writeFunc(func(p []byte) (int, error) {
		f.Deny("GetObject")
		return len(p), nil
	}), &errb)
	if code != 1 || !strings.Contains(errb.String(), "s3-read: s3://b/k: AccessDenied: ") || f.Requests("GetObject") != 2 {
		t.Fatalf("exit %d, stderr %q, %d GetObject", code, errb.String(), f.Requests("GetObject"))
	}
}

func TestWriteErrorFails(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/big": big(), "b/small": "x"})
	for _, key := range []string{"big", "small"} {
		var errb bytes.Buffer
		code := run(t.Context(), rilltest.Config(t, `{"bucket":"b","key":"`+key+`"}`), writeFunc(func([]byte) (int, error) {
			return 0, io.ErrClosedPipe
		}), &errb)
		if code != 1 || errb.String() != "s3-read: writing: io: read/write on closed pipe\n" {
			t.Fatalf("%s: exit %d, stderr %q", key, code, errb.String())
		}
	}
	if n := f.Requests("GetObject"); n != 2 {
		t.Fatalf("%d GetObject", n)
	}
}

func TestStoppedMidway(t *testing.T) {
	body := big()
	s3fake.New(t, map[string]string{"b/k": body})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var out, errb bytes.Buffer
	code := run(ctx, rilltest.Config(t, `{"bucket":"b","key":"k"}`), writeFunc(func(p []byte) (int, error) {
		cancel()
		return out.Write(p)
	}), &errb)
	if code != 0 || errb.Len() != 0 || out.Len() == 0 || out.Len() >= len(body) || !strings.HasPrefix(body, out.String()) {
		t.Fatalf("exit %d, %d of %d bytes, stderr %q", code, out.Len(), len(body), errb.String())
	}
}

// getterFunc is a getter.
type getterFunc func(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)

func (f getterFunc) GetObject(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	return f(ctx, in, opts...)
}

// failingReader fails every read.
type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

// A connection lost after the last byte: S3 answers the resume with 416
// and the object is whole.
func TestLostAfterLastByte(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/k": "0123456789"})
	client, err := s3x.New(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	var out, errb bytes.Buffer
	err = copyObject(t.Context(), &out, &errb, getterFunc(func(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
		o, err := client.GetObject(ctx, in, opts...)
		if err == nil {
			o.Body = io.NopCloser(io.MultiReader(o.Body, failingReader{errors.New("connection reset by peer")}))
		}
		return o, err
	}), "b", "k")
	if err != nil || out.String() != "0123456789" || f.Requests("GetObject") != 2 {
		t.Fatalf("%v, %q, %d GetObject", err, out.String(), f.Requests("GetObject"))
	}
}

// Answers that would pass wrong bytes for the object fail the node.
func TestWrongBytesFail(t *testing.T) {
	for name, tc := range map[string]struct{ header, value, want string }{
		// Not resumed: at the object's end S3 would answer 416, which
		// would pass for success.
		"checksum":      {"X-Amz-Checksum-Crc32", "AAAAAA==", "s3-read: s3://b/a: checksum did not match"},
		"range ignored": {"Content-Length", "10", "s3-read: s3://b/a: S3 did not resume at byte 4"},
	} {
		t.Run(name, func(t *testing.T) {
			s3fake.New(t, nil)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("ETag", `"e"`)
				w.Header().Set(tc.header, tc.value)
				w.Write([]byte("half"))
			}))
			defer srv.Close()
			t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
			code, out, errb := runRead(t, `{"bucket":"b","key":"a"}`)
			if code != 1 || out != "half" || !strings.Contains(errb, tc.want) {
				t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
			}
		})
	}
}

// Keys XML cannot carry are found by prefix and read, and a message stays
// one line.
func TestOddKeysByPrefix(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/p%/\x01": "1", "b/p%/\n": "2", "b/p%/ ": "3", "b/p%/%41": "4", "b/p%/+": "5", "b/p%/x\n/": "no"})
	if code, out, errb := runRead(t, `{"bucket":"b","prefix":"p%/"}`); code != 0 || out != "12345" {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
	f.Deny("GetObject")
	if code, _, errb := runRead(t, `{"bucket":"b","key":"p%/\n"}`); code != 1 || strings.Count(errb, "\n") != 1 || !strings.Contains(errb, `"s3://b/p%/\n": AccessDenied`) {
		t.Fatalf("exit %d, stderr %q", code, errb)
	}
}

func TestEmptyPrefixWarns(t *testing.T) {
	s3fake.New(t, map[string]string{"b/a": "a\n"})
	code, out, errb := runRead(t, `{"bucket":"b","prefix":"none/"}`)
	if code != 0 || out != "" || errb != "s3-read: no objects under s3://b/none/\n" {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

func TestStoppedExitsZero(t *testing.T) {
	s3fake.New(t, map[string]string{"b/a": "a\n"})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var out, errb bytes.Buffer
	if code := run(ctx, rilltest.Config(t, `{"bucket":"b","key":"a"}`), &out, &errb); code != 0 || errb.Len() != 0 {
		t.Fatalf("exit %d, stderr %q", code, errb.String())
	}
}

func TestBadConfig(t *testing.T) {
	s3fake.New(t, nil)
	for name, tc := range map[string]struct{ cfg, want string }{
		"no bucket":   {`{"key":"a"}`, "bucket is required"},
		"nothing":     {`{"bucket":"b"}`, "give one of key, keys and prefix"},
		"two":         {`{"bucket":"b","key":"a","prefix":"p"}`, "give one of key, keys and prefix"},
		"empty key":   {`{"bucket":"b","keys":["a",""]}`, "keys[1] is empty"},
		"unknown key": {`{"bucket":"b","key":"a","object":"x"}`, `"object"`},
	} {
		t.Run(name, func(t *testing.T) {
			if code, _, errb := runRead(t, tc.cfg); code != 1 || !strings.HasPrefix(errb, "s3-read: config") || !strings.Contains(errb, tc.want) {
				t.Fatalf("exit %d: %s", code, errb)
			}
		})
	}
}

// The config's region is used: here the environment has none.
func TestConfigRegion(t *testing.T) {
	s3fake.New(t, map[string]string{"b/a": "abc"})
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	code, out, errb := runRead(t, `{"bucket":"b","key":"a","region":"eu-west-1"}`)
	if code != 0 || out != "abc" {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

func TestNoRegion(t *testing.T) {
	s3fake.New(t, map[string]string{"b/a": "a\n"})
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	code, _, errb := runRead(t, `{"bucket":"b","key":"a"}`)
	if code != 1 || errb != "s3-read: config: region is required (or set AWS_REGION)\n" {
		t.Fatalf("exit %d: %q", code, errb)
	}
}
