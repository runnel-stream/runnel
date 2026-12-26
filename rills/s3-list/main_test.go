package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"runnel.stream/runnel/rills/internal/rilltest"
	"runnel.stream/runnel/rills/internal/s3fake"
)

func runList(t *testing.T, cfg string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(t.Context(), rilltest.Config(t, cfg), &out, &errb)
	return code, out.String(), errb.String()
}

// objectRow is the row of an object of bucket b holding "abc".
func objectRow(key string) string {
	return `{"bucket":"b","key":"` + key + `","url":"s3://b/` + key + `","size":3,"etag":"900150983cd24fb0d6963f7d28e17f72",` +
		`"lastModified":"2026-12-10T12:00:00Z","storageClass":"STANDARD"}` + "\n"
}

func prefixRow(prefix string) string {
	return `{"bucket":"b","prefix":"` + prefix + `","url":"s3://b/` + prefix + `"}` + "\n"
}

func rows(row func(string) string, names ...string) string {
	var b strings.Builder
	for _, n := range names {
		b.WriteString(row(n))
	}
	return b.String()
}

// The fake's pages hold two entries.
func TestList(t *testing.T) {
	objects := map[string]string{"empty/": ""}
	for _, k := range []string{"in/a.csv", "in/b.csv", "in/2026/1", "in/2026/2", "in/2026/3", "in/2027/1", "in/z",
		"out/x", "/lead", "a b", "a%2Fb", "a+b", "a<&>b", "ü"} {
		objects["b/"+k] = "abc"
	}
	s3fake.New(t, objects)
	for name, tc := range map[string]struct{ cfg, want, log string }{
		"prefix": {`{"bucket":"b","prefix":"in/"}`,
			rows(objectRow, "in/2026/1", "in/2026/2", "in/2026/3", "in/2027/1", "in/a.csv", "in/b.csv", "in/z"),
			"7 rows from s3://b/in/"},
		// Rows of both kinds, in key order across pages, each prefix once.
		"delimiter": {`{"bucket":"b","prefix":"in/","delimiter":"/"}`,
			rows(prefixRow, "in/2026/", "in/2027/") + rows(objectRow, "in/a.csv", "in/b.csv", "in/z"),
			"5 rows from s3://b/in/"},
		"whole bucket": {`{"bucket":"b","region":"eu-west-1"}`,
			rows(objectRow, "/lead", "a b", "a%2Fb", "a+b", "a<&>b", "in/2026/1", "in/2026/2", "in/2026/3", "in/2027/1",
				"in/a.csv", "in/b.csv", "in/z", "out/x", "ü"),
			"14 rows from s3://b/"},
		"whole bucket, delimiter": {`{"bucket":"b","delimiter":"/"}`,
			rows(prefixRow, "/") + rows(objectRow, "a b", "a%2Fb", "a+b", "a<&>b") + rows(prefixRow, "in/", "out/") + rows(objectRow, "ü"),
			"8 rows from s3://b/"},
		"odd prefix":        {`{"bucket":"b","prefix":"a%"}`, objectRow("a%2Fb"), "1 rows from s3://b/a%"},
		"nothing under it":  {`{"bucket":"b","prefix":"none/"}`, "", "0 rows from s3://b/none/"},
		"empty bucket":      {`{"bucket":"empty"}`, "", "0 rows from s3://empty/"},
		"empty, delimiter":  {`{"bucket":"empty","delimiter":"/"}`, "", "0 rows from s3://empty/"},
		"longer delimiter":  {`{"bucket":"b","prefix":"in/","delimiter":"26/"}`, rows(prefixRow, "in/2026/") + rows(objectRow, "in/2027/1", "in/a.csv", "in/b.csv", "in/z"), "5 rows from s3://b/in/"},
		"prefix is the key": {`{"bucket":"b","prefix":"in/z"}`, objectRow("in/z"), "1 rows from s3://b/in/z"},
	} {
		t.Run(name, func(t *testing.T) {
			code, out, errb := runList(t, tc.cfg)
			if code != 0 || out != tc.want || errb != "s3-list: "+tc.log+"\n" {
				t.Fatalf("exit %d, stderr %q, stdout\n%swant\n%s", code, errb, out, tc.want)
			}
		})
	}
}

// Keys XML cannot carry are listed too, as JSON strings.
func TestOddKeys(t *testing.T) {
	objects := map[string]string{}
	for _, k := range []string{"\x01", "\n", " ", "%41", "+", "d\n+/1"} {
		objects["b/p%/"+k] = "abc"
	}
	s3fake.New(t, objects)
	code, out, errb := runList(t, `{"bucket":"b","prefix":"p%/","delimiter":"/"}`)
	want := rows(objectRow, `p%/\u0001`, `p%/\n`, "p%/ ", "p%/%41", "p%/+") + prefixRow(`p%/d\n+/`)
	if code != 0 || out != want {
		t.Fatalf("exit %d, stderr %q, stdout\n%swant\n%s", code, errb, out, want)
	}
}

// Objects and prefixes are merged by their keys, not by the encoded form
// S3 lists them in: encoded, "a b/" is "a+b/" and sorts after "a%2Bb".
func TestMergedByDecodedKeys(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/a b/1": "abc", "b/a+b": "abc", "b/a,b/1": "abc", "b/a-b": "abc"})
	f.PageSize = 1000
	code, out, errb := runList(t, `{"bucket":"b","delimiter":"/"}`)
	want := prefixRow("a b/") + objectRow("a+b") + prefixRow("a,b/") + objectRow("a-b")
	if code != 0 || out != want {
		t.Fatalf("exit %d, stderr %q, stdout\n%swant\n%s", code, errb, out, want)
	}
}

// Within one page S3 gives objects and common prefixes apart: the rows are
// in key order all the same.
func TestOnePageInKeyOrder(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/a": "abc", "b/b/1": "abc", "b/c": "abc", "b/d/1": "abc", "b/e/1": "abc"})
	f.PageSize = 1000
	code, out, errb := runList(t, `{"bucket":"b","delimiter":"/"}`)
	want := objectRow("a") + prefixRow("b/") + objectRow("c") + rows(prefixRow, "d/", "e/")
	if code != 0 || out != want {
		t.Fatalf("exit %d, stderr %q, stdout\n%swant\n%s", code, errb, out, want)
	}
}

// Folder placeholders are objects and are listed, as gcs-list does.
func TestPlaceholdersAreListed(t *testing.T) {
	s3fake.New(t, map[string]string{"b/in/": "abc", "b/in/a": "abc", "b/in/sub/": "abc"})
	for cfg, want := range map[string]string{
		`{"bucket":"b","prefix":"in/"}`:                 rows(objectRow, "in/", "in/a", "in/sub/"),
		`{"bucket":"b","prefix":"in/","delimiter":"/"}`: rows(objectRow, "in/", "in/a") + prefixRow("in/sub/"),
	} {
		if code, out, errb := runList(t, cfg); code != 0 || out != want {
			t.Fatalf("%s: exit %d, stderr %q, stdout\n%s", cfg, code, errb, out)
		}
	}
}

// S3 may give no storage class; times are written in UTC.
func TestNoStorageClass(t *testing.T) {
	s3fake.New(t, nil)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		io.WriteString(w, `<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>a</Key>`+
			`<LastModified>2026-12-10T14:00:00+02:00</LastModified><ETag>&quot;e-2&quot;</ETag><Size>6000000000</Size></Contents></ListBucketResult>`)
	}))
	defer srv.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	code, out, errb := runList(t, `{"bucket":"b"}`)
	want := `{"bucket":"b","key":"a","url":"s3://b/a","size":6000000000,"etag":"e-2","lastModified":"2026-12-10T12:00:00Z"}` + "\n"
	if code != 0 || out != want {
		t.Fatalf("exit %d, stderr %q, stdout %s", code, errb, out)
	}
}

// writeFunc is called with each write.
type writeFunc func(p []byte) (int, error)

func (f writeFunc) Write(p []byte) (int, error) { return f(p) }

// A page's rows leave before the next page is asked for: a listing refused
// from the first write on ends after one page, with exit 1.
func TestRowsLeaveByPage(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/a": "abc", "b/b": "abc", "b/c": "abc"})
	var out, errb bytes.Buffer
	code := run(t.Context(), rilltest.Config(t, `{"bucket":"b"}`), writeFunc(func(p []byte) (int, error) {
		f.Deny("ListObjectsV2")
		return out.Write(p)
	}), &errb)
	if code != 1 || out.String() != rows(objectRow, "a", "b") || !strings.HasPrefix(errb.String(), "s3-list: listing s3://b/: AccessDenied: ") {
		t.Fatalf("exit %d, stderr %q, stdout\n%s", code, errb.String(), out.String())
	}
}

func TestWriteErrorFails(t *testing.T) {
	s3fake.New(t, map[string]string{"b/a": "abc"})
	var errb bytes.Buffer
	code := run(t.Context(), rilltest.Config(t, `{"bucket":"b"}`), writeFunc(func([]byte) (int, error) {
		return 0, io.ErrClosedPipe
	}), &errb)
	if code != 1 || !strings.HasPrefix(errb.String(), "s3-list: writing: ") {
		t.Fatalf("exit %d, stderr %q", code, errb.String())
	}
}

// A line end in the prefix does not start a log line of its own.
func TestPrefixInLogs(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	cfg := `{"bucket":"b","prefix":"p\ns3-list: forged"}`
	code, _, errb := runList(t, cfg)
	if want := "s3-list: 0 rows from " + `"s3://b/p\ns3-list: forged"` + "\n"; code != 0 || errb != want {
		t.Fatalf("exit %d, stderr %q", code, errb)
	}
	f.Deny("ListObjectsV2")
	code, _, errb = runList(t, cfg)
	if want := "s3-list: listing " + `"s3://b/p\ns3-list: forged": AccessDenied: `; code != 1 || !strings.HasPrefix(errb, want) || strings.Count(errb, "\n") != 1 {
		t.Fatalf("exit %d, stderr %q", code, errb)
	}
}

func TestMissingBucketFails(t *testing.T) {
	s3fake.New(t, map[string]string{"b/a": "abc"})
	code, out, errb := runList(t, `{"bucket":"nope","prefix":"p/"}`)
	if code != 1 || out != "" || errb != "s3-list: listing s3://nope/p/: NoSuchBucket: no such bucket\n" {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

func TestAccessDenied(t *testing.T) {
	s3fake.New(t, map[string]string{"b/a": "abc"}).Deny("ListObjectsV2")
	code, out, errb := runList(t, `{"bucket":"b","prefix":"in/"}`)
	if code != 1 || out != "" || !strings.HasPrefix(errb, "s3-list: listing s3://b/in/: AccessDenied: ") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
	for _, bad := range []string{s3fake.RequestID, s3fake.HostID, s3fake.AccessKeyID, s3fake.SecretAccessKey} {
		if strings.Contains(errb, bad) {
			t.Fatalf("stderr %q contains %q", errb, bad)
		}
	}
}

func TestStoppedExitsZero(t *testing.T) {
	s3fake.New(t, map[string]string{"b/a": "abc"})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var out, errb bytes.Buffer
	if code := run(ctx, rilltest.Config(t, `{"bucket":"b"}`), &out, &errb); code != 0 || out.Len() != 0 || errb.Len() != 0 {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out.String(), errb.String())
	}
}

func TestBadConfig(t *testing.T) {
	s3fake.New(t, nil)
	for name, tc := range map[string]struct{ cfg, want string }{
		"no bucket":   {`{"prefix":"a"}`, "bucket is required"},
		"unknown key": {`{"bucket":"b","prefx":"a"}`, `"prefx"`},
	} {
		t.Run(name, func(t *testing.T) {
			if code, _, errb := runList(t, tc.cfg); code != 1 || !strings.HasPrefix(errb, "s3-list: config") || !strings.Contains(errb, tc.want) {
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
	code, out, errb := runList(t, `{"bucket":"b","region":"eu-west-1"}`)
	if code != 0 || out != objectRow("a") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

func TestNoRegion(t *testing.T) {
	s3fake.New(t, map[string]string{"b/a": "abc"})
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	code, _, errb := runList(t, `{"bucket":"b"}`)
	if code != 1 || errb != "s3-list: config: region is required (or set AWS_REGION)\n" {
		t.Fatalf("exit %d: %q", code, errb)
	}
}
