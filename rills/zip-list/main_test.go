package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/rills/internal/rilltest"
	"runnel.stream/runnel/rills/internal/zipfake"
)

func runList(t *testing.T, s *zipfake.Server, cfg, creds string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	o := options{configPath: rilltest.Config(t, cfg), credentialsDir: creds,
		transport: s.Transport(), retryWait: time.Millisecond}
	code := run(context.Background(), o, &out, &errb)
	return code, out.String(), errb.String()
}

func urlConfig(s *zipfake.Server, extra string) string {
	return fmt.Sprintf(`{"url":%q%s}`, s.URL, extra)
}

func names(t *testing.T, out string) []string {
	t.Helper()
	var n []string
	for _, l := range strings.Split(strings.TrimSuffix(out, "\n"), "\n") {
		if l == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("row %q: %v", l, err)
		}
		n = append(n, m["name"].(string))
	}
	return n
}

// TestRows serves an archive written by zip.Writer, since zipfake's
// writes no modification time.
func TestRows(t *testing.T) {
	a := []byte("hello, zip")
	b := bytes.Repeat([]byte("deflate me "), 100)
	// An extended timestamp in another zone: rows give it in UTC.
	mod := time.Date(2026, 1, 2, 5, 4, 6, 0, time.FixedZone("", 2*3600))
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, f := range []struct {
		name    string
		content []byte
		method  uint16
	}{{"a.txt", a, zip.Store}, {"dir/", nil, zip.Store}, {"dir/b.bin", b, zip.Deflate}} {
		w, err := zw.CreateHeader(&zip.FileHeader{Name: f.name, Method: f.method, Modified: mod})
		if err != nil {
			t.Fatal(err)
		}
		w.Write(f.content)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	s := zipfake.New(t)
	s.Zip = buf.Bytes()

	code, out, errb := runList(t, s, urlConfig(s, ""), t.TempDir())
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	r, err := zip.NewReader(bytes.NewReader(s.Zip), int64(len(s.Zip)))
	if err != nil {
		t.Fatal(err)
	}
	bc := r.File[2].CompressedSize64
	if bc >= uint64(len(b)) {
		t.Fatalf("compressed size %d is not below %d", bc, len(b))
	}
	want := fmt.Sprintf(`{"url":%q,"name":"a.txt","size":%d,"compressedSize":%d,"method":"store","crc32":"%08x","modified":"2026-01-02T03:04:06Z"}`+"\n"+
		`{"url":%q,"name":"dir/b.bin","size":%d,"compressedSize":%d,"method":"deflate","crc32":"%08x","modified":"2026-01-02T03:04:06Z"}`+"\n",
		s.URL, len(a), len(a), crc32.ChecksumIEEE(a),
		s.URL, len(b), bc, crc32.ChecksumIEEE(b))
	if out != want {
		t.Fatalf("rows\n%s\nwant\n%s", out, want)
	}
	lines := strings.Split(strings.TrimSuffix(errb, "\n"), "\n")
	last := regexp.MustCompile(`^zip-list: 2 rows from ` + regexp.QuoteMeta(s.URL) + ` \([1-9][0-9]* requests, [1-9][0-9]* bytes read\)$`)
	if !last.MatchString(lines[len(lines)-1]) {
		t.Fatalf("log %q", errb)
	}
}

func TestURLAsGivenAndLogWithoutQuery(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a", Content: []byte("x")})
	u := s.URL + "?sig=secret"
	code, out, errb := runList(t, s, fmt.Sprintf(`{"url":%q}`, u), t.TempDir())
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(out), &m); err != nil || m["url"] != u {
		t.Fatalf("row %q: %v", out, err)
	}
	if strings.Contains(errb, "secret") {
		t.Fatalf("log holds the query: %q", errb)
	}
}

func TestMatch(t *testing.T) {
	s := zipfake.New(t,
		zipfake.File{Name: "a.mp4", Content: []byte("1")},
		zipfake.File{Name: "a.txt", Content: []byte("2")},
		zipfake.File{Name: "dir/"},
		zipfake.File{Name: "dir/b.mp4", Content: []byte("3")},
		zipfake.File{Name: "dir/sub/c.mp4", Content: []byte("4")})
	for pattern, want := range map[string][]string{
		"*.mp4": {"a.mp4"},
		"dir/*": {"dir/b.mp4"},
		"*/*":   {"dir/b.mp4"},
	} {
		t.Run(pattern, func(t *testing.T) {
			code, out, errb := runList(t, s, urlConfig(s, fmt.Sprintf(`,"match":%q`, pattern)), t.TempDir())
			if code != 0 {
				t.Fatalf("exit %d: %s", code, errb)
			}
			if got := names(t, out); strings.Join(got, ",") != strings.Join(want, ",") {
				t.Fatalf("names %v, want %v", got, want)
			}
		})
	}
}

func TestBadPatternIsConfigError(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a", Content: []byte("x")})
	code, out, errb := runList(t, s, urlConfig(s, `,"match":"[a-"`), t.TempDir())
	if code != 1 || out != "" || !strings.Contains(errb, "config: match") {
		t.Fatalf("exit %d, out %q: %s", code, out, errb)
	}
	if n := s.Requests(); n != 0 {
		t.Fatalf("%d requests before the config was checked", n)
	}
}

func TestMissingURL(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a", Content: []byte("x")})
	for name, cfg := range map[string]string{
		"no url":      `{}`,
		"not http":    `{"url":"ftp://host/a.zip"}`,
		"unknown key": urlConfig(s, `,"mtach":"*"`),
		"range":       urlConfig(s, `,"headers":{"Range":"bytes=0-"}`),
		"auth http":   `{"url":"http://host/a.zip","auth":{"credential":"c","type":"bearer"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			code, _, errb := runList(t, s, cfg, t.TempDir())
			if code != 1 || !strings.HasPrefix(errb, "zip-list: config") {
				t.Fatalf("exit %d: %s", code, errb)
			}
		})
	}
	if n := s.Requests(); n != 0 {
		t.Fatalf("%d requests with a bad config", n)
	}
}

func TestServerWithoutRangeExits1(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a", Content: bytes.Repeat([]byte("x"), 1<<20)})
	s.NoRange = true
	code, out, errb := runList(t, s, urlConfig(s, ""), t.TempDir())
	if code != 1 || out != "" || !strings.Contains(errb, "range") {
		t.Fatalf("exit %d, out %q: %s", code, out, errb)
	}
	if n := s.NoRangeBodyRead(); n > 64<<10 {
		t.Fatalf("read %d bytes of a body sent without Range", n)
	}
}

func TestAuthOnlyToOwnHost(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a", Content: []byte("x")})
	s.RedirectVia = true
	creds := t.TempDir()
	os.MkdirAll(filepath.Join(creds, "zips"), 0o755)
	os.WriteFile(filepath.Join(creds, "zips", "token"), []byte("tok\n"), 0o600)
	code, out, errb := runList(t, s, urlConfig(s, `,"auth":{"credential":"zips","type":"bearer"},"headers":{"X-Trace":"1"}`), creds)
	if code != 0 || len(names(t, out)) != 1 {
		t.Fatalf("exit %d, out %q: %s", code, out, errb)
	}
	if !s.SeenAuthOn(s.Host()) || !s.SeenHeaderOn(s.Host(), "X-Trace") {
		t.Fatal("auth or header did not reach the configured host")
	}
	if s.SeenAuthOn(s.StorageHost()) || s.SeenHeaderOn(s.StorageHost(), "X-Trace") {
		t.Fatal("auth or header reached the storage host")
	}
	if strings.Contains(errb, "tok") {
		t.Fatalf("log holds the token: %q", errb)
	}
}

func TestDescriptor(t *testing.T) {
	b, err := os.ReadFile("descriptor.json")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, b); err != nil {
		t.Fatal(err)
	}
	d, err := pipeline.ParseDescriptor(buf.String())
	if err != nil {
		t.Fatal(err)
	}
	if d.Name != "zip-list" || d.Version != "0.1.0" || d.Title == "" || d.Description == "" || d.Docs == "" {
		t.Fatalf("descriptor %+v", d)
	}
	if err := params.CheckSchema(d.ConfigSchema); err != nil {
		t.Fatalf("configSchema: %v", err)
	}
	var s map[string]any
	if err := json.Unmarshal(d.ConfigSchema, &s); err != nil {
		t.Fatal(err)
	}
	var walk func(string, map[string]any)
	walk = func(base string, s map[string]any) {
		props, _ := s["properties"].(map[string]any)
		for k, v := range props {
			p, _ := v.(map[string]any)
			if title, _ := p["title"].(string); title == "" {
				t.Errorf("%s/%s: no title", base, k)
			}
			if desc, _ := p["description"].(string); desc == "" || strings.Contains(desc, "\n") {
				t.Errorf("%s/%s: description empty or more than one line", base, k)
			}
			if en, ok := p["enum"].([]any); ok {
				if titles, _ := p["x-enumTitles"].([]any); len(titles) != len(en) {
					t.Errorf("%s/%s: x-enumTitles must title every choice", base, k)
				}
			}
			walk(base+"/"+k, p)
		}
	}
	walk("", s)
	for _, cfg := range []string{
		`{"url":"https://host/a.zip"}`,
		`{"url":"https://host/a.zip","match":"*.mp4","headers":{"Accept":"*/*"},"auth":{"credential":"zips","type":"bearer"}}`,
		`{"url":"https://host/a.zip","auth":{"credential":"zips","type":"header","header":"X-Api-Key","key":"api"}}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(cfg)); err != nil || len(errs) != 0 {
			t.Errorf("config %s: %v %v", cfg, err, errs)
		}
	}
	for _, cfg := range []string{`{}`, `{"url":"ftp://host/a.zip"}`, `{"url":"https://host/a.zip","mtach":"*"}`} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(cfg)); err == nil && len(errs) == 0 {
			t.Errorf("config %s: want refused", cfg)
		}
	}
}
