package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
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

func runRead(t *testing.T, s *zipfake.Server, cfg, creds string) (int, string, string) {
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

// random is incompressible content.
func random(n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(1)).Read(b)
	return b
}

func lastLine(s string) string {
	l := strings.Split(strings.TrimSuffix(s, "\n"), "\n")
	return l[len(l)-1]
}

func TestOneMember(t *testing.T) {
	b := bytes.Repeat([]byte("deflate me "), 1000)
	s := zipfake.New(t,
		zipfake.File{Name: "a.txt", Content: []byte("first")},
		zipfake.File{Name: "dir/b.txt", Content: b, Method: zip.Deflate})
	code, out, errb := runRead(t, s, urlConfig(s, `,"member":"dir/b.txt"`), t.TempDir())
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	if out != string(b) {
		t.Fatalf("content %d bytes, want %d", len(out), len(b))
	}
	lines := strings.Split(strings.TrimSuffix(errb, "\n"), "\n")
	if len(lines) < 2 || lines[len(lines)-2] != fmt.Sprintf("zip-read: dir/b.txt: %d bytes", len(b)) {
		t.Fatalf("log %q", errb)
	}
	total := regexp.MustCompile(`^zip-read: 1 files, ` + fmt.Sprint(len(b)) + ` bytes from ` + regexp.QuoteMeta(s.URL) + ` \([1-9][0-9]* requests, [1-9][0-9]* bytes read\)$`)
	if !total.MatchString(lastLine(errb)) {
		t.Fatalf("log %q", errb)
	}
}

func TestMembersInOrder(t *testing.T) {
	a, b, c := []byte("alpha\n"), bytes.Repeat([]byte("beta "), 500), []byte("gamma, no line end")
	s := zipfake.New(t,
		zipfake.File{Name: "a", Content: a},
		zipfake.File{Name: "b", Content: b, Method: zip.Deflate},
		zipfake.File{Name: "c", Content: c},
		zipfake.File{Name: "empty"})
	code, out, errb := runRead(t, s, urlConfig(s, `,"members":["c","empty","a","b","a"]`), t.TempDir())
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	want := string(c) + string(a) + string(b) + string(a)
	if out != want {
		t.Fatalf("content %q, want %q", out, want)
	}
	if !strings.HasPrefix(lastLine(errb), fmt.Sprintf("zip-read: 5 files, %d bytes from ", len(want))) {
		t.Fatalf("log %q", errb)
	}
}

func TestBothOrNeitherIsConfigError(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a", Content: []byte("x")})
	for name, cfg := range map[string]string{
		"neither":        urlConfig(s, ""),
		"both":           urlConfig(s, `,"member":"a","members":["a"]`),
		"empty list":     urlConfig(s, `,"members":[]`),
		"empty name":     urlConfig(s, `,"members":["a",""]`),
		"empty member":   urlConfig(s, `,"member":""`),
		"no url":         `{"member":"a"}`,
		"not http":       `{"url":"ftp://host/a.zip","member":"a"}`,
		"unknown key":    urlConfig(s, `,"membr":"a"`),
		"range header":   urlConfig(s, `,"member":"a","headers":{"Range":"bytes=0-"}`),
		"auth over http": `{"url":"http://host/a.zip","member":"a","auth":{"credential":"c","type":"bearer"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			code, out, errb := runRead(t, s, cfg, t.TempDir())
			if code != 1 || out != "" || !strings.HasPrefix(errb, "zip-read: config") {
				t.Fatalf("exit %d, out %q: %s", code, out, errb)
			}
		})
	}
	if n := s.Requests(); n != 0 {
		t.Fatalf("%d requests with a bad config", n)
	}
}

func TestMissingMemberFailsBeforeWriting(t *testing.T) {
	s := zipfake.New(t,
		zipfake.File{Name: "a", Content: []byte("first")},
		zipfake.File{Name: "dir/"},
		zipfake.File{Name: "locked", Content: []byte("secret"), Encrypted: true},
		zipfake.File{Name: "odd", Content: []byte("odd"), Method: 99})
	for name, want := range map[string]string{
		"nope":   "nope: no such file in the zip",
		"dir/":   "dir/ is a directory",
		"locked": "locked is encrypted",
		"odd":    "odd uses compression method other:99",
	} {
		t.Run(name, func(t *testing.T) {
			code, out, errb := runRead(t, s, urlConfig(s, fmt.Sprintf(`,"members":["a",%q]`, name)), t.TempDir())
			if code != 1 || out != "" || !strings.Contains(errb, want) {
				t.Fatalf("exit %d, out %q: %s", code, out, errb)
			}
		})
	}
}

func TestWrongCRCFails(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "bad.bin", Content: []byte("content"), BadCRC: true})
	code, _, errb := runRead(t, s, urlConfig(s, `,"member":"bad.bin"`), t.TempDir())
	if code != 1 || !strings.Contains(errb, "zip-read: bad.bin: ") || !strings.Contains(errb, "CRC-32") {
		t.Fatalf("exit %d: %s", code, errb)
	}
}

func TestResumesAfterBreak(t *testing.T) {
	big := random(3 << 20)
	s := zipfake.New(t, zipfake.File{Name: "big.bin", Content: big, Method: zip.Deflate})
	s.BreakAfter = 1 << 20 // the index is read in 1 MiB blocks: only the file's body is cut
	code, out, errb := runRead(t, s, urlConfig(s, `,"member":"big.bin"`), t.TempDir())
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	if !bytes.Equal([]byte(out), big) {
		t.Fatalf("content differs: %d bytes, want %d", len(out), len(big))
	}
	if !strings.Contains(errb, "resuming") {
		t.Errorf("the stream did not break and resume; stderr:\n%s", errb)
	}
}

func TestAuthOnlyToOwnHost(t *testing.T) {
	s := zipfake.New(t, zipfake.File{Name: "a", Content: []byte("x")})
	s.RedirectVia = true
	creds := t.TempDir()
	os.MkdirAll(filepath.Join(creds, "zips"), 0o755)
	os.WriteFile(filepath.Join(creds, "zips", "token"), []byte("tok\n"), 0o600)
	code, out, errb := runRead(t, s, urlConfig(s, `,"member":"a","auth":{"credential":"zips","type":"bearer"},"headers":{"X-Trace":"1"}`), creds)
	if code != 0 || out != "x" {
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
	if d.Name != "zip-read" || d.Version != "0.1.1" || d.Title == "" || d.Description == "" || d.Docs == "" {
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
		`{"url":"https://host/a.zip","member":"dir/clip.mp4"}`,
		`{"url":"https://host/a.zip","members":["a","b"],"headers":{"Accept":"*/*"},"auth":{"credential":"zips","type":"bearer"}}`,
		`{"url":"https://host/a.zip","member":"a","auth":{"credential":"zips","type":"header","header":"X-Api-Key","key":"api"}}`,
	} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(cfg)); err != nil || len(errs) != 0 {
			t.Errorf("config %s: %v %v", cfg, err, errs)
		}
	}
	for _, cfg := range []string{`{}`, `{"url":"ftp://host/a.zip","member":"a"}`, `{"url":"https://host/a.zip","membr":"a"}`,
		`{"url":"https://host/a.zip","members":[""]}`} {
		if errs, err := params.ValidateConfig(d.ConfigSchema, []byte(cfg)); err == nil && len(errs) == 0 {
			t.Errorf("config %s: want refused", cfg)
		}
	}
}
