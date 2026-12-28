package rill

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadConfigMissingFileIsEmpty(t *testing.T) {
	var c struct{ A int }
	if err := ReadConfig(filepath.Join(t.TempDir(), "none.json"), &c); err != nil {
		t.Fatalf("missing config: %v", err)
	}
}

func TestReadConfigUnknownField(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.json")
	os.WriteFile(p, []byte(`{"a":1,"b":2}`), 0o600)
	var c struct {
		A int `json:"a"`
	}
	err := ReadConfig(p, &c)
	if err == nil || !strings.Contains(err.Error(), `"b"`) {
		t.Fatalf("want unknown field b refused, got %v", err)
	}
}

func TestRouterCoalescesRuns(t *testing.T) {
	var out, ctl bytes.Buffer
	r := NewRouter(&out, &ctl)
	for _, p := range []string{"a", "a", "b", "a"} {
		if err := r.Write(p, []byte(p+"\n")); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Flush(); err != nil {
		t.Fatal(err)
	}
	if out.String() != "a\na\nb\na\n" {
		t.Fatalf("stdout %q", out.String())
	}
	want := `{"runnel":"route","port":"a","lines":2}
{"runnel":"route","port":"b","lines":1}
{"runnel":"route","port":"a","lines":1}
`
	if ctl.String() != want {
		t.Fatalf("control\n%s\nwant\n%s", ctl.String(), want)
	}
}

func TestLinesFlushesBeforeBlockingRead(t *testing.T) {
	pr, pw := io.Pipe()
	var got []string
	flushes := make(chan int, 10)
	done := make(chan error, 1)
	go func() {
		done <- Lines(context.Background(), pr, func() error {
			flushes <- len(got)
			return nil
		}, func(line []byte) error {
			got = append(got, string(line))
			return nil
		})
	}()
	<-flushes // before the first read
	pw.Write([]byte("a\nb\n"))
	if n := <-flushes; n != 2 {
		t.Fatalf("flush after %d lines, want 2", n)
	}
	pw.Write([]byte("c"))
	pw.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, "") != "a\nb\nc\n" {
		t.Fatalf("lines %q", got)
	}
}

func TestLinesStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	n := 0
	err := Lines(ctx, strings.NewReader("1\n2\n3\n"), func() error { return nil }, func([]byte) error {
		n++
		cancel()
		return nil
	})
	if err != nil || n != 1 {
		t.Fatalf("err %v, %d lines", err, n)
	}
}

func TestMarshalKeepsHTML(t *testing.T) {
	b, err := Marshal(map[string]string{"a": "<b>&"})
	if err != nil || string(b) != `{"a":"<b>&"}` {
		t.Fatalf("%s %v", b, err)
	}
}

func TestCleanEnv(t *testing.T) {
	clean, dropped := cleanEnv([]string{"PATH=/bin", "GODEBUG=http2debug=2", "SSL_CERT_FILE=/x", "GODEBUGX=1", "SSL_CERT_DIR=", "GOTRACEBACK=crash", "HOME=/h"})
	if got := strings.Join(clean, " "); got != "PATH=/bin GODEBUGX=1 HOME=/h" {
		t.Errorf("clean: %s", got)
	}
	if got := strings.Join(dropped, " "); got != "GODEBUG SSL_CERT_FILE SSL_CERT_DIR GOTRACEBACK" {
		t.Errorf("dropped: %s", got)
	}
	if clean, dropped := cleanEnv([]string{"PATH=/bin"}); len(clean) != 1 || dropped != nil {
		t.Errorf("nothing to drop: %v %v", clean, dropped)
	}
}

// TestCleanStartStartsAgain runs this test binary as a rill would start:
// with GODEBUG set it must come up a second time without it.
func TestCleanStartStartsAgain(t *testing.T) {
	if os.Getenv("RILL_CLEANSTART_CHILD") == "1" {
		CleanStart()
		fmt.Printf("GODEBUG=%q SSL_CERT_FILE=%q KEPT=%q\n", os.Getenv("GODEBUG"), os.Getenv("SSL_CERT_FILE"), os.Getenv("KEPT"))
		os.Exit(0)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestCleanStartStartsAgain$")
	cmd.Env = append(os.Environ(), "RILL_CLEANSTART_CHILD=1", "GODEBUG=http2debug=2", "SSL_CERT_FILE=/x", "KEPT=yes")
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), `GODEBUG="" SSL_CERT_FILE="" KEPT="yes"`) {
		t.Fatalf("%v: %s", err, out)
	}
}

// TestStaticCredentialRillsStartClean keeps CleanStart the first statement
// of main in every rill whose descriptor takes a static credential.
func TestStaticCredentialRillsStartClean(t *testing.T) {
	descriptors, err := filepath.Glob("../../*/descriptor.json")
	if err != nil || len(descriptors) < 30 {
		t.Fatalf("%d descriptors: %v", len(descriptors), err)
	}
	checked := 0
	for _, d := range descriptors {
		b, err := os.ReadFile(d)
		if err != nil {
			t.Fatal(err)
		}
		var desc struct {
			Needs []struct {
				Kind string `json:"kind"`
			} `json:"needs"`
		}
		if err := json.Unmarshal(b, &desc); err != nil {
			t.Fatalf("%s: %v", d, err)
		}
		static := false
		for _, n := range desc.Needs {
			static = static || n.Kind == "static"
		}
		if !static {
			continue
		}
		checked++
		src, err := os.ReadFile(filepath.Join(filepath.Dir(d), "main.go"))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(src), "func main() {\n\trill.CleanStart()\n") {
			t.Errorf("%s takes a static credential, and rill.CleanStart() is not the first statement of its main", filepath.Dir(d))
		}
	}
	if checked < 12 {
		t.Errorf("only %d rills with a static credential were found", checked)
	}
}
