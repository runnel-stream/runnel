package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func writeConfig(t *testing.T, s string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(p, []byte(s), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func routeLines(stderr string) []string {
	var out []string
	for _, l := range strings.Split(strings.TrimSpace(stderr), "\n") {
		if strings.HasPrefix(l, `{"runnel":"route"`) {
			out = append(out, l)
		}
	}
	return out
}

func TestRouterTwoRoutesAndDefault(t *testing.T) {
	cfg := writeConfig(t, `{"routes":[
		{"port":"big","filter":"row.n > 10"},
		{"port":"named","filter":"row.name === 'x'"}],
		"default":"rest"}`)
	in := `{"n":20,"name":"x"}
{"n":1,"name":"x"}
{"n":2,"name":"y"}
{"n":3,"name":"z"}
not json
{"n":11}
`
	var out, errb bytes.Buffer
	code := run(context.Background(), cfg, strings.NewReader(in), &out, &errb)
	if code != 0 {
		t.Fatalf("exit %d, stderr %s", code, errb.String())
	}
	if out.String() != in {
		t.Fatalf("stdout %q, want input unchanged", out.String())
	}
	want := []string{
		`{"runnel":"route","port":"big","lines":1}`,
		`{"runnel":"route","port":"named","lines":1}`,
		`{"runnel":"route","port":"rest","lines":3}`,
		`{"runnel":"route","port":"big","lines":1}`,
	}
	got := routeLines(errb.String())
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("route lines\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestRouterNoDefaultDropsUnmatched(t *testing.T) {
	cfg := writeConfig(t, `{"routes":[{"port":"a","filter":"row.ok"}]}`)
	var out, errb bytes.Buffer
	code := run(context.Background(), cfg, strings.NewReader("{\"ok\":true}\n{\"ok\":false}\n"), &out, &errb)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	if out.String() != "{\"ok\":true}\n" {
		t.Fatalf("stdout %q", out.String())
	}
	if got := routeLines(errb.String()); len(got) != 1 || got[0] != `{"runnel":"route","port":"a","lines":1}` {
		t.Fatalf("route lines %v", got)
	}
}

func TestRouterLastLineWithoutNewline(t *testing.T) {
	cfg := writeConfig(t, `{"routes":[{"port":"a","filter":"true"}]}`)
	var out, errb bytes.Buffer
	if code := run(context.Background(), cfg, strings.NewReader("1\n2"), &out, &errb); code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	if out.String() != "1\n2\n" {
		t.Fatalf("stdout %q", out.String())
	}
}

func TestRouterFilterThrowsFailsNamingRoute(t *testing.T) {
	cfg := writeConfig(t, `{"routes":[
		{"port":"a","filter":"row.n > 100"},
		{"port":"b","filter":"row.missing.deep"}],"default":"a"}`)
	var out, errb bytes.Buffer
	code := run(context.Background(), cfg, strings.NewReader("{\"n\":1}\n"), &out, &errb)
	if code != 1 {
		t.Fatalf("exit %d, want 1", code)
	}
	msg := errb.String()
	if !strings.Contains(msg, `routes[1]`) || !strings.Contains(msg, `"b"`) {
		t.Fatalf("stderr %q does not name the route", msg)
	}
}

func TestRouterBadConfig(t *testing.T) {
	for name, cfg := range map[string]string{
		"no routes":    `{}`,
		"bad port":     `{"routes":[{"port":"Bad Port","filter":"true"}]}`,
		"empty filter": `{"routes":[{"port":"a","filter":""}]}`,
		"syntax":       `{"routes":[{"port":"a","filter":"row.("}]}`,
		"bad default":  `{"routes":[{"port":"a","filter":"true"}],"default":"B!"}`,
		"unknown key":  `{"routes":[{"port":"a","filter":"true"}],"defualt":"b"}`,
	} {
		t.Run(name, func(t *testing.T) {
			var out, errb bytes.Buffer
			if code := run(context.Background(), writeConfig(t, cfg), strings.NewReader(""), &out, &errb); code != 1 {
				t.Fatalf("exit %d, want 1; stderr %s", code, errb.String())
			}
		})
	}
}

// syncBuffer is a bytes.Buffer safe to read while run writes it.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestRouterPassesRowsOnWhileStdinStaysOpen(t *testing.T) {
	cfg := writeConfig(t, `{"routes":[{"port":"a","filter":"true"}]}`)
	pr, pw := io.Pipe()
	var out, errb syncBuffer
	exit := make(chan int, 1)
	go func() { exit <- run(context.Background(), cfg, pr, &out, &errb) }()
	if _, err := pw.Write([]byte("{\"n\":1}\n")); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for out.String() != "{\"n\":1}\n" || !strings.Contains(errb.String(), `{"runnel":"route","port":"a","lines":1}`) {
		if time.Now().After(deadline) {
			t.Fatalf("row held back while stdin is open: stdout %q, stderr %q", out.String(), errb.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	pw.Close()
	if code := <-exit; code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
}

func TestRouterFilterTimeout(t *testing.T) {
	cfg := writeConfig(t, `{"routes":[
		{"port":"a","filter":"false"},
		{"port":"b","filter":"(function(){while(true){}})()"}],"timeoutMs":50}`)
	var out, errb bytes.Buffer
	start := time.Now()
	code := run(context.Background(), cfg, strings.NewReader("1\n"), &out, &errb)
	if code != 1 {
		t.Fatalf("exit %d, want 1", code)
	}
	if el := time.Since(start); el > 3*time.Second {
		t.Fatalf("took %v", el)
	}
	msg := errb.String()
	if !strings.Contains(msg, "routes[1]") || !strings.Contains(msg, `"b"`) || !strings.Contains(msg, "timed out") {
		t.Fatalf("stderr %q", msg)
	}
}

func TestRouterTimeoutDoesNotLeakToNextRow(t *testing.T) {
	// Fast filters on many rows under a short budget: the per-row timer is
	// reset for every row.
	cfg := writeConfig(t, `{"routes":[{"port":"a","filter":"true"}],"timeoutMs":20}`)
	var out, errb bytes.Buffer
	if code := run(context.Background(), cfg, strings.NewReader(strings.Repeat("1\n", 2000)), &out, &errb); code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
}

func TestRouterStopInterruptsFilter(t *testing.T) {
	cfg := writeConfig(t, `{"routes":[{"port":"a","filter":"(function(){while(true){}})()"}],"timeoutMs":60000}`)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	var out, errb bytes.Buffer
	exit := make(chan int, 1)
	go func() { exit <- run(ctx, cfg, strings.NewReader("1\n"), &out, &errb) }()
	select {
	case code := <-exit:
		if code != 0 {
			t.Fatalf("stopped router exit %d: %s", code, errb.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stop did not interrupt the filter")
	}
}
