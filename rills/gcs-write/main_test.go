package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"runnel.stream/runnel/rills/internal/gcsfake"
	"runnel.stream/runnel/rills/internal/rilltest"
)

func runWrite(t *testing.T, ctx context.Context, cfg string, in []byte) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(ctx, rilltest.Config(t, cfg), bytes.NewReader(in), &out, &errb)
	return code, out.String(), errb.String()
}

func TestWrite(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/.keep": ""})
	in := []byte("{\"n\":1}\n{\"n\":2}\n")
	code, out, errb := runWrite(t, context.Background(), `{"bucket":"b","object":"out/rows.ndjson","contentType":"application/x-ndjson"}`, in)
	if code != 0 || out != "" {
		t.Fatalf("exit %d, stdout %q: %s", code, out, errb)
	}
	o := g.Get("b", "out/rows.ndjson")
	if o == nil || !bytes.Equal(o.Data, in) || o.ContentType != "application/x-ndjson" {
		t.Fatalf("object %+v", o)
	}
	if !strings.Contains(errb, "gs://b/out/rows.ndjson") {
		t.Fatalf("stderr %q", errb)
	}
}

func TestWriteLargeInChunks(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/.keep": ""})
	in := bytes.Repeat([]byte("0123456789abcdef"), 1<<17) // 2 MiB
	code, _, errb := runWrite(t, context.Background(), `{"bucket":"b","object":"big","chunkSizeMiB":1}`, in)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	if o := g.Get("b", "big"); o == nil || !bytes.Equal(o.Data, in) {
		t.Fatal("object differs")
	}
}

func TestStopWritesNothing(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/.keep": ""})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	code, _, errb := runWrite(t, ctx, `{"bucket":"b","object":"x"}`, []byte("a\n"))
	if code != 0 || g.Get("b", "x") != nil || !strings.Contains(errb, "not written") {
		t.Fatalf("exit %d, stderr %s", code, errb)
	}
}

func TestBadConfig(t *testing.T) {
	gcsfake.New(t, nil)
	for name, cfg := range map[string]string{
		"no bucket":   `{"object":"a"}`,
		"no object":   `{"bucket":"b"}`,
		"bad chunk":   `{"bucket":"b","object":"a","chunkSizeMiB":-1}`,
		"unknown key": `{"bucket":"b","object":"a","content":"x"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if code, _, errb := runWrite(t, context.Background(), cfg, nil); code != 1 {
				t.Fatalf("exit %d: %s", code, errb)
			}
		})
	}
}

func TestLateStopAfterWriteIsWritten(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/.keep": ""})
	ctx, cancel := context.WithCancel(context.Background())
	// The upload completes; a stop that comes right after must not say
	// the object was not written.
	afterClose = cancel
	defer func() { afterClose = func() {} }()
	code, _, errb := runWrite(t, ctx, `{"bucket":"b","object":"x"}`, []byte("a\n"))
	if code != 0 || g.Get("b", "x") == nil || strings.Contains(errb, "not written") || !strings.Contains(errb, "wrote 2 bytes") {
		t.Fatalf("exit %d: %s", code, errb)
	}
}
