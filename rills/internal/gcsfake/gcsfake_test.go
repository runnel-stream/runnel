package gcsfake_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"cloud.google.com/go/storage"

	"runnel.stream/runnel/rills/internal/gcsfake"
)

func client(t *testing.T) *storage.Client {
	t.Helper()
	c, err := storage.NewClient(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestDelete(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/k": "x", "b/other": "y"})
	o := client(t).Bucket("b").Object("k")
	if err := o.Delete(t.Context()); err != nil {
		t.Fatal(err)
	}
	if g.Get("b", "k") != nil || g.Get("b", "other") == nil {
		t.Error("the wrong object is gone")
	}
	if err := o.Delete(t.Context()); !errors.Is(err, storage.ErrObjectNotExist) {
		t.Errorf("a second time: %v", err)
	}
	if d, r := g.Requests("delete"), g.Requests("read"); d != 2 || r != 0 {
		t.Errorf("%d deletes and %d reads, want 2 and 0", d, r)
	}
}

// As with GCS, an upload whose body breaks off makes no object.
func TestBrokenUpload(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/k": "old"})
	c := client(t)
	c.SetRetry(storage.WithPolicy(storage.RetryNever))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w := c.Bucket("b").Object("k").NewWriter(ctx)
	w.ChunkSize = 0
	if _, err := io.WriteString(w, strings.Repeat("x", 1<<20)); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := w.Close(); err == nil {
		t.Error("no error")
	}
	g.Close() // waits for the request's end
	if o := g.Get("b", "k"); string(o.Data) != "old" {
		t.Errorf("the object is now %d bytes", len(o.Data))
	}
}
