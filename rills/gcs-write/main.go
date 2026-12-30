// Command gcs-write is the gcs-write rill: a sink that writes its whole
// input to one Google Cloud Storage object.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"runnel.stream/runnel/rills/internal/gcsx"
	"runnel.stream/runnel/rills/internal/rill"
)

type config struct {
	Bucket      string `json:"bucket"`
	Object      string `json:"object"`
	ContentType string `json:"contentType"`
	// ChunkSizeMiB is the size of each upload request; absent: the client's
	// default (16 MiB). A failed chunk is retried, so this much input is
	// held in memory.
	ChunkSizeMiB *int `json:"chunkSizeMiB"`
}

const maxChunkMiB = 256

// afterClose runs after a successful copy's Close (tests stop the node
// there).
var afterClose = func() {}

// limits bound the waiting for Google (tests make them small).
var limits = gcsx.DefaultLimits

func main() {
	// The author of the Pipeline sets the env: GODEBUG could make the
	// program print the credential it sends.
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, rill.ConfigPath, os.Stdin, os.Stdout, os.Stderr))
}

func run(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) int {
	if err := write(ctx, configPath, stdin, stderr); err != nil {
		fmt.Fprintf(stderr, "gcs-write: %v\n", err)
		return 1
	}
	return 0
}

func write(ctx context.Context, configPath string, stdin io.Reader, stderr io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	if cfg.Bucket == "" || cfg.Object == "" {
		return errors.New("config: bucket and object are required")
	}
	if c := cfg.ChunkSizeMiB; c != nil && (*c < 1 || *c > maxChunkMiB) {
		return fmt.Errorf("config: chunkSizeMiB is %d, want 1 to %d", *c, maxChunkMiB)
	}
	where := gcsx.LogURL(cfg.Bucket, cfg.Object)
	logf := func(format string, args ...any) { fmt.Fprintf(stderr, "gcs-write: "+format+"\n", args...) }
	logf("writing %s", where)
	client, err := gcsx.Open(ctx, "runnel-gcs-write", limits, logf)
	if err != nil && ctx.Err() != nil {
		logf("stopped before the end of the input: %s not written", where)
		return nil
	}
	if err != nil {
		return errors.New(gcsx.Explain(err))
	}
	defer client.Close()
	// The object is made only when Close succeeds; cancelling wctx
	// abandons the upload, so a stopped node leaves no partial object.
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w := client.Bucket(cfg.Bucket).Object(cfg.Object).NewWriter(wctx)
	w.ContentType = cfg.ContentType
	if cfg.ChunkSizeMiB != nil {
		w.ChunkSize = *cfg.ChunkSizeMiB << 20
	}
	in := &ctxReader{ctx: ctx, r: stdin}
	n, err := io.Copy(w, in)
	if err == nil {
		err = w.Close()
		afterClose()
	} else {
		cancel()
		_ = w.Close()
	}
	if err != nil && ctx.Err() != nil {
		logf("stopped before the end of the input: %s not written", where)
		return nil
	}
	if in.err != nil {
		return fmt.Errorf("%s not written: reading the input: %w", where, in.err)
	}
	if err != nil {
		return fmt.Errorf("%s: %s", where, gcsx.Explain(err))
	}
	logf("wrote %d bytes to %s", n, where)
	return nil
}

// ctxReader ends reading when ctx ends, and remembers the error of its
// reader, to tell it from the upload's.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
	err error
}

func (c *ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := c.r.Read(p)
	if err != nil && err != io.EOF {
		c.err = err
	}
	return n, err
}
