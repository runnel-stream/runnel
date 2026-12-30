// Command gcs-read is the gcs-read rill: a source that writes the content
// of Google Cloud Storage objects, one after another, as they are.
package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"cloud.google.com/go/storage"
	"google.golang.org/api/iterator"

	"runnel.stream/runnel/rills/internal/gcsx"
	"runnel.stream/runnel/rills/internal/rill"
)

type config struct {
	Bucket  string   `json:"bucket"`
	Object  string   `json:"object"`
	Objects []string `json:"objects"`
	// Prefix reads every object whose name starts with it, in name order;
	// "" is the whole bucket.
	Prefix *string `json:"prefix"`
}

// limits bound the waiting for Google (tests make them small).
var limits = gcsx.DefaultLimits

func main() {
	// The author of the Pipeline sets the env: GODEBUG could make the
	// program print the credential it sends.
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, rill.ConfigPath, os.Stdout, os.Stderr))
}

func run(ctx context.Context, configPath string, stdout, stderr io.Writer) int {
	if err := read(ctx, configPath, stdout, stderr); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		fmt.Fprintf(stderr, "gcs-read: %v\n", err)
		return 1
	}
	return 0
}

func read(ctx context.Context, configPath string, stdout, stderr io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	if cfg.Bucket == "" {
		return errors.New("config: bucket is required")
	}
	given := 0
	for _, set := range []bool{cfg.Object != "", cfg.Objects != nil, cfg.Prefix != nil} {
		if set {
			given++
		}
	}
	if given != 1 {
		return errors.New("config: give one of object, objects and prefix")
	}
	names := cfg.Objects
	if cfg.Object != "" {
		names = []string{cfg.Object}
	}
	for i, n := range names {
		if n == "" {
			return fmt.Errorf("config: objects[%d] is empty", i)
		}
	}
	logf := func(format string, args ...any) { fmt.Fprintf(stderr, "gcs-read: "+format+"\n", args...) }
	switch {
	case cfg.Prefix != nil:
		logf("reading the objects under %s", gcsx.LogURL(cfg.Bucket, *cfg.Prefix))
	case len(names) == 1:
		logf("reading %s", gcsx.LogURL(cfg.Bucket, names[0]))
	default:
		logf("reading %d objects of gs://%s", len(names), cfg.Bucket)
	}
	client, err := gcsx.Open(ctx, "runnel-gcs-read", limits, logf)
	if err != nil {
		return errors.New(gcsx.Explain(err))
	}
	defer client.Close()
	b := client.Bucket(cfg.Bucket)
	if cfg.Prefix != nil {
		if names, err = list(ctx, b, cfg.Bucket, *cfg.Prefix); err != nil {
			return err
		}
		if len(names) == 0 {
			logf("no objects under %s", gcsx.LogURL(cfg.Bucket, *cfg.Prefix))
			return nil
		}
	}
	w := bufio.NewWriterSize(stdout, 256<<10)
	for _, n := range names {
		if err := copyObject(ctx, w, b, cfg.Bucket, n); err != nil {
			_ = w.Flush()
			return err
		}
		if err := w.Flush(); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
	}
	return nil
}

// list names the objects under prefix, in name order, leaving out folder
// placeholders (names ending in /).
func list(ctx context.Context, b *storage.BucketHandle, bucket, prefix string) ([]string, error) {
	q := &storage.Query{Prefix: prefix}
	if err := q.SetAttrSelection([]string{"Name"}); err != nil {
		return nil, err
	}
	var names []string
	it := b.Objects(ctx, q)
	for {
		a, err := it.Next()
		if errors.Is(err, iterator.Done) {
			return names, nil
		}
		if err != nil {
			return nil, fmt.Errorf("listing %s: %s", gcsx.LogURL(bucket, prefix), gcsx.Explain(err))
		}
		if !strings.HasSuffix(a.Name, "/") {
			names = append(names, a.Name)
		}
	}
}

func copyObject(ctx context.Context, w io.Writer, b *storage.BucketHandle, bucket, name string) error {
	where := gcsx.LogURL(bucket, name)
	r, err := b.Object(name).NewReader(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return fmt.Errorf("%s: no such object", where)
	}
	if err != nil {
		return fmt.Errorf("%s: %s", where, gcsx.Explain(err))
	}
	defer r.Close()
	src := &source{r: r}
	_, err = io.Copy(w, src)
	switch {
	case src.err != nil:
		return fmt.Errorf("%s: %s", where, gcsx.Explain(src.err))
	case err != nil:
		return fmt.Errorf("writing: %w", err)
	}
	return nil
}

// source remembers the error of its reader, to tell it from the writer's.
type source struct {
	r   io.Reader
	err error
}

func (s *source) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if err != nil && err != io.EOF {
		s.err = err
	}
	return n, err
}
