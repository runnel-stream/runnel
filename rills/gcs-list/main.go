// Command gcs-list is the gcs-list rill: a source that writes one JSON row
// per Google Cloud Storage object under a prefix.
package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/iterator"

	"runnel.stream/runnel/rills/internal/gcsx"
	"runnel.stream/runnel/rills/internal/rill"
)

type config struct {
	Bucket    string `json:"bucket"`
	Prefix    string `json:"prefix"`
	Delimiter string `json:"delimiter"`
}

// object is the row of an object.
type object struct {
	Bucket      string    `json:"bucket"`
	Name        string    `json:"name"`
	URL         string    `json:"url"`
	Size        int64     `json:"size"`
	ContentType string    `json:"contentType,omitempty"`
	Updated     time.Time `json:"updated"`
	Generation  int64     `json:"generation"`
}

// prefix is the row of a common prefix, with a delimiter.
type prefix struct {
	Bucket string `json:"bucket"`
	Prefix string `json:"prefix"`
	URL    string `json:"url"`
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
	if err := list(ctx, configPath, stdout, stderr); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		fmt.Fprintf(stderr, "gcs-list: %v\n", err)
		return 1
	}
	return 0
}

func list(ctx context.Context, configPath string, stdout, stderr io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	if cfg.Bucket == "" {
		return errors.New("config: bucket is required")
	}
	where := gcsx.LogURL(cfg.Bucket, cfg.Prefix)
	logf := func(format string, args ...any) { fmt.Fprintf(stderr, "gcs-list: "+format+"\n", args...) }
	logf("listing %s", where)
	client, err := gcsx.Open(ctx, "runnel-gcs-list", limits, logf)
	if err != nil {
		return errors.New(gcsx.Explain(err))
	}
	defer client.Close()
	q := &storage.Query{Prefix: cfg.Prefix, Delimiter: cfg.Delimiter}
	if err := q.SetAttrSelection([]string{"Name", "Size", "ContentType", "Updated", "Generation"}); err != nil {
		return err
	}
	w := bufio.NewWriterSize(stdout, 64<<10)
	it := client.Bucket(cfg.Bucket).Objects(ctx, q)
	n := 0
	for {
		a, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			_ = w.Flush()
			return fmt.Errorf("listing %s: %s", where, gcsx.Explain(err))
		}
		var row any
		if a.Prefix != "" {
			row = prefix{Bucket: cfg.Bucket, Prefix: a.Prefix, URL: "gs://" + cfg.Bucket + "/" + a.Prefix}
		} else {
			row = object{Bucket: cfg.Bucket, Name: a.Name, URL: "gs://" + cfg.Bucket + "/" + a.Name, Size: a.Size,
				ContentType: a.ContentType, Updated: a.Updated, Generation: a.Generation}
		}
		b, err := rill.Marshal(row)
		if err != nil {
			return err
		}
		w.Write(b)
		if err := w.WriteByte('\n'); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
		n++
		// A page at a time: rows leave as they are listed.
		if it.PageInfo().Remaining() == 0 {
			if err := w.Flush(); err != nil {
				return fmt.Errorf("writing: %w", err)
			}
		}
	}
	if err := w.Flush(); err != nil {
		return fmt.Errorf("writing: %w", err)
	}
	logf("%d rows from %s", n, where)
	return nil
}
