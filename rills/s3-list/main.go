// Command s3-list is the s3-list rill: a source that writes one JSON row
// per Amazon S3 object under a prefix.
package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/s3x"
)

type config struct {
	Bucket    string `json:"bucket"`
	Prefix    string `json:"prefix"`
	Delimiter string `json:"delimiter"`
	// Region is the bucket's; "" takes AWS_REGION or AWS_DEFAULT_REGION.
	Region string `json:"region"`
}

// object is the row of an object.
type object struct {
	Bucket       string    `json:"bucket"`
	Key          string    `json:"key"`
	URL          string    `json:"url"`
	Size         int64     `json:"size"`
	ETag         string    `json:"etag"` // without its quotes
	LastModified time.Time `json:"lastModified"`
	StorageClass string    `json:"storageClass,omitempty"`
}

// prefix is the row of a common prefix, with a delimiter.
type prefix struct {
	Bucket string `json:"bucket"`
	Prefix string `json:"prefix"`
	URL    string `json:"url"`
}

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
		fmt.Fprintf(stderr, "s3-list: %v\n", err)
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
	client, err := s3x.New(ctx, cfg.Region)
	if err != nil {
		return err
	}
	in := &s3.ListObjectsV2Input{Bucket: &cfg.Bucket, Prefix: &cfg.Prefix}
	if cfg.Delimiter != "" {
		in.Delimiter = &cfg.Delimiter
	}
	w := bufio.NewWriterSize(stdout, 64<<10)
	n := 0
	for page, err := range s3x.Pages(ctx, client, in) {
		if err != nil {
			return fmt.Errorf("listing %s: %s", s3x.LogURL(cfg.Bucket, cfg.Prefix), s3x.Explain(err))
		}
		for _, row := range pageRows(cfg.Bucket, page) {
			b, err := rill.Marshal(row)
			if err != nil {
				return err
			}
			w.Write(b)
			if err := w.WriteByte('\n'); err != nil {
				return fmt.Errorf("writing: %w", err)
			}
			n++
		}
		// A page at a time: rows leave as they are listed.
		if err := w.Flush(); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
	}
	fmt.Fprintf(stderr, "s3-list: %d rows from %s\n", n, s3x.LogURL(cfg.Bucket, cfg.Prefix))
	return nil
}

// pageRows makes the rows of a page. S3 gives a page's objects and its
// common prefixes apart, each in key order; the rows merge the two.
func pageRows(bucket string, page *s3.ListObjectsV2Output) []any {
	rows := make([]any, 0, len(page.Contents)+len(page.CommonPrefixes))
	objects, prefixes := page.Contents, page.CommonPrefixes
	for len(objects) > 0 || len(prefixes) > 0 {
		if len(objects) == 0 || len(prefixes) > 0 && aws.ToString(prefixes[0].Prefix) < aws.ToString(objects[0].Key) {
			p := aws.ToString(prefixes[0].Prefix)
			rows = append(rows, prefix{Bucket: bucket, Prefix: p, URL: s3x.URL(bucket, p)})
			prefixes = prefixes[1:]
			continue
		}
		o := objects[0]
		key := aws.ToString(o.Key)
		rows = append(rows, object{Bucket: bucket, Key: key, URL: s3x.URL(bucket, key), Size: aws.ToInt64(o.Size),
			ETag: strings.Trim(aws.ToString(o.ETag), `"`), LastModified: aws.ToTime(o.LastModified).UTC(),
			StorageClass: string(o.StorageClass)})
		objects = objects[1:]
	}
	return rows
}
