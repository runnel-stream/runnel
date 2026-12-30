// Command s3-read is the s3-read rill: a source that writes the content of
// Amazon S3 objects, one after another, as they are.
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
	"github.com/aws/smithy-go"

	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/s3x"
)

type config struct {
	Bucket string   `json:"bucket"`
	Key    string   `json:"key"`
	Keys   []string `json:"keys"`
	// Prefix reads every object whose key starts with it, in key order;
	// "" is the whole bucket.
	Prefix *string `json:"prefix"`
	// Region is the bucket's; "" takes AWS_REGION or AWS_DEFAULT_REGION.
	Region string `json:"region"`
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
	if err := read(ctx, configPath, stdout, stderr); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		fmt.Fprintf(stderr, "s3-read: %v\n", err)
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
	for _, set := range []bool{cfg.Key != "", cfg.Keys != nil, cfg.Prefix != nil} {
		if set {
			given++
		}
	}
	if given != 1 {
		return errors.New("config: give one of key, keys and prefix")
	}
	keys := cfg.Keys
	if cfg.Key != "" {
		keys = []string{cfg.Key}
	}
	for i, k := range keys {
		if k == "" {
			return fmt.Errorf("config: keys[%d] is empty", i)
		}
	}
	client, err := s3x.New(ctx, cfg.Region)
	if err != nil {
		return err
	}
	if cfg.Prefix != nil {
		if keys, err = list(ctx, client, cfg.Bucket, *cfg.Prefix); err != nil {
			return err
		}
		if len(keys) == 0 {
			fmt.Fprintf(stderr, "s3-read: no objects under %s\n", s3x.LogURL(cfg.Bucket, *cfg.Prefix))
			return nil
		}
	}
	w := bufio.NewWriterSize(stdout, 256<<10)
	for _, k := range keys {
		if err := copyObject(ctx, w, stderr, client, cfg.Bucket, k); err != nil {
			_ = w.Flush()
			return err
		}
		if err := w.Flush(); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
	}
	return nil
}

// list names the objects under prefix, in key order, leaving out folder
// placeholders (keys ending in /).
func list(ctx context.Context, client *s3.Client, bucket, prefix string) ([]string, error) {
	var keys []string
	for page, err := range s3x.Pages(ctx, client, &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &prefix}) {
		if err != nil {
			return nil, fmt.Errorf("listing %s: %s", s3x.LogURL(bucket, prefix), s3x.Explain(err))
		}
		for _, o := range page.Contents {
			if k := aws.ToString(o.Key); !strings.HasSuffix(k, "/") {
				keys = append(keys, k)
			}
		}
	}
	return keys, nil
}

// resumeTries is how often in a row a download is resumed without getting
// a byte before the object fails.
const resumeTries = 5

// resumeWait is the wait before the first of these tries; it doubles with
// each. Tests shorten it.
var resumeWait = 200 * time.Millisecond

// getter is what copyObject needs of *s3.Client.
type getter interface {
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

// copyObject writes an object's content to w. When the connection breaks
// midway, as it may when w blocks for long, it asks for the rest of the
// same version of the object (its ETag) and goes on.
//
// The SDK checks a download that arrives whole against the checksum S3
// keeps of the object. An answer to a range has no such checksum, so a
// resumed download is not checked: TLS and the ETag vouch for its parts.
func copyObject(ctx context.Context, w, stderr io.Writer, client getter, bucket, key string) error {
	name := s3x.LogURL(bucket, key)
	in := &s3.GetObjectInput{Bucket: &bucket, Key: &key}
	out, err := client.GetObject(ctx, in)
	if err != nil {
		return fmt.Errorf("%s: %s", name, s3x.Explain(err))
	}
	size := aws.ToInt64(out.ContentLength)
	in.IfMatch = out.ETag
	var seen int64
	tries := 0 // since the last byte
	for {
		if out != nil {
			n, readErr, writeErr := copyBody(w, out.Body)
			out.Body.Close()
			seen += n
			if writeErr != nil {
				return fmt.Errorf("writing: %w", writeErr)
			}
			if readErr == nil {
				return nil
			}
			if n > 0 {
				tries = 0
			}
			err = readErr
			// Without an ETag the rest could be another object's.
			if ctx.Err() != nil || in.IfMatch == nil || isChecksumError(err) {
				return fmt.Errorf("%s: %s", name, s3x.Explain(err))
			}
		}
		if tries == resumeTries {
			return fmt.Errorf("%s: %s (gave up after %d tries to resume at byte %d)", name, s3x.Explain(err), tries, seen)
		}
		fmt.Fprintf(stderr, "s3-read: %s: connection lost after %d bytes: %s; resuming\n", name, seen, s3x.Explain(err))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(resumeWait << tries):
		}
		tries++
		in.Range = aws.String(fmt.Sprintf("bytes=%d-", seen))
		if out, err = client.GetObject(ctx, in); err != nil {
			out = nil
			switch status, code := answer(err); {
			case code == "PreconditionFailed":
				return fmt.Errorf("%s: the object changed while it was being read", name)
			case code == "InvalidRange" && seen == size:
				return nil // it broke after the last byte
			case status >= 400 && status < 500:
				return fmt.Errorf("%s: %s", name, s3x.Explain(err))
			}
			continue
		}
		if !strings.HasPrefix(aws.ToString(out.ContentRange), fmt.Sprintf("bytes %d-", seen)) {
			out.Body.Close()
			return fmt.Errorf("%s: S3 did not resume at byte %d", name, seen)
		}
	}
}

// copyBody copies r to w, telling a failure to read from one to write.
func copyBody(w io.Writer, r io.Reader) (n int64, readErr, writeErr error) {
	buf := make([]byte, 64<<10)
	for {
		m, err := r.Read(buf)
		if m > 0 {
			if _, werr := w.Write(buf[:m]); werr != nil {
				return n, nil, werr
			}
			n += int64(m)
		}
		if err == io.EOF {
			return n, nil, nil
		}
		if err != nil {
			return n, err, nil
		}
	}
}

// isChecksumError tells whether the SDK found a body to differ from its
// checksum. It has no exported type for it (TestWrongBytesFail watches the
// text). The body has been read to its end by then: resumed, it would look
// complete.
func isChecksumError(err error) bool {
	return strings.Contains(err.Error(), "checksum did not match")
}

// answer is the HTTP status and error code of S3's answer; 0 and "" when
// err is something else, such as a lost connection or no credentials.
func answer(err error) (status int, code string) {
	var re s3.ResponseError
	var api smithy.APIError
	var st interface{ HTTPStatusCode() int }
	if errors.As(err, &re) && errors.As(err, &api) && errors.As(err, &st) {
		return st.HTTPStatusCode(), api.ErrorCode()
	}
	return 0, ""
}
