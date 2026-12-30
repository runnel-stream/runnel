// Command s3-write is the s3-write rill: a sink that writes its whole
// input to one Amazon S3 object.
package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/s3x"
)

type config struct {
	Bucket      string `json:"bucket"`
	Key         string `json:"key"`
	ContentType string `json:"contentType"`
	// PartSizeMiB is the size of each part of the upload; absent: 16. A
	// part is held in memory while it is read and sent.
	PartSizeMiB *int `json:"partSizeMiB"`
	// Region is the bucket's; "" takes AWS_REGION or AWS_DEFAULT_REGION.
	Region string `json:"region"`
}

const (
	defaultPartMiB = 16
	minPartMiB     = 5 // S3's smallest part, the last one apart
	maxPartMiB     = 256
)

const (
	// createGrace is how long a stop waits for the answer that names a new
	// upload: without its id the upload could not be aborted.
	createGrace  = 10 * time.Second
	abortTimeout = 30 * time.Second
)

// Tests make parts and uploads small.
var (
	partSize = func(mib int) int { return mib << 20 }
	maxParts = 10000 // S3's limit
)

// afterWrite runs once the object is made (tests stop the node there).
var afterWrite = func() {}

func main() {
	// The author of the Pipeline sets the env: GODEBUG could make the
	// program print the credential it sends.
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, rill.ConfigPath, os.Stdin, os.Stdout, os.Stderr))
}

// run exits 0 when stopped too: the shim reports an attempt told to stop as
// stopped whatever its exit code, so its input never counts as written.
func run(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) int {
	if err := write(ctx, configPath, stdin, stderr); err != nil {
		fmt.Fprintf(stderr, "s3-write: %v\n", err)
		return 1
	}
	return 0
}

func write(ctx context.Context, configPath string, stdin io.Reader, stderr io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	if cfg.Bucket == "" || cfg.Key == "" {
		return errors.New("config: bucket and key are required")
	}
	partMiB := defaultPartMiB
	if p := cfg.PartSizeMiB; p != nil {
		partMiB = *p
	}
	if partMiB < minPartMiB || partMiB > maxPartMiB {
		return fmt.Errorf("config: partSizeMiB is %d, want %d to %d", partMiB, minPartMiB, maxPartMiB)
	}
	client, err := s3x.New(ctx, cfg.Region)
	if err != nil {
		return err
	}
	u := &upload{client: client, bucket: cfg.Bucket, key: cfg.Key, contentType: cfg.ContentType,
		where: s3x.LogURL(cfg.Bucket, cfg.Key), partMiB: partMiB, in: bufio.NewReader(stdin), stderr: stderr}
	err = u.run(ctx)
	switch {
	case errors.Is(err, errStopped) && u.finishing:
		fmt.Fprintf(stderr, "s3-write: stopped while S3 was finishing %s: it may have been written, whole\n", u.where)
		return nil
	case errors.Is(err, errStopped):
		fmt.Fprintf(stderr, "s3-write: stopped before the end of the input: %s not written\n", u.where)
		return nil
	case err != nil:
		return err
	}
	fmt.Fprintf(stderr, "s3-write: wrote %d bytes to %s\n", u.bytes, u.where)
	return nil
}

var errStopped = errors.New("stopped")

// upload writes one input to one object.
type upload struct {
	client      *s3.Client
	bucket, key string
	contentType string // "": detected from the first bytes
	where       string // the object, for messages
	partMiB     int
	in          *bufio.Reader
	stderr      io.Writer

	bytes     int64 // read from the input
	finishing bool  // the request that makes the object was sent
}

// run writes an input of up to one part with one PutObject and a longer one
// as a multipart upload. The error is errStopped when ctx ended first.
func (u *upload) run(ctx context.Context) error {
	buf := make([]byte, partSize(u.partMiB))
	n, last, err := u.fill(ctx, buf)
	if err != nil {
		return err
	}
	if u.contentType == "" {
		u.contentType = http.DetectContentType(buf[:n]) // looks at 512 bytes
	}
	if !last {
		return u.multipart(ctx, buf)
	}
	if ctx.Err() != nil {
		return errStopped
	}
	u.finishing = true
	_, err = u.client.PutObject(ctx, &s3.PutObjectInput{Bucket: &u.bucket, Key: &u.key,
		ContentType: &u.contentType, Body: bytes.NewReader(buf[:n])})
	if err != nil {
		return u.failed(ctx, "", err)
	}
	afterWrite()
	return nil
}

// multipart uploads buf, a full first part, and the rest of the input. The
// object appears when the upload is completed; one that is not is aborted,
// since S3 keeps, and bills, the parts of an open upload.
func (u *upload) multipart(ctx context.Context, buf []byte) error {
	cctx, cancel := graced(ctx, createGrace)
	defer cancel()
	// With a checksum algorithm S3 keeps each part's CRC-32, checks the
	// part against it as it arrives, and wants all of them at completion.
	created, err := u.client.CreateMultipartUpload(cctx, &s3.CreateMultipartUploadInput{Bucket: &u.bucket, Key: &u.key,
		ContentType: &u.contentType, ChecksumAlgorithm: types.ChecksumAlgorithmCrc32})
	if err != nil {
		return u.failed(ctx, "starting the upload: ", err)
	}
	if err := u.parts(ctx, created.UploadId, buf); err != nil {
		// No other request of the upload is running: they are sent one at a
		// time, and each has returned.
		u.abort(created.UploadId)
		return err
	}
	afterWrite()
	return nil
}

// parts sends buf and the rest of the input as parts, one after another,
// and completes the upload.
func (u *upload) parts(ctx context.Context, id *string, buf []byte) error {
	var done []types.CompletedPart
	n, last := len(buf), false
	for {
		num := int32(len(done) + 1)
		if !last && len(done)+1 == maxParts {
			return fmt.Errorf("writing %s: the input is longer than %d parts of %d MiB, the most S3 takes: raise partSizeMiB (at most %d)",
				u.where, maxParts, u.partMiB, maxPartMiB)
		}
		if ctx.Err() != nil {
			return errStopped
		}
		out, err := u.client.UploadPart(ctx, &s3.UploadPartInput{Bucket: &u.bucket, Key: &u.key, UploadId: id, PartNumber: &num,
			ChecksumAlgorithm: types.ChecksumAlgorithmCrc32, Body: bytes.NewReader(buf[:n])})
		if err != nil {
			return u.failed(ctx, fmt.Sprintf("part %d: ", num), err)
		}
		done = append(done, types.CompletedPart{PartNumber: &num, ETag: out.ETag, ChecksumCRC32: out.ChecksumCRC32})
		if last {
			break
		}
		if n, last, err = u.fill(ctx, buf); err != nil {
			return err
		}
	}
	if ctx.Err() != nil {
		return errStopped
	}
	u.finishing = true
	// An error S3 answers with status 200 is an error here too.
	_, err := u.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: &u.bucket, Key: &u.key, UploadId: id,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: done}})
	if err != nil {
		return u.failed(ctx, "completing the upload: ", err)
	}
	return nil
}

// abort drops the upload's parts. The node may be stopping, so it has a
// context of its own. A failure is logged and changes nothing else.
func (u *upload) abort(id *string) {
	ctx, cancel := context.WithTimeout(context.Background(), abortTimeout)
	defer cancel()
	_, err := u.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: &u.bucket, Key: &u.key, UploadId: id})
	var api smithy.APIError
	if err == nil || errors.As(err, &api) && api.ErrorCode() == "NoSuchUpload" { // gone already
		return
	}
	fmt.Fprintf(u.stderr, "s3-write: aborting the upload to %s failed: %s; its parts stay in the bucket, and are billed, "+
		"until the unfinished upload is aborted\n", u.where, s3x.Explain(err))
}

// failed is the end after err, the failure of the request that step names.
func (u *upload) failed(ctx context.Context, step string, err error) error {
	if ctx.Err() != nil {
		return errStopped
	}
	why, hint := s3x.Explain(err), ""
	if u.finishing && answerLost(err, why) {
		hint = "; the object may have been written, whole"
	}
	return fmt.Errorf("writing %s: %s%s%s", u.where, step, why, hint)
}

// answerLost says whether S3 may have made the object although the request
// for it failed with err, which s3x.Explain calls why: no answer came, or
// the SDK's retry found the upload gone, completed by the first try. A
// request without credentials was never sent.
func answerLost(err error, why string) bool {
	var answer s3.ResponseError
	var api smithy.APIError
	if errors.As(err, &answer) && errors.As(err, &api) {
		return api.ErrorCode() == "NoSuchUpload"
	}
	return !strings.HasPrefix(why, "no AWS credentials")
}

// fill reads the input into buf until buf is full or the input ends, and
// says whether it ended: a full buf is told apart from one with more behind
// it by waiting for the next byte. It returns errStopped as soon as ctx
// ends, even while the input is silent; the read goes on then, so buf and
// the input must not be used again.
func (u *upload) fill(ctx context.Context, buf []byte) (n int, last bool, err error) {
	if ctx.Err() != nil {
		return 0, false, errStopped
	}
	type result struct {
		n   int
		err error
	}
	c := make(chan result, 1)
	go func() {
		n, err := 0, error(nil)
		for n < len(buf) && err == nil {
			var m int
			m, err = u.in.Read(buf[n:])
			n += m
		}
		if err == nil {
			_, err = u.in.Peek(1)
		}
		c <- result{n, err}
	}()
	select {
	case <-ctx.Done():
		return 0, false, errStopped
	case r := <-c:
		if r.err != nil && r.err != io.EOF {
			return 0, false, fmt.Errorf("reading the input: %w", r.err)
		}
		u.bytes += int64(r.n)
		return r.n, r.err == io.EOF, nil
	}
}

// graced is a context that outlives the end of parent by grace.
func graced(parent context.Context, grace time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	stop := context.AfterFunc(parent, func() {
		select {
		case <-time.After(grace):
			cancel()
		case <-ctx.Done():
		}
	})
	return ctx, func() { stop(); cancel() }
}
