package bucket

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"runnel.stream/runnel/rills/internal/s3x"
)

type s3Store struct {
	client *s3.Client
	at     URL
}

func openS3(ctx context.Context, u URL, region, agent string) (Store, error) {
	client, err := s3x.New(ctx, region, s3x.WithoutInstanceRole(), s3x.WithAgent(agent))
	if err != nil {
		return nil, err // in words already
	}
	return &s3Store{client, u}, nil
}

func (s *s3Store) Close() error { return nil }

func (s *s3Store) named(ctx context.Context, key string, err error) error {
	return named(ctx, s.at.Log(key), err, s3x.Explain)
}

// again says which failures the SDK, which makes a request up to 3 times,
// does not see: an answer's content that broke off, and a dead connection.
func again(err error) bool {
	var r readError
	return isStalled(err) || errors.As(err, &r)
}

func (s *s3Store) List(ctx context.Context, prefix string) ([]Object, error) {
	var all []Object
	err := retry(ctx, stall, again, func(w *watch) error {
		all = nil
		for page, err := range s3x.Pages(w, s.client, &s3.ListObjectsV2Input{Bucket: &s.at.Bucket, Prefix: &prefix}) {
			if err != nil {
				return err
			}
			w.moved()
			for _, o := range page.Contents {
				all = append(all, Object{aws.ToString(o.Key), aws.ToInt64(o.Size), aws.ToTime(o.LastModified)})
			}
		}
		return nil
	})
	if err != nil {
		return nil, s.named(ctx, prefix, err)
	}
	return sorted(all), nil
}

func (s *s3Store) Get(ctx context.Context, key string, f *os.File) error {
	err := retry(ctx, stall, again, func(w *watch) error {
		out, err := s.client.GetObject(w, &s3.GetObjectInput{Bucket: &s.at.Bucket, Key: &key})
		if err != nil {
			return err
		}
		defer out.Body.Close()
		return write(f, w.reader(out.Body))
	})
	var none *types.NoSuchKey
	if errors.As(err, &none) && ctx.Err() == nil {
		return fmt.Errorf("%s: %w", s.at.Log(key), notExist{s3x.Explain(err)})
	}
	return s.named(ctx, key, err)
}

func (s *s3Store) Delete(ctx context.Context, key string) error {
	return s.named(ctx, key, retry(ctx, stall, again, func(w *watch) error {
		_, err := s.client.DeleteObject(w, &s3.DeleteObjectInput{Bucket: &s.at.Bucket, Key: &key})
		return err
	}))
}

func (s *s3Store) Put(ctx context.Context, key string, r io.ReaderAt, size int64, check func() error) error {
	c := &checked{check: check}
	send := s.request
	if size > partSize {
		send = s.multipart
	}
	err := send(ctx, key, r, size, c)
	var left leftParts
	switch {
	case errors.As(err, &left):
		cause := c.err
		if cause == nil {
			cause = s.named(ctx, key, left.cause)
		}
		return fmt.Errorf("%w; aborting its upload failed: %s; its parts stay in the bucket, and are billed, "+
			"until the unfinished upload is aborted", cause, s3x.Explain(left.abort))
	case c.err != nil:
		return c.err
	}
	return s.named(ctx, key, err)
}

// body is content that is sent; the SDK seeks in it.
type body struct {
	r *bytes.Reader
	w *watch
}

func (b body) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if n > 0 {
		b.w.moved()
	}
	return n, err
}

func (b body) Seek(offset int64, whence int) (int64, error) { return b.r.Seek(offset, whence) }

// request writes an object in one request.
func (s *s3Store) request(ctx context.Context, key string, r io.ReaderAt, size int64, c *checked) error {
	buf := make([]byte, size)
	if err := fill(buf, r, 0); err != nil {
		return err
	}
	if err := c.run(); err != nil {
		return err
	}
	return retry(ctx, stall, again, func(w *watch) error {
		_, err := s.client.PutObject(w, &s3.PutObjectInput{Bucket: &s.at.Bucket, Key: &key,
			ContentType: aws.String(contentType), Body: body{bytes.NewReader(buf), w}})
		return err
	})
}

const (
	// createGrace is how long the end of ctx waits for the answer that names
	// a new upload: without its id the upload could not be aborted.
	createGrace  = 3 * time.Second
	abortTimeout = 3 * time.Second
	// completeStalls is how many times stall S3 may take to join the parts.
	completeStalls = 5
)

// leftParts is the failure of an upload that could not be aborted either.
type leftParts struct{ cause, abort error }

func (l leftParts) Error() string { return l.cause.Error() }

// multipart writes an object as a multipart upload. The object appears when
// the upload is completed; one that is not is aborted, since S3 keeps, and
// bills, the parts of an open upload.
func (s *s3Store) multipart(ctx context.Context, key string, r io.ReaderAt, size int64, c *checked) error {
	cctx, cancel := graced(ctx, createGrace)
	defer cancel()
	var id *string
	err := retry(cctx, stall, again, func(w *watch) error {
		// With a checksum algorithm S3 keeps each part's CRC-32, checks the
		// part against it as it arrives, and wants all of them at completion.
		out, err := s.client.CreateMultipartUpload(w, &s3.CreateMultipartUploadInput{Bucket: &s.at.Bucket, Key: &key,
			ContentType: aws.String(contentType), ChecksumAlgorithm: types.ChecksumAlgorithmCrc32})
		if err == nil {
			id = out.UploadId
		}
		return err
	})
	if err != nil {
		return err
	}
	err = s.parts(ctx, key, id, r, size, c)
	if err == nil {
		return nil
	}
	// No other request of the upload is running: they are sent one at a
	// time, and each has returned.
	if aerr := s.abort(key, id); aerr != nil {
		return leftParts{err, aerr}
	}
	return err
}

// parts sends the content part by part and completes the upload.
func (s *s3Store) parts(ctx context.Context, key string, id *string, r io.ReaderAt, size int64, c *checked) error {
	part := partFor(size)
	buf := make([]byte, part)
	var done []types.CompletedPart
	for off := int64(0); off < size; off += part {
		if err := ctx.Err(); err != nil {
			return err
		}
		buf = buf[:min(part, size-off)]
		if err := fill(buf, r, off); err != nil {
			return err
		}
		num := int32(len(done) + 1)
		tries := 0
		err := retry(ctx, stall, again, func(w *watch) error {
			tries++
			out, err := s.client.UploadPart(w, &s3.UploadPartInput{Bucket: &s.at.Bucket, Key: &key, UploadId: id, PartNumber: &num,
				ChecksumAlgorithm: types.ChecksumAlgorithmCrc32, Body: body{bytes.NewReader(buf), w}})
			if err == nil {
				done = append(done, types.CompletedPart{PartNumber: &num, ETag: out.ETag, ChecksumCRC32: out.ChecksumCRC32})
			}
			return err
		})
		if err != nil {
			return err
		}
		if tries > 1 {
			buf = make([]byte, part) // the transport may still read what it was cut off from
		}
	}
	if err := c.run(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return retry(ctx, completeStalls*stall, again, func(w *watch) error {
		// An error S3 answers with status 200 is an error here too.
		_, err := s.client.CompleteMultipartUpload(w, &s3.CompleteMultipartUploadInput{Bucket: &s.at.Bucket, Key: &key, UploadId: id,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: done}})
		return err
	})
}

// abort drops the upload's parts. The caller's context may have ended, so
// it has one of its own.
func (s *s3Store) abort(key string, id *string) error {
	ctx, cancel := context.WithTimeout(context.Background(), abortTimeout)
	defer cancel()
	_, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: &s.at.Bucket, Key: &key, UploadId: id})
	var api smithy.APIError
	if errors.As(err, &api) && api.ErrorCode() == "NoSuchUpload" { // gone already
		return nil
	}
	return err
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
