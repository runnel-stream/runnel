package objstore

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// crcMetaKey is the user-metadata key holding an object's CRC-32C as 8 hex
// digits.
const crcMetaKey = "crc32c"

// The bounds of the S3 store's HTTP client, below the bound of an attempt.
const (
	s3ConnectTimeout        = 5 * time.Second
	s3TLSHandshakeTimeout   = 10 * time.Second
	s3ResponseHeaderTimeout = 15 * time.Second
	// s3MaxAttempts is how often the SDK tries one call.
	s3MaxAttempts = 3
)

// The error codes of a DeleteObjects that mean the store does not have the
// operation; on one of them the client turns to single deletes for good.
// No other error does: a transient failure must not switch a client to the
// slow path. A store that rejects batch deletion some other way (another
// code, an access denial on the POST ?delete request) makes every
// DeleteMany fail loudly rather than fall back: the symptom is a steady
// runnel_store_request_duration_seconds{op="delete_many",outcome="error"}
// with the store's code in the coordinator's log, and nothing deleted.
const (
	s3CodeNotImplemented = "NotImplemented"
)

// s3FailedKeysNamed is how many of the keys a DeleteObjects failed to
// delete its error names.
const s3FailedKeysNamed = 3

// S3Config configures an S3-compatible store.
type S3Config struct {
	Endpoint, Region, Bucket, AccessKey, SecretKey string
	PathStyle                                      bool
	// Timeout bounds each HTTP attempt of a call, body included; the whole
	// call, the SDK's retries included, is bounded by twice it. 0 (or less)
	// means DefaultTimeout.
	Timeout time.Duration
	// Logf, when set, is told once when the client turns to single
	// deletes for good.
	Logf func(format string, args ...any)
}

// S3 is a Store backed by an S3-compatible bucket. Conditional create relies
// on the store honouring If-None-Match: * (verify with Probe). Every call is
// bounded (S3Config.Timeout); one that runs out returns an error wrapping
// ErrTimeout.
type S3 struct {
	client *s3.Client
	bucket string
	bound  time.Duration // of a whole call; of a page of a listing
	// pageSize, when positive, is the MaxKeys of a page of ListDirs (for
	// tests); otherwise the store's default (1000).
	pageSize int32
	// singleDeletes is set once the store has answered DeleteObjects as
	// not implemented; DeleteMany then deletes key by key.
	singleDeletes atomic.Bool
	logf          func(format string, args ...any) // S3Config.Logf
}

var (
	_ Store         = (*S3)(nil)
	_ singleDeleter = (*S3)(nil)
)

// NewS3 returns a store for c.Bucket. It does not create the bucket.
func NewS3(ctx context.Context, c S3Config) (*S3, error) {
	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(c.Region),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(c.AccessKey, c.SecretKey, "")),
	)
	if err != nil {
		return nil, fmt.Errorf("objstore: s3 config: %w", err)
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	httpClient := awshttp.NewBuildableClient().
		WithDialerOptions(func(d *net.Dialer) { d.Timeout = s3ConnectTimeout }).
		WithTransportOptions(func(t *http.Transport) {
			t.TLSHandshakeTimeout = s3TLSHandshakeTimeout
			t.ResponseHeaderTimeout = s3ResponseHeaderTimeout
		}).
		WithTimeout(timeout)
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		if c.Endpoint != "" {
			o.BaseEndpoint = aws.String(c.Endpoint)
		}
		o.UsePathStyle = c.PathStyle
		o.HTTPClient = httpClient
		o.RetryMaxAttempts = s3MaxAttempts
	})
	return &S3{client: client, bucket: c.Bucket, bound: 2 * timeout, logf: c.Logf}, nil
}

// call returns the context of one call (or one page) and the function that
// ends it and maps its error.
func (s *S3) call(ctx context.Context) (context.Context, func(error) error) {
	cctx, cancel := context.WithTimeout(ctx, s.bound)
	return cctx, func(err error) error {
		defer cancel()
		return timedOut(ctx, cctx, s.bound, err)
	}
}

func (s *S3) PutIfAbsent(ctx context.Context, key string, data []byte, crc32c uint32) error {
	if err := checkCRC(key, data, crc32c); err != nil {
		return err
	}
	var native [4]byte
	binary.BigEndian.PutUint32(native[:], crc32c)
	cctx, end := s.call(ctx)
	_, err := s.client.PutObject(cctx, &s3.PutObjectInput{
		Bucket:         aws.String(s.bucket),
		Key:            aws.String(key),
		Body:           bytes.NewReader(data),
		ContentLength:  aws.Int64(int64(len(data))),
		IfNoneMatch:    aws.String("*"),
		Metadata:       map[string]string{crcMetaKey: fmt.Sprintf("%08x", crc32c)},
		ChecksumCRC32C: aws.String(base64.StdEncoding.EncodeToString(native[:])),
	})
	err = end(err)
	if err != nil {
		if isPreconditionFailed(err) {
			return fmt.Errorf("%w: %s", ErrExists, key)
		}
		return fmt.Errorf("objstore: s3 put %s: %w", key, err)
	}
	return nil
}

func (s *S3) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	cctx, end := s.call(ctx)
	out, err := s.client.GetObject(cctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, 0, s.notFoundOr(OpGet, key, end(err))
	}
	data, err := readBody(out.Body, bodySize(out.ContentLength))
	out.Body.Close()
	if err = end(err); err != nil {
		return nil, 0, fmt.Errorf("objstore: s3 get %s: read body: %w", key, err)
	}
	crc, err := metaCRC(key, out.Metadata)
	if err != nil {
		return nil, 0, err
	}
	if err := checkCRC(key, data, crc); err != nil {
		return nil, 0, err
	}
	return data, crc, nil
}

// maxPresize bounds the buffer readBody allocates from a declared length
// alone; a longer body is read by growing.
const maxPresize = 1 << 30

// bodySize is the declared length of a response body, or -1 when the store
// sent none: a missing Content-Length means "unknown", not an empty body.
func bodySize(contentLength *int64) int64 {
	if contentLength == nil {
		return -1
	}
	return *contentLength
}

// readBody reads a whole object body of declared length size (negative:
// unknown) into one buffer of that size, rather than by io.ReadAll's
// doubling, which for an 8 MiB segment allocates and discards about as much
// again. A body longer or shorter than declared is an error.
func readBody(r io.Reader, size int64) ([]byte, error) {
	if size < 0 || size > maxPresize {
		return io.ReadAll(r)
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, fmt.Errorf("body shorter than its %d bytes: %w", size, err)
	}
	var one [1]byte
	if n, _ := io.ReadFull(r, one[:]); n != 0 {
		return nil, fmt.Errorf("body longer than its %d bytes", size)
	}
	return data, nil
}

func (s *S3) Head(ctx context.Context, key string) (int64, uint32, error) {
	cctx, end := s.call(ctx)
	out, err := s.client.HeadObject(cctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err = end(err); err != nil {
		return 0, 0, s.notFoundOr(OpHead, key, err)
	}
	crc, err := metaCRC(key, out.Metadata)
	if err != nil {
		return 0, 0, err
	}
	return aws.ToInt64(out.ContentLength), crc, nil
}

func (s *S3) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	return listAll(ctx, s, prefix)
}

// ListPages hands on each page of ListObjectsV2 as it arrives; each page is
// bounded on its own.
func (s *S3) ListPages(ctx context.Context, prefix, after string, fn func(page []ObjectInfo) error) error {
	in := &s3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket),
		Prefix: aws.String(prefix),
	}
	if after != "" {
		in.StartAfter = aws.String(after)
	}
	p := s3.NewListObjectsV2Paginator(s.client, in)
	fn = onceEach(after, fn)
	for p.HasMorePages() {
		cctx, end := s.call(ctx)
		out, err := p.NextPage(cctx)
		if err = end(err); err != nil {
			return fmt.Errorf("objstore: s3 list %s: %w", prefix, err)
		}
		if len(out.Contents) == 0 {
			continue
		}
		page := make([]ObjectInfo, len(out.Contents))
		for i, o := range out.Contents {
			page[i] = ObjectInfo{Key: aws.ToString(o.Key), Size: aws.ToInt64(o.Size)}
		}
		if err := fn(page); err != nil {
			return err
		}
	}
	return nil
}

func (s *S3) Delete(ctx context.Context, key string) error {
	cctx, end := s.call(ctx)
	_, err := s.client.DeleteObject(cctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err = end(err); err != nil {
		return fmt.Errorf("objstore: s3 delete %s: %w", key, err)
	}
	return nil
}

// ListDirs lists with the delimiter "/" page by page, each page bounded on
// its own.
func (s *S3) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	return listDirs(ctx, prefix, s.ListDirsPage)
}

// SetPageSize sets the MaxKeys of a page of ListDirs to n (for tests); n
// not positive restores the store's default (1000).
func (s *S3) SetPageSize(n int) {
	s.pageSize = int32(n)
}

// ListDirsPage is one ListObjectsV2 with the delimiter "/" from
// startAfter. It resumes by key and not by continuation token, so that
// Bounded can fetch each page by a call of its own: after the last entry
// of the page, past every key of a directory when the entry is one.
func (s *S3) ListDirsPage(ctx context.Context, prefix, startAfter string) ([]string, string, error) {
	in := &s3.ListObjectsV2Input{
		Bucket:    aws.String(s.bucket),
		Prefix:    aws.String(prefix),
		Delimiter: aws.String("/"),
	}
	if startAfter != "" {
		in.StartAfter = aws.String(startAfter)
	}
	if s.pageSize > 0 {
		in.MaxKeys = aws.Int32(s.pageSize)
	}
	cctx, end := s.call(ctx)
	out, err := s.client.ListObjectsV2(cctx, in)
	if err = end(err); err != nil {
		return nil, "", fmt.Errorf("objstore: s3 list dirs %s: %w", prefix, err)
	}
	dirs := make([]string, 0, len(out.CommonPrefixes))
	var next string
	for _, cp := range out.CommonPrefixes {
		dir := aws.ToString(cp.Prefix)
		dirs = append(dirs, dirName(prefix, dir))
		next = max(next, pastDir(dir))
	}
	if !aws.ToBool(out.IsTruncated) {
		return dirs, "", nil
	}
	if n := len(out.Contents); n > 0 {
		next = max(next, aws.ToString(out.Contents[n-1].Key))
	}
	if next == "" || next <= startAfter {
		return nil, "", fmt.Errorf("objstore: s3 list dirs %s: truncated page after %q does not advance", prefix, startAfter)
	}
	return dirs, next, nil
}

// DeleteMany deletes keys by DeleteObjects in requests of at most 1000
// keys, each bounded on its own; on a store that does not implement it,
// key by key (each delete bounded on its own), for this call and every
// later one.
func (s *S3) DeleteMany(ctx context.Context, keys []string) error {
	return deleteGroups(ctx, s, keys, s.deleteGroup, s.Delete)
}

func (s *S3) singly() bool { return s.singleDeletes.Load() }

// deleteGroup is one DeleteObjects; on an answer that the store does not
// implement it, the client turns to single deletes for good and the error
// wraps errNoBatchDelete.
func (s *S3) deleteGroup(ctx context.Context, keys []string) error {
	err := s.deleteObjects(ctx, keys)
	if isNotImplemented(err) {
		if !s.singleDeletes.Swap(true) && s.logf != nil {
			s.logf("object store: the bucket does not implement DeleteObjects (%v): deleting keys one by one from now on; each request of up to 1000 keys becomes that many DELETEs", err)
		}
		return fmt.Errorf("%w: %w", errNoBatchDelete, err)
	}
	return err
}

// deleteObjects is one quiet DeleteObjects of keys: the answer names only
// the keys that failed, gathered here into one error.
func (s *S3) deleteObjects(ctx context.Context, keys []string) error {
	ids := make([]types.ObjectIdentifier, len(keys))
	for i, k := range keys {
		ids[i] = types.ObjectIdentifier{Key: aws.String(k)}
	}
	cctx, end := s.call(ctx)
	out, err := s.client.DeleteObjects(cctx, &s3.DeleteObjectsInput{
		Bucket: aws.String(s.bucket),
		Delete: &types.Delete{Objects: ids, Quiet: aws.Bool(true)},
	})
	if err = end(err); err != nil {
		return fmt.Errorf("objstore: s3 delete many (%d keys): %w", len(keys), err)
	}
	if len(out.Errors) == 0 {
		return nil
	}
	named := make([]string, 0, s3FailedKeysNamed)
	for _, e := range out.Errors[:min(len(out.Errors), s3FailedKeysNamed)] {
		named = append(named, fmt.Sprintf("%s (%s: %s)", aws.ToString(e.Key), aws.ToString(e.Code), aws.ToString(e.Message)))
	}
	return fmt.Errorf("objstore: s3 delete many: %d of %d keys failed, first %s", len(out.Errors), len(keys), strings.Join(named, ", "))
}

// isNotImplemented reports whether err says the store does not implement
// the call.
func isNotImplemented(err error) bool {
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	switch apiErr.ErrorCode() {
	case s3CodeNotImplemented:
		return true
	}
	return false
}

// metaCRC parses the CRC-32C stored in an object's user metadata.
func metaCRC(key string, meta map[string]string) (uint32, error) {
	v, ok := meta[crcMetaKey]
	if !ok {
		return 0, fmt.Errorf("objstore: %s: missing %s metadata", key, crcMetaKey)
	}
	crc, err := strconv.ParseUint(v, 16, 32)
	if err != nil || len(v) != 8 {
		return 0, fmt.Errorf("objstore: %s: malformed %s metadata %q", key, crcMetaKey, v)
	}
	return uint32(crc), nil
}

func (s *S3) notFoundOr(op, key string, err error) error {
	if httpStatus(err) == http.StatusNotFound {
		return fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	return fmt.Errorf("objstore: s3 %s %s: %w", op, key, err)
}

func isPreconditionFailed(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode() == "PreconditionFailed" {
		return true
	}
	return httpStatus(err) == http.StatusPreconditionFailed
}

// httpStatus returns the HTTP status of a failed S3 call, or 0.
func httpStatus(err error) int {
	var re *awshttp.ResponseError
	if errors.As(err, &re) {
		return re.HTTPStatusCode()
	}
	return 0
}
