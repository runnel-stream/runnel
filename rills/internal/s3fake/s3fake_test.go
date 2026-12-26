package s3fake_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"runnel.stream/runnel/rills/internal/s3fake"
	"runnel.stream/runnel/rills/internal/s3x"
)

// oddKeys are keys whose escaping goes wrong easily.
var oddKeys = []string{"a b", "a+b", "a%2Fb", "ü", "/lead", "a//b", "q?x=1&y#z", "<&>\"'"}

func client(t *testing.T) *s3.Client {
	t.Helper()
	c, err := s3x.New(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func get(t *testing.T, c *s3.Client, bucket, key string) (string, *s3.GetObjectOutput) {
	t.Helper()
	out, err := c.GetObject(t.Context(), &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	if err != nil {
		t.Fatalf("get %q: %v", key, err)
	}
	defer out.Body.Close()
	b, err := io.ReadAll(out.Body)
	if err != nil {
		t.Fatalf("get %q: %v", key, err)
	}
	return string(b), out
}

func wantCode(t *testing.T, err error, code string) {
	t.Helper()
	var api smithy.APIError
	if !errors.As(err, &api) || api.ErrorCode() != code {
		t.Fatalf("want %s, got %v", code, err)
	}
}

func TestPutAndGetOddKeys(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	c := client(t)
	for _, k := range oddKeys {
		if _, err := c.PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String("b"), Key: &k,
			Body: strings.NewReader("body of " + k), ContentType: aws.String("text/x-odd")}); err != nil {
			t.Fatalf("put %q: %v", k, err)
		}
		body, ct, ok := f.Object("b", k)
		if !ok || body != "body of "+k || ct != "text/x-odd" {
			t.Fatalf("stored %q: %q %q %v", k, body, ct, ok)
		}
		got, out := get(t, c, "b", k)
		if got != "body of "+k || aws.ToString(out.ContentType) != "text/x-odd" {
			t.Fatalf("get %q: %q %q", k, got, aws.ToString(out.ContentType))
		}
		if e := aws.ToString(out.ETag); len(e) != 34 || e[0] != '"' || e[33] != '"' {
			t.Fatalf("etag %q", e)
		}
	}
	page, err := c.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{Bucket: aws.String("b"), Prefix: aws.String("a+")})
	if err != nil || len(page.Contents) != 1 || *page.Contents[0].Key != "a+b" {
		t.Fatalf("list: %v %+v", err, page)
	}
}

func TestEmptyBody(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	if _, err := client(t).PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String("b"), Key: aws.String("e"),
		Body: bytes.NewReader(nil)}); err != nil {
		t.Fatal(err)
	}
	if body, _, ok := f.Object("b", "e"); !ok || body != "" {
		t.Fatalf("%q %v", body, ok)
	}
}

func TestList(t *testing.T) {
	objects := map[string]string{"b/in/1": "1", "b/in/2": "22", "b/in/x/3": "3", "b/in/x/4": "4", "b/in/y/5": "5", "b/in/z": "z", "b/out": "o"}
	for _, k := range oddKeys {
		objects["odd/"+k] = k
	}
	f := s3fake.New(t, objects)
	if f.PageSize != 2 {
		t.Fatalf("PageSize %d", f.PageSize)
	}
	c := client(t)
	list := func(bucket, prefix, delim string) (keys, prefixes []string, pages int) {
		in := &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &prefix}
		if delim != "" {
			in.Delimiter = &delim
		}
		p := s3.NewListObjectsV2Paginator(c, in)
		for p.HasMorePages() {
			page, err := p.NextPage(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			pages++
			n := len(page.Contents) + len(page.CommonPrefixes)
			if n > 2 || int(aws.ToInt32(page.KeyCount)) != n {
				t.Fatalf("page of %d, KeyCount %d", n, aws.ToInt32(page.KeyCount))
			}
			for _, o := range page.Contents {
				keys = append(keys, *o.Key)
				if o.LastModified == nil || o.StorageClass != types.ObjectStorageClassStandard || !strings.HasPrefix(aws.ToString(o.ETag), `"`) ||
					aws.ToInt64(o.Size) != int64(len(objects[bucket+"/"+*o.Key])) {
					t.Fatalf("object %+v", o)
				}
			}
			for _, cp := range page.CommonPrefixes {
				prefixes = append(prefixes, *cp.Prefix)
			}
		}
		return
	}
	keys, prefixes, pages := list("b", "in/", "")
	if !slices.Equal(keys, []string{"in/1", "in/2", "in/x/3", "in/x/4", "in/y/5", "in/z"}) || prefixes != nil || pages != 3 {
		t.Fatalf("%q %q %d pages", keys, prefixes, pages)
	}
	keys, prefixes, pages = list("b", "in/", "/")
	if !slices.Equal(keys, []string{"in/1", "in/2", "in/z"}) || !slices.Equal(prefixes, []string{"in/x/", "in/y/"}) || pages != 3 {
		t.Fatalf("%q %q %d pages", keys, prefixes, pages)
	}
	if keys, _, pages = list("b", "none", ""); keys != nil || pages != 1 {
		t.Fatalf("%q %d pages", keys, pages)
	}
	keys, _, _ = list("odd", "", "")
	if want := slices.Sorted(slices.Values(oddKeys)); !slices.Equal(keys, want) {
		t.Fatalf("%q, want %q", keys, want)
	}
}

// Keys XML 1.0 cannot carry list with encoding-type=url, and only so.
func TestListURLEncoded(t *testing.T) {
	objects := map[string]string{}
	for _, k := range []string{"d\n+/1", "k\x01", "k\n", "k %", "k+", "p/q", "ü"} {
		objects["b/"+k] = ""
	}
	f := s3fake.New(t, objects)
	f.PageSize = 100
	c := client(t)
	page, err := c.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{Bucket: aws.String("b"), Delimiter: aws.String("/"), EncodingType: types.EncodingTypeUrl})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, o := range page.Contents {
		got = append(got, *o.Key)
	}
	for _, p := range page.CommonPrefixes {
		got = append(got, *p.Prefix)
	}
	if want := []string{"k%01", "k%0A", "k+%25", "k%2B", "%C3%BC", "d%0A%2B/", "p/"}; !slices.Equal(got, want) || page.EncodingType != types.EncodingTypeUrl {
		t.Fatalf("%q, encoding %q", got, page.EncodingType)
	}
	if _, err := c.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{Bucket: aws.String("b")}); err == nil {
		t.Fatal("a control character went through as XML")
	}
}

func TestRangeAndIfMatch(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/k": "0123456789"})
	c := client(t)
	_, whole := get(t, c, "b", "k")
	if aws.ToString(whole.ChecksumCRC32) == "" {
		t.Fatal("a whole object's answer has no checksum")
	}
	ranged := func(rng, match string) (*s3.GetObjectOutput, string, error) {
		out, err := c.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("b"), Key: aws.String("k"), Range: &rng, IfMatch: &match})
		if err != nil {
			return nil, "", err
		}
		defer out.Body.Close()
		b, err := io.ReadAll(out.Body)
		return out, string(b), err
	}
	for from, want := range map[string]string{"0": "0123456789", "4": "456789", "9": "9"} {
		out, got, err := ranged("bytes="+from+"-", *whole.ETag)
		if err != nil || got != want || aws.ToString(out.ContentRange) != "bytes "+from+"-9/10" || out.ChecksumCRC32 != nil {
			t.Fatalf("from %s: %v %q %+v", from, err, got, out)
		}
	}
	_, _, err := ranged("bytes=10-", *whole.ETag)
	wantCode(t, err, "InvalidRange")
	_, _, err = ranged("bytes=2-", `"other"`)
	wantCode(t, err, "PreconditionFailed")
	if n := f.Requests("GetObject"); n != 6 {
		t.Fatalf("%d requests", n)
	}
}

func TestCutBody(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/k": "0123456789"})
	f.CutBody("b", "k", 4, 1)
	c := client(t)
	out, err := c.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("b"), Key: aws.String("k")})
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	b, err := io.ReadAll(out.Body)
	if string(b) != "0123" || !errors.Is(err, io.ErrUnexpectedEOF) || aws.ToInt64(out.ContentLength) != 10 {
		t.Fatalf("%q, %v", b, err)
	}
	if got, _ := get(t, c, "b", "k"); got != "0123456789" {
		t.Fatalf("the second time: %q", got)
	}
}

func TestMissing(t *testing.T) {
	s3fake.New(t, map[string]string{"b/a": "a"})
	c, ctx := client(t), t.Context()
	_, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("b"), Key: aws.String("nope")})
	wantCode(t, err, "NoSuchKey")
	_, err = c.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("nope"), Key: aws.String("a")})
	wantCode(t, err, "NoSuchBucket")
	_, err = c.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String("nope")})
	wantCode(t, err, "NoSuchBucket")
	_, err = c.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("nope"), Key: aws.String("a"), Body: strings.NewReader("x")})
	wantCode(t, err, "NoSuchBucket")
	_, err = c.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String("nope"), Key: aws.String("a")})
	wantCode(t, err, "NoSuchBucket")
	_, err = c.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String("nope")})
	wantCode(t, err, "NotFound")
	if _, err = c.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String("b")}); err != nil {
		t.Fatal(err)
	}
}

// create starts an upload of b/k and returns its id.
func create(t *testing.T, c *s3.Client, key string) *string {
	t.Helper()
	up, err := c.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{Bucket: aws.String("b"), Key: &key, ContentType: aws.String("text/csv")})
	if err != nil {
		t.Fatal(err)
	}
	return up.UploadId
}

func part(ctx context.Context, c *s3.Client, key string, id *string, n int32, body string) (types.CompletedPart, error) {
	out, err := c.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String("b"), Key: &key, UploadId: id, PartNumber: &n, Body: strings.NewReader(body)})
	if err != nil {
		return types.CompletedPart{}, err
	}
	return types.CompletedPart{PartNumber: &n, ETag: out.ETag, ChecksumCRC32: out.ChecksumCRC32}, nil
}

func complete(c *s3.Client, key string, id *string, parts ...types.CompletedPart) error {
	_, err := c.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{Bucket: aws.String("b"), Key: &key, UploadId: id,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
	return err
}

func TestMultipart(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	c := client(t)
	big := strings.Repeat("0123456789abcdef", 5<<20/16)
	for _, key := range oddKeys {
		id := create(t, c, key)
		p2, err := part(t.Context(), c, key, id, 2, "tail")
		if err != nil {
			t.Fatal(err)
		}
		p1, err := part(t.Context(), c, key, id, 1, big)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, ok := f.Object("b", key); ok || f.Uploads() != 1 {
			t.Fatalf("before completion: object %v, %d uploads", ok, f.Uploads())
		}
		if err := complete(c, key, id, p1, p2); err != nil {
			t.Fatal(err)
		}
		body, ct, ok := f.Object("b", key)
		if !ok || body != big+"tail" || ct != "text/csv" || f.Uploads() != 0 {
			t.Fatalf("%q: ok %v, %d bytes, %q, %d uploads", key, ok, len(body), ct, f.Uploads())
		}
	}
}

func TestCompleteRefusals(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	c := client(t)
	id := create(t, c, "k")
	p1, err := part(t.Context(), c, "k", id, 1, "small")
	if err != nil {
		t.Fatal(err)
	}
	p2, err := part(t.Context(), c, "k", id, 2, "tail")
	if err != nil {
		t.Fatal(err)
	}
	wantCode(t, complete(c, "k", id, p1, p2), "EntityTooSmall")
	wantCode(t, complete(c, "k", id, p2, p1), "InvalidPartOrder")
	bad := p1
	bad.ETag = p2.ETag
	wantCode(t, complete(c, "k", id, bad), "InvalidPart")
	wantCode(t, complete(c, "k", aws.String("none"), p1), "NoSuchUpload")
	if _, _, ok := f.Object("b", "k"); ok || f.Uploads() != 1 {
		t.Fatalf("object %v, %d uploads", ok, f.Uploads())
	}
}

// MinPart lowers the smallest part, and still holds.
func TestMinPart(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	f.MinPart = 4
	c := client(t)
	for _, tc := range []struct{ first, code string }{{"abc", "EntityTooSmall"}, {"abcd", ""}} {
		id := create(t, c, "k")
		p1, err := part(t.Context(), c, "k", id, 1, tc.first)
		if err != nil {
			t.Fatal(err)
		}
		p2, err := part(t.Context(), c, "k", id, 2, "e")
		if err != nil {
			t.Fatal(err)
		}
		err = complete(c, "k", id, p1, p2)
		if tc.code != "" {
			wantCode(t, err, tc.code)
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if body, _, _ := f.Object("b", "k"); body != "abcde" {
		t.Fatalf("object %q", body)
	}
}

// S3 asks for the parts' checksums when the upload was created with a
// checksum algorithm, which the SDK does not do by itself.
func TestCompleteChecksums(t *testing.T) {
	s3fake.New(t, map[string]string{"b/": ""})
	c := client(t)
	id := create(t, c, "plain")
	p, err := part(t.Context(), c, "plain", id, 1, "x")
	if err != nil {
		t.Fatal(err)
	}
	p.ChecksumCRC32 = nil
	if err := complete(c, "plain", id, p); err != nil {
		t.Fatal(err)
	}

	up, err := c.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("k"),
		ChecksumAlgorithm: types.ChecksumAlgorithmCrc32})
	if err != nil {
		t.Fatal(err)
	}
	if p, err = part(t.Context(), c, "k", up.UploadId, 1, "x"); err != nil {
		t.Fatal(err)
	}
	bare := p
	bare.ChecksumCRC32 = nil
	wantCode(t, complete(c, "k", up.UploadId, bare), "InvalidRequest")
	if err := complete(c, "k", up.UploadId, p); err != nil {
		t.Fatal(err)
	}
}

// The fake checks the CRC-32 an upload is sent with.
func TestBadDigest(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	_, err := client(t).PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String("b"), Key: aws.String("k"),
		Body: strings.NewReader("x"), ChecksumCRC32: aws.String("AAAAAA==")})
	wantCode(t, err, "BadDigest")
	if _, _, ok := f.Object("b", "k"); ok {
		t.Fatal("stored")
	}
}

func TestAbort(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	c := client(t)
	id := create(t, c, "k")
	if _, err := part(t.Context(), c, "k", id, 1, "x"); err != nil {
		t.Fatal(err)
	}
	abort := func() error {
		_, err := c.AbortMultipartUpload(t.Context(), &s3.AbortMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("k"), UploadId: id})
		return err
	}
	if err := abort(); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := f.Object("b", "k"); ok || f.Uploads() != 0 {
		t.Fatalf("object %v, %d uploads", ok, f.Uploads())
	}
	wantCode(t, abort(), "NoSuchUpload")
	_, err := part(t.Context(), c, "k", id, 2, "x")
	wantCode(t, err, "NoSuchUpload")
}

func TestDenyAndFailPart(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/a": "a"})
	c := client(t)
	f.Deny("GetObject")
	_, err := c.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("b"), Key: aws.String("a")})
	wantCode(t, err, "AccessDenied")
	if _, err := c.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{Bucket: aws.String("b")}); err != nil {
		t.Fatal(err)
	}
	f.FailPart(2)
	id := create(t, c, "k")
	if _, err := part(t.Context(), c, "k", id, 1, "x"); err != nil {
		t.Fatal(err)
	}
	_, err = part(t.Context(), c, "k", id, 2, "y")
	wantCode(t, err, "InternalError")
}

// Over TLS the SDK sends bodies aws-chunked with a trailing checksum, large
// ones too; an empty one it sends as it is, its checksum in the header.
func TestTLS(t *testing.T) {
	f := s3fake.NewTLS(t, map[string]string{"b/": ""})
	c := client(t)
	for i, body := range []string{"", "abc", strings.Repeat("0123456789", 20_000)} {
		out, err := c.PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String("b"), Key: aws.String("k"), Body: strings.NewReader(body)})
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := get(t, c, "b", "k"); got != body || aws.ToString(out.ChecksumCRC32) == "" {
			t.Fatalf("%d bytes, want %d; checksum %q", len(got), len(body), aws.ToString(out.ChecksumCRC32))
		}
		if n := f.TrailerBodies(); n != i { // all but the empty one
			t.Fatalf("%d bodies with a trailer, want %d", n, i)
		}
	}
}

func TestChunkedBody(t *testing.T) {
	const crc = "NSRBwg==" // of "abc"
	for name, tc := range map[string]struct {
		body, length, sha string
		status            int
		code              string
	}{
		"right":          {"2\r\nab\r\n1\r\nc\r\n0\r\nx-amz-checksum-crc32:" + crc + "\r\n\r\n", "3", "", 200, ""},
		"wrong checksum": {"3\r\nabd\r\n0\r\nx-amz-checksum-crc32:" + crc + "\r\n\r\n", "3", "", 400, "BadDigest"},
		"no trailer":     {"3\r\nabc\r\n0\r\n\r\n", "3", "", 400, "MalformedTrailerError"},
		"cut":            {"3\r\nab", "3", "", 400, "IncompleteBody"},
		"wrong length":   {"3\r\nabc\r\n0\r\nx-amz-checksum-crc32:" + crc + "\r\n\r\n", "4", "", 400, "IncompleteBody"},
		"signed chunks":  {"", "0", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", 501, "NotImplemented"},
	} {
		t.Run(name, func(t *testing.T) {
			f := s3fake.New(t, map[string]string{"b/": ""})
			req, err := http.NewRequest(http.MethodPut, os.Getenv("AWS_ENDPOINT_URL_S3")+"/b/k", strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Encoding", "aws-chunked")
			req.Header.Set("X-Amz-Trailer", "x-amz-checksum-crc32")
			req.Header.Set("X-Amz-Decoded-Content-Length", tc.length)
			req.Header.Set("X-Amz-Content-Sha256", cmp.Or(tc.sha, "STREAMING-UNSIGNED-PAYLOAD-TRAILER"))
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			answer, _ := io.ReadAll(res.Body)
			body, _, ok := f.Object("b", "k")
			if res.StatusCode != tc.status || !strings.Contains(string(answer), tc.code) || ok != (tc.status == 200) || ok && body != "abc" {
				t.Fatalf("status %d, answer %s, object %v %q", res.StatusCode, answer, ok, body)
			}
		})
	}
}

// As S3, the fake answers with a part's checksum only when it was sent one.
func TestChecksumEchoedOnlyIfSent(t *testing.T) {
	for when, want := range map[string]bool{"when_supported": true, "when_required": false} {
		s3fake.New(t, map[string]string{"b/": ""})
		t.Setenv("AWS_REQUEST_CHECKSUM_CALCULATION", when)
		c := client(t)
		p, err := part(t.Context(), c, "k", create(t, c, "k"), 1, "x")
		if err != nil || (p.ChecksumCRC32 != nil) != want {
			t.Fatalf("%s: checksum %v, %v", when, p.ChecksumCRC32, err)
		}
	}
}

func TestDropAnswer(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/": ""})
	f.DropAnswer("PutObject", 100)
	c := client(t)
	_, err := c.PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String("b"), Key: aws.String("k"), Body: strings.NewReader("a")})
	var api smithy.APIError
	if err == nil || errors.As(err, &api) {
		t.Fatalf("got %v, want a network error", err)
	}
	if body, _, _ := f.Object("b", "k"); body != "a" {
		t.Fatalf("object %q", body)
	}
}

func TestDelay(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/a": "a"})
	f.Delay("GetObject", time.Hour)
	c := client(t)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	out, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("b"), Key: aws.String("a")})
	if err == nil {
		out.Body.Close()
		t.Fatal("the delayed operation answered")
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("took %v", d)
	}
	page, err := c.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{Bucket: aws.String("b")})
	if err != nil || len(page.Contents) != 1 {
		t.Fatalf("another operation: %v %+v", err, page)
	}
}

func TestDeleteObject(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/k": "x", "b/other": "y"})
	c := client(t)
	del := func() error {
		_, err := c.DeleteObject(t.Context(), &s3.DeleteObjectInput{Bucket: aws.String("b"), Key: aws.String("k")})
		return err
	}
	if err := del(); err != nil {
		t.Fatal(err)
	}
	_, _, gone := f.Object("b", "k")
	if _, _, other := f.Object("b", "other"); gone || !other {
		t.Error("the wrong object is gone")
	}
	if err := del(); err != nil { // as S3
		t.Errorf("a second time: %v", err)
	}
	if n := f.Requests("DeleteObject"); n != 2 {
		t.Errorf("%d requests, want 2", n)
	}
	f.Deny("DeleteObject")
	wantCode(t, del(), "AccessDenied")
}
