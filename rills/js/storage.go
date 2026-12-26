package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	gcs "cloud.google.com/go/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/dop251/goja"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"

	"runnel.stream/runnel/rills/internal/gcsx"
	"runnel.stream/runnel/rills/internal/jsvm"
	"runnel.stream/runnel/rills/internal/s3x"
)

// cloud reads, writes and lists the objects of one kind of URL. Errors are
// the client's own: explain puts them in words.
type cloud interface {
	// read returns the first limit bytes of an object, or all if it is
	// shorter.
	read(ctx context.Context, bucket, key string, limit int64) ([]byte, error)
	write(ctx context.Context, bucket, key, text, contentType string) error
	// list calls each for the objects under prefix, in key order, until it
	// returns false.
	list(ctx context.Context, bucket, prefix string, each func(item) bool) error
	explain(err error) string
}

// item is an object of a listing.
type item struct {
	url     string
	size    int64
	updated time.Time
}

// storageAPI is the code's storage global.
type storageAPI struct {
	vm        *jsvm.VM
	node      context.Context // the clients'; a call's requests have the call's
	region    string
	readBytes int64
	listItems int
	newError  goja.Value // the Error constructor, as it was before the code ran

	// Made on first use; one that could not be made is tried again.
	gcs *gcsCloud
	s3  *s3Cloud
}

// installStorage sets the global storage of vm: read, write and list for
// gs:// and s3:// URLs. closeClients releases what its calls opened.
func installStorage(ctx context.Context, vm *jsvm.VM, cfg config) (closeClients func(), err error) {
	readBytes, listItems, err := cfg.limits()
	if err != nil {
		return nil, err
	}
	s := &storageAPI{vm: vm, node: ctx, region: cfg.Region, readBytes: readBytes, listItems: listItems, newError: vm.Get("Error")}
	o := vm.NewObject()
	for _, f := range []struct {
		name string
		call func(goja.FunctionCall) goja.Value
	}{{"read", s.read}, {"write", s.write}, {"list", s.list}} {
		if err := o.Set(f.name, f.call); err != nil {
			return nil, fmt.Errorf("storage: %v", err)
		}
	}
	if err := vm.Set("storage", o); err != nil {
		return nil, fmt.Errorf("storage: %v", err)
	}
	return func() {
		if s.gcs != nil {
			_ = s.gcs.client.Close()
		}
	}, nil
}

func (s *storageAPI) read(call goja.FunctionCall) goja.Value {
	ctx := s.vm.CallContext()
	t := s.target("read", call.Argument(0), false)
	c := s.cloud(t)
	b, err := c.read(ctx, t.bucket, t.key, s.readBytes+1)
	switch {
	case err != nil:
		s.failed(ctx, "read", t, c.explain(err))
	case int64(len(b)) > s.readBytes:
		s.throw("%s: larger than maxReadBytes (%d bytes)", t.log, s.readBytes)
	case !utf8.Valid(b):
		s.throw("%s: not valid UTF-8", t.log)
	}
	return s.vm.ToValue(string(b))
}

func (s *storageAPI) write(call goja.FunctionCall) goja.Value {
	ctx := s.vm.CallContext()
	t := s.target("write", call.Argument(0), false)
	js, ok := call.Argument(1).(goja.String)
	if !ok {
		s.throw("storage.write: text must be a string (JSON.stringify makes one)")
	}
	text := js.String()
	if !faithful(js, text) {
		s.throw("storage.write: text %s", notUTF8)
	}
	contentType := s.contentType(call.Argument(2))
	if contentType == "" {
		contentType = http.DetectContentType([]byte(text[:min(len(text), 512)])) // it looks at no more
	}
	c := s.cloud(t)
	if err := c.write(ctx, t.bucket, t.key, text, contentType); err != nil {
		s.failed(ctx, "write", t, c.explain(err))
	}
	return goja.Undefined()
}

// contentType is the contentType of write's options, "" when they have
// none.
func (s *storageAPI) contentType(options goja.Value) string {
	if goja.IsUndefined(options) || goja.IsNull(options) {
		return ""
	}
	const bad = "storage.write: options may hold only contentType, a string"
	o, ok := options.(*goja.Object)
	if !ok {
		s.throw(bad)
	}
	contentType := ""
	for _, k := range o.Keys() {
		v := o.Get(k)
		if k == "contentType" && goja.IsUndefined(v) {
			continue
		}
		str, ok := v.(goja.String)
		if k != "contentType" || !ok || strings.ContainsFunc(str.String(), unicode.IsControl) {
			s.throw(bad)
		}
		contentType = str.String()
	}
	return contentType
}

func (s *storageAPI) list(call goja.FunctionCall) goja.Value {
	ctx := s.vm.CallContext()
	t := s.target("list", call.Argument(0), true)
	c := s.cloud(t)
	var items []any
	more := false
	err := c.list(ctx, t.bucket, t.key, func(it item) bool {
		if len(items) == s.listItems {
			more = true
			return false
		}
		// Not a Go map: the members' order must be the same in a replay.
		o := s.vm.NewObject()
		_ = o.Set("url", it.url)
		_ = o.Set("size", it.size)
		_ = o.Set("updated", it.updated.UTC().Format(time.RFC3339Nano))
		items = append(items, o)
		return true
	})
	if err != nil {
		s.failed(ctx, "list", t, c.explain(err))
	}
	if more {
		s.throw("%s: more than maxListItems (%d) objects", t.log, s.listItems)
	}
	return s.vm.NewArray(items...)
}

// target is what a URL names.
type target struct {
	scheme, bucket, key string
	log                 string // the URL, for messages
}

// target splits the URL given to the function fn. The key is what follows
// the bucket's slash, as it is; only a prefix may be empty.
func (s *storageAPI) target(fn string, v goja.Value, prefix bool) target {
	js, ok := v.(goja.String)
	if !ok {
		s.throw("storage.%s: url must be a string", fn)
	}
	u := js.String()
	if !faithful(js, u) {
		s.throw("storage.%s: url %s", fn, notUTF8)
	}
	scheme, rest, _ := strings.Cut(u, "://")
	bucket, key, slash := strings.Cut(rest, "/")
	t := target{scheme: scheme, bucket: bucket, key: key}
	switch scheme {
	case "gs":
		t.log = gcsx.LogURL(bucket, key)
	case "s3":
		t.log = s3x.LogURL(bucket, key)
	}
	if t.log == "" || !slash || bucket == "" || key == "" && !prefix {
		s.throw("storage.%s: %q is not gs://bucket/key or s3://bucket/key", fn, u)
	}
	if scheme == "s3" && (strings.HasSuffix(bucket, "--x-s3") || strings.HasSuffix(bucket, "--xa-s3")) {
		s.throw("%s: S3 directory buckets are not supported", t.log)
	}
	return t
}

const notUTF8 = "holds a lone surrogate or bytes that are not UTF-8"

// faithful says whether text, js as UTF-8, is the same text. JavaScript
// strings may hold halves of surrogate pairs, each of which becomes U+FFFD,
// so that two keys could be one; an input line may hold any bytes.
func faithful(js goja.String, text string) bool {
	if !strings.ContainsRune(text, utf8.RuneError) { // as nearly always
		return true
	}
	if !utf8.ValidString(text) {
		return false
	}
	for i, n := 0, js.Length(); i < n; i++ {
		switch c := js.CharAt(i); {
		case c >= 0xd800 && c < 0xdc00 && i+1 < n && js.CharAt(i+1) >= 0xdc00 && js.CharAt(i+1) < 0xe000:
			i++ // a pair
		case c >= 0xd800 && c < 0xe000:
			return false
		}
	}
	return true
}

// newGCS makes the GCS client (tests see that it is not called).
var newGCS = func(ctx context.Context, opts ...option.ClientOption) (*gcs.Client, error) {
	return gcsx.NewClient(ctx, "runnel-js", opts...)
}

// cloud is the client for t, made if it is the first of its kind. Neither
// ever has the identity of the machine the node runs on.
func (s *storageAPI) cloud(t target) cloud {
	if t.scheme == "gs" {
		if s.gcs == nil {
			if !gcsx.Configured() {
				s.throw("%s: %v", t.log, gcsx.ErrNoCredentials)
			}
			client, err := newGCS(s.node)
			if err != nil {
				s.throw("%s: %s", t.log, gcsx.Explain(err))
			}
			s.gcs = &gcsCloud{client}
		}
		return s.gcs
	}
	if s.s3 == nil {
		client, err := s3x.New(s.node, s.region, s3x.WithoutInstanceRole())
		if err != nil {
			s.throw("%s: %v", t.log, err) // in words already
		}
		s.s3 = &s3Cloud{client}
	}
	return s.s3
}

// failed throws the failure of the function fn for t, and tells the VM when
// it is that the call was cut off.
func (s *storageAPI) failed(ctx context.Context, fn string, t target, reason string) {
	if ctx.Err() != nil {
		s.vm.Cut("storage." + fn + " " + t.log)
	}
	s.throw("%s: %s", t.log, reason)
}

// throw throws a JavaScript Error out of the Go function the code called.
func (s *storageAPI) throw(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	e, err := s.vm.New(s.newError, s.vm.ToValue(msg))
	if err != nil {
		panic(s.vm.NewGoError(errors.New(msg)))
	}
	panic(e)
}

type gcsCloud struct{ client *gcs.Client }

func (c *gcsCloud) explain(err error) string { return gcsx.Explain(err) }

func (c *gcsCloud) read(ctx context.Context, bucket, key string, limit int64) (b []byte, err error) {
	err = gcsx.Retry(ctx, func() error {
		return gcsx.Read(ctx, c.client.Bucket(bucket).Object(key), func(r io.Reader) (err error) {
			b, err = io.ReadAll(io.LimitReader(r, limit))
			return err
		})
	})
	return b, err
}

// write may write the object twice, the same both times, when the answer
// to the first is lost.
func (c *gcsCloud) write(ctx context.Context, bucket, key, text, contentType string) error {
	return gcsx.Retry(ctx, func() error {
		w := c.client.Bucket(bucket).Object(key).NewWriter(ctx)
		w.ContentType = contentType
		w.ChunkSize = 0 // one request; the default would take 16 MiB per call
		_, err := io.WriteString(w, text)
		if cerr := w.Close(); err == nil {
			err = cerr
		}
		return err
	})
}

// listPage is the most objects GCS lists in one answer.
const listPage = 1000

func (c *gcsCloud) list(ctx context.Context, bucket, prefix string, each func(item) bool) error {
	q := &gcs.Query{Prefix: prefix}
	if err := q.SetAttrSelection([]string{"Name", "Size", "Updated"}); err != nil {
		return err
	}
	for token := ""; ; {
		var page []*gcs.ObjectAttrs
		var next string
		err := gcsx.Retry(ctx, func() (err error) {
			page = nil
			// An iterator that failed stays failed: each attempt has its own.
			next, err = iterator.NewPager(c.client.Bucket(bucket).Objects(ctx, q), listPage, token).NextPage(&page)
			return err
		})
		if err != nil {
			return err
		}
		for _, o := range page {
			if !each(item{gcsx.URL(bucket, o.Name), o.Size, o.Updated}) {
				return nil
			}
		}
		if next == "" {
			return nil
		}
		token = next
	}
}

type s3Cloud struct{ client *s3.Client }

func (c *s3Cloud) explain(err error) string { return s3x.Explain(err) }

func (c *s3Cloud) read(ctx context.Context, bucket, key string, limit int64) ([]byte, error) {
	out, err := c.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	if err != nil {
		return nil, err
	}
	defer out.Body.Close()
	return io.ReadAll(io.LimitReader(out.Body, limit))
}

func (c *s3Cloud) write(ctx context.Context, bucket, key, text, contentType string) error {
	_, err := c.client.PutObject(ctx, &s3.PutObjectInput{Bucket: &bucket, Key: &key,
		ContentType: &contentType, Body: bytes.NewReader([]byte(text))})
	return err
}

func (c *s3Cloud) list(ctx context.Context, bucket, prefix string, each func(item) bool) error {
	for page, err := range s3x.Pages(ctx, c.client, &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &prefix}) {
		if err != nil {
			return err
		}
		for _, o := range page.Contents {
			if !each(item{s3x.URL(bucket, aws.ToString(o.Key)), aws.ToInt64(o.Size), aws.ToTime(o.LastModified)}) {
				return nil
			}
		}
	}
	return nil
}
