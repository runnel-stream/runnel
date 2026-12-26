// Package s3fake is a small in-memory stand-in for Amazon S3's REST API,
// for the S3 rills' tests: object reads (whole or from an offset, and cut
// short on demand), listing (prefix, delimiter,
// pages), single and multipart uploads, deletes. New points the AWS SDK at it
// through the environment. It checks no signature.
//
// It answers a request it does not know with 501 rather than guess.
//
// Over plain http (New) the SDK sends an upload's body as it is, with its
// CRC-32 in a header. Over TLS (NewTLS), as with S3 itself, it sends it
// aws-chunked with the CRC-32 in a trailer, unless it is empty. The fake checks both.
package s3fake

import (
	"bufio"
	"bytes"
	"crypto/md5"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/pem"
	"encoding/xml"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// What the fake's requests and answers carry and no log line may.
const (
	RequestID       = "FAKEREQUESTID0001"
	HostID          = "fake-host-id-0001"
	AccessKeyID     = "AKIAFAKEFAKEFAKE"
	SecretAccessKey = "fake-secret-access-key"
)

// minPart is S3's smallest part, the last one apart.
const minPart = 5 << 20

const crcHeader = "X-Amz-Checksum-Crc32"

// ops are the operations the fake knows, named as in the SDK.
var ops = []string{"GetObject", "HeadBucket", "ListObjectsV2", "PutObject", "DeleteObject",
	"CreateMultipartUpload", "UploadPart", "CompleteMultipartUpload", "AbortMultipartUpload"}

// Fake is the stand-in.
type Fake struct {
	// PageSize is the most keys and common prefixes a listing page holds;
	// set it before the first request.
	PageSize int
	// MinPart is the fewest bytes a part other than the last may have, S3's
	// 5 MiB; set it lower before the first request to upload small parts.
	MinPart int

	t        *testing.T
	mu       sync.Mutex
	buckets  map[string]map[string]object
	uploads  map[string]*upload
	lastID   int
	denied   map[string]bool
	failPart map[int]bool
	cuts     map[string]*cut          // bucket/key
	drops    map[string]int           // answers still to be dropped, by operation
	trailers int                      // bodies that came with a trailing checksum
	requests map[string]int           // by operation
	delays   map[string]time.Duration // by operation
	keyID    string
}

type object struct {
	data              []byte
	contentType, etag string
	modified          time.Time // zero: the fake's fixed time
}

func (o object) time() time.Time {
	if o.modified.IsZero() {
		return modified
	}
	return o.modified
}

// cut is how CutBody shortens the answers for an object.
type cut struct{ after, times int }

type upload struct {
	bucket, key, contentType string
	checksums                bool // created with x-amz-checksum-algorithm: CRC32
	parts                    map[int]part
}

type part struct {
	data      []byte
	etag, crc string
}

// New starts a stand-in with the objects given as "bucket/key" → content
// ("bucket/" makes an empty bucket; a bucket not named does not exist),
// points the SDK at it with t.Setenv and stops it when t ends. The
// environment has dummy keys and AWS_REGION us-east-1, and hides the
// machine's own AWS configuration.
func New(t *testing.T, objects map[string]string) *Fake {
	t.Helper()
	return start(t, objects, httptest.NewServer)
}

// NewTLS is New over TLS, with the server's certificate given to the SDK
// through AWS_CA_BUNDLE.
func NewTLS(t *testing.T, objects map[string]string) *Fake {
	t.Helper()
	var srv *httptest.Server
	f := start(t, objects, func(h http.Handler) *httptest.Server {
		srv = httptest.NewTLSServer(h)
		return srv
	})
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CA_BUNDLE", ca)
	return f
}

func start(t *testing.T, objects map[string]string, serve func(http.Handler) *httptest.Server) *Fake {
	t.Helper()
	f := &Fake{PageSize: 2, MinPart: minPart, t: t, buckets: map[string]map[string]object{}, uploads: map[string]*upload{},
		denied: map[string]bool{}, failPart: map[int]bool{},
		cuts: map[string]*cut{}, drops: map[string]int{}, requests: map[string]int{}, delays: map[string]time.Duration{}}
	for k, v := range objects {
		bucket, key, _ := strings.Cut(k, "/")
		if f.buckets[bucket] == nil {
			f.buckets[bucket] = map[string]object{}
		}
		if key != "" {
			f.buckets[bucket][key] = object{data: []byte(v), contentType: "binary/octet-stream", etag: etag([]byte(v))}
		}
	}
	srv := serve(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	none := filepath.Join(t.TempDir(), "none")
	for k, v := range map[string]string{
		"AWS_ENDPOINT_URL_S3": srv.URL, "AWS_ACCESS_KEY_ID": AccessKeyID, "AWS_SECRET_ACCESS_KEY": SecretAccessKey,
		"AWS_REGION": "us-east-1", "AWS_DEFAULT_REGION": "",
		"AWS_CONFIG_FILE": none, "AWS_SHARED_CREDENTIALS_FILE": none, "AWS_EC2_METADATA_DISABLED": "true",
		"AWS_PROFILE": "", "AWS_DEFAULT_PROFILE": "", "AWS_SESSION_TOKEN": "", "AWS_ACCESS_KEY": "", "AWS_SECRET_KEY": "",
		"AWS_CONTAINER_CREDENTIALS_FULL_URI": "", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI": "",
		"AWS_CONTAINER_AUTHORIZATION_TOKEN": "", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": "",
		"AWS_WEB_IDENTITY_TOKEN_FILE": "", "AWS_ROLE_ARN": "", "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "", "AWS_CA_BUNDLE": "",
	} {
		t.Setenv(k, v)
	}
	return f
}

// Object returns a stored object's content and content type.
func (f *Fake) Object(bucket, key string) (body string, contentType string, ok bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.buckets[bucket][key]
	return string(o.data), o.contentType, ok
}

// SetModified sets a stored object's time, in UTC.
func (f *Fake) SetModified(bucket, key string, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o := f.buckets[bucket][key]
	o.modified = at.UTC()
	f.buckets[bucket][key] = o
}

// Uploads counts the multipart uploads neither completed nor aborted.
func (f *Fake) Uploads() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.uploads)
}

// Deny makes the fake answer op, named as in the SDK (GetObject), with 403
// AccessDenied.
func (f *Fake) Deny(op string) {
	f.t.Helper()
	if !slices.Contains(ops, op) {
		f.t.Fatalf("s3fake: Deny(%q): no such operation", op)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.denied[op] = true
}

// FailPart makes the fake answer every upload of part n with 500.
func (f *Fake) FailPart(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failPart[n] = true
}

// CutBody makes the fake break the connection after the first after bytes
// of the body, for the next times GetObject answers for the object. The
// headers still promise the whole.
func (f *Fake) CutBody(bucket, key string, after, times int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cuts[bucket+"/"+key] = &cut{after, times}
}

// DropAnswer makes the fake do what the next times requests of op ask, and
// then close the connection without an answer. The SDK's retries count.
func (f *Fake) DropAnswer(op string, times int) {
	f.t.Helper()
	if !slices.Contains(ops, op) {
		f.t.Fatalf("s3fake: DropAnswer(%q): no such operation", op)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.drops[op] = times
}

// Delay makes the fake wait d before it does what a request of op, named as
// in the SDK, asks. A request whose client gives up first does nothing and
// is not counted.
func (f *Fake) Delay(op string, d time.Duration) {
	f.t.Helper()
	if !slices.Contains(ops, op) {
		f.t.Fatalf("s3fake: Delay(%q): no such operation", op)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.delays[op] = d
}

// TrailerBodies counts the uploaded bodies that came aws-chunked with a
// trailing checksum that was right.
func (f *Fake) TrailerBodies() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.trailers
}

// Requests counts the requests of op, named as in the SDK, answered or
// refused, the SDK's own retries included.
func (f *Fake) Requests(op string) int {
	f.t.Helper()
	if !slices.Contains(ops, op) {
		f.t.Fatalf("s3fake: Requests(%q): no such operation", op)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests[op]
}

// LastAccessKeyID is the access key id the last request was signed with.
func (f *Fake) LastAccessKeyID() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.keyID
}

// refusal is an error answer of S3.
type refusal struct {
	status        int
	code, message string
}

var (
	noSuchBucket = &refusal{http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist"}
	noSuchKey    = &refusal{http.StatusNotFound, "NoSuchKey", "The specified key does not exist."}
	noSuchUpload = &refusal{http.StatusNotFound, "NoSuchUpload", "The specified upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed."}
	accessDenied = &refusal{http.StatusForbidden, "AccessDenied", "Access Denied"}
	internal     = &refusal{http.StatusInternalServerError, "InternalError", "We encountered an internal error. Please try again."}
	badDigest    = &refusal{http.StatusBadRequest, "BadDigest", "The CRC32 you specified did not match the calculated checksum."}
	incomplete   = &refusal{http.StatusBadRequest, "IncompleteBody", "The request body terminated unexpectedly"}
	invalidPart  = &refusal{http.StatusBadRequest, "InvalidPart", "One or more of the specified parts could not be found."}
	partOrder    = &refusal{http.StatusBadRequest, "InvalidPartOrder", "The list of parts was not in ascending order."}
	tooSmall     = &refusal{http.StatusBadRequest, "EntityTooSmall", "Your proposed upload is smaller than the minimum allowed size"}
	changed      = &refusal{http.StatusPreconditionFailed, "PreconditionFailed", "At least one of the pre-conditions you specified did not hold"}
	badRange     = &refusal{http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The requested range is not satisfiable"}
	badXML       = &refusal{http.StatusBadRequest, "MalformedXML", "The XML you provided was not well-formed"}
)

func unknown(what string) *refusal {
	return &refusal{http.StatusNotImplemented, "NotImplemented", "s3fake: " + what}
}

// cutHeader tells serve, from handle, where to cut the body; it is not sent.
const cutHeader = "S3fake-Cut"

// dropHeader tells serve, from handle, to send no answer.
const dropHeader = "S3fake-Drop"

var rangeRE = regexp.MustCompile(`^bytes=(\d+)-$`)

var credentialRE = regexp.MustCompile(`Credential=([^/]+)/`)

func (f *Fake) serve(w http.ResponseWriter, r *http.Request) {
	// The body is read before the lock: a slow upload holds nobody up.
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return // the client went away
	}
	if d := f.delay(r); d > 0 {
		select {
		case <-time.After(d):
		case <-r.Context().Done():
			return
		}
	}
	// Answered into memory under the lock and sent after it: a client that
	// does not read its answer holds nobody up either.
	rec := httptest.NewRecorder()
	f.answer(rec, r, body)
	if rec.Header().Get(dropHeader) != "" {
		panic(http.ErrAbortHandler) // closes the connection
	}
	for k, v := range rec.Header() {
		w.Header()[k] = v
	}
	content := rec.Body.Bytes()
	after := w.Header().Get(cutHeader)
	w.Header().Del(cutHeader)
	w.WriteHeader(rec.Code)
	if n, err := strconv.Atoi(after); err == nil && n < len(content) {
		w.Write(content[:n])
		http.NewResponseController(w).Flush()
		panic(http.ErrAbortHandler) // closes the connection
	}
	w.Write(content)
}

// delay is how long to wait before r is answered.
func (f *Fake) delay(r *http.Request) time.Duration {
	_, key, _ := strings.Cut(strings.TrimPrefix(r.URL.EscapedPath(), "/"), "/")
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.delays[operation(r.Method, key, r.URL.Query())]
}

func (f *Fake) answer(w http.ResponseWriter, r *http.Request, body []byte) {
	w.Header().Set("X-Amz-Request-Id", RequestID)
	w.Header().Set("X-Amz-Id-2", HostID)
	f.mu.Lock()
	defer f.mu.Unlock()
	if m := credentialRE.FindStringSubmatch(r.Header.Get("Authorization")); m != nil {
		f.keyID = m[1]
	}
	if no := f.handle(w, r, body); no != nil {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(no.status)
		writeXML(w, struct {
			XMLName                          xml.Name `xml:"Error"`
			Code, Message, RequestId, HostId string
		}{Code: no.code, Message: no.message, RequestId: RequestID, HostId: HostID})
	}
}

// handle answers r, or returns the refusal to answer with. f.mu is held.
func (f *Fake) handle(w http.ResponseWriter, r *http.Request, body []byte) *refusal {
	rawBucket, rawKey, _ := strings.Cut(strings.TrimPrefix(r.URL.EscapedPath(), "/"), "/")
	bucket, err1 := url.PathUnescape(rawBucket)
	key, err2 := url.PathUnescape(rawKey)
	q := r.URL.Query()
	op := operation(r.Method, key, q)
	if err1 != nil || err2 != nil || op == "" {
		return unknown("unhandled " + r.Method + " " + r.URL.String())
	}
	f.requests[op]++
	if f.drops[op] > 0 {
		f.drops[op]--
		w.Header().Set(dropHeader, "1")
	}
	if f.denied[op] {
		return accessDenied
	}
	objects := f.buckets[bucket]
	if objects == nil {
		return noSuchBucket
	}
	var up *upload
	if q.Has("uploadId") {
		if up = f.uploads[q.Get("uploadId")]; up == nil || up.bucket != bucket || up.key != key {
			return noSuchUpload
		}
	}
	switch op {
	case "HeadBucket":
	case "ListObjectsV2":
		return f.list(w, bucket, objects, q)
	case "GetObject":
		o, ok := objects[key]
		if !ok {
			return noSuchKey
		}
		if m := r.Header.Get("If-Match"); m != "" && strings.Trim(m, `"`) != strings.Trim(o.etag, `"`) {
			return changed
		}
		data := o.data
		status := http.StatusOK
		if rng := r.Header.Get("Range"); rng != "" {
			m := rangeRE.FindStringSubmatch(rng)
			if m == nil {
				return unknown("Range " + rng)
			}
			from, err := strconv.Atoi(m[1])
			if err != nil || from >= len(data) {
				return badRange
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", from, len(data)-1, len(data)))
			data, status = data[from:], http.StatusPartialContent
		} else if r.Header.Get("X-Amz-Checksum-Mode") == "ENABLED" && !strings.Contains(o.etag, "-") {
			// As S3: the checksum is of the whole object, so a range has none.
			w.Header().Set(crcHeader, crcOf(data))
		}
		if c := f.cuts[bucket+"/"+key]; c != nil && c.times > 0 {
			c.times--
			w.Header().Set(cutHeader, strconv.Itoa(c.after))
		}
		w.Header().Set("Content-Type", o.contentType)
		w.Header().Set("ETag", o.etag)
		w.Header().Set("Last-Modified", o.time().Format(http.TimeFormat))
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(status)
		w.Write(data)
	case "PutObject":
		body, sent, no := f.checkBody(r, body)
		if no != nil {
			return no
		}
		o := object{data: body, contentType: contentType(r), etag: etag(body)}
		objects[key] = o
		w.Header().Set("ETag", o.etag)
		if sent != "" {
			w.Header().Set(crcHeader, sent)
		}
	case "DeleteObject":
		delete(objects, key) // one that is not there is no error
		w.WriteHeader(http.StatusNoContent)
	case "CreateMultipartUpload":
		alg := r.Header.Get("X-Amz-Checksum-Algorithm")
		if alg != "" && alg != "CRC32" {
			return unknown("checksum algorithm " + alg)
		}
		f.lastID++
		id := "upload-" + strconv.Itoa(f.lastID)
		f.uploads[id] = &upload{bucket: bucket, key: key, contentType: contentType(r), checksums: alg != "", parts: map[int]part{}}
		w.Header().Set("Content-Type", "application/xml")
		writeXML(w, struct {
			XMLName               xml.Name `xml:"InitiateMultipartUploadResult"`
			Bucket, Key, UploadId string
		}{Bucket: bucket, Key: key, UploadId: id})
	case "UploadPart":
		n, err := strconv.Atoi(q.Get("partNumber"))
		if err != nil || n < 1 || n > 10000 {
			return &refusal{http.StatusBadRequest, "InvalidArgument", "Part number must be an integer between 1 and 10000, inclusive"}
		}
		if f.failPart[n] {
			return internal
		}
		body, sent, no := f.checkBody(r, body)
		if no != nil {
			return no
		}
		p := part{body, etag(body), crcOf(body)}
		up.parts[n] = p
		w.Header().Set("ETag", p.etag)
		if sent != "" { // as S3: a checksum not sent is not made up
			w.Header().Set(crcHeader, sent)
		}
	case "CompleteMultipartUpload":
		o, no := up.assemble(body, f.MinPart)
		if no != nil {
			return no
		}
		objects[key] = o
		delete(f.uploads, q.Get("uploadId"))
		w.Header().Set("Content-Type", "application/xml")
		writeXML(w, struct {
			XMLName           xml.Name `xml:"CompleteMultipartUploadResult"`
			Bucket, Key, ETag string
		}{Bucket: bucket, Key: key, ETag: o.etag})
	case "AbortMultipartUpload":
		delete(f.uploads, q.Get("uploadId"))
		w.WriteHeader(http.StatusNoContent)
	}
	return nil
}

// operation names the operation of a request, "" when the fake has none.
func operation(method, key string, q url.Values) string {
	switch {
	case key == "" && method == http.MethodHead:
		return "HeadBucket"
	case key == "" && method == http.MethodGet && q.Get("list-type") == "2":
		return "ListObjectsV2"
	case key == "":
		return ""
	case method == http.MethodGet:
		return "GetObject"
	case method == http.MethodPut && q.Has("uploadId"):
		return "UploadPart"
	case method == http.MethodPut:
		return "PutObject"
	case method == http.MethodPost && q.Has("uploads"):
		return "CreateMultipartUpload"
	case method == http.MethodPost && q.Has("uploadId"):
		return "CompleteMultipartUpload"
	case method == http.MethodDelete && q.Has("uploadId"):
		return "AbortMultipartUpload"
	case method == http.MethodDelete:
		return "DeleteObject"
	}
	return ""
}

// modified is every object's time but for SetModified.
var modified = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

func contentType(r *http.Request) string {
	if ct := r.Header.Get("Content-Type"); ct != "" {
		return ct
	}
	return "binary/octet-stream"
}

func etag(data []byte) string {
	sum := md5.Sum(data)
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

func crcOf(data []byte) string {
	return base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, crc32.ChecksumIEEE(data)))
}

// checkBody returns the content of an upload's body, decoded if it is
// aws-chunked, and the CRC-32 it was sent with, in a header or a trailer
// ("" for none), which it checks. f.mu is held.
func (f *Fake) checkBody(r *http.Request, body []byte) (content []byte, sent string, no *refusal) {
	sent = r.Header.Get(crcHeader)
	sha := r.Header.Get("X-Amz-Content-Sha256")
	chunked := strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked")
	trailing := sha == "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
	switch {
	case !chunked && !strings.HasPrefix(sha, "STREAMING-"):
	case !chunked || !trailing || !strings.EqualFold(r.Header.Get("X-Amz-Trailer"), crcHeader):
		return nil, "", unknown("streamed body: Content-Encoding " + r.Header.Get("Content-Encoding") +
			", X-Amz-Content-Sha256 " + sha + ", X-Amz-Trailer " + r.Header.Get("X-Amz-Trailer"))
	default:
		if body, sent, no = unchunk(body); no != nil {
			return nil, "", no
		}
		if r.Header.Get("X-Amz-Decoded-Content-Length") != strconv.Itoa(len(body)) {
			return nil, "", incomplete
		}
	}
	if sent != "" && sent != crcOf(body) {
		return nil, "", badDigest
	}
	if chunked {
		f.trailers++
	}
	return body, sent, nil
}

// unchunk decodes an aws-chunked body, HTTP's chunks and then a trailer
// with the CRC-32 of the content.
func unchunk(body []byte) (content []byte, crc string, no *refusal) {
	br := bufio.NewReader(bytes.NewReader(body))
	content, err := io.ReadAll(httputil.NewChunkedReader(br)) // leaves the trailer
	if err != nil {
		return nil, "", incomplete
	}
	trailer, _ := io.ReadAll(br)
	line, ok := strings.CutSuffix(string(trailer), "\r\n\r\n")
	name, crc, _ := strings.Cut(line, ":")
	if !ok || !strings.EqualFold(name, crcHeader) || crc == "" {
		return nil, "", &refusal{http.StatusBadRequest, "MalformedTrailerError", "The request contained trailing data that was not well-formed or did not conform to our published schema."}
	}
	return content, crc, nil
}

// assemble joins the parts a CompleteMultipartUpload names; all but the
// last must have minPart bytes.
func (u *upload) assemble(body []byte, minPart int) (object, *refusal) {
	var req struct {
		Part []struct {
			PartNumber          int
			ETag, ChecksumCRC32 string
		}
	}
	if err := xml.Unmarshal(body, &req); err != nil || len(req.Part) == 0 {
		return object{}, badXML
	}
	o := object{contentType: u.contentType}
	var sums []byte
	for i, ref := range req.Part[1:] {
		if ref.PartNumber <= req.Part[i].PartNumber {
			return object{}, partOrder
		}
	}
	for i, ref := range req.Part {
		p, ok := u.parts[ref.PartNumber]
		if !ok || strings.Trim(ref.ETag, `"`) != strings.Trim(p.etag, `"`) {
			return object{}, invalidPart
		}
		if u.checksums && ref.ChecksumCRC32 == "" {
			return object{}, &refusal{http.StatusBadRequest, "InvalidRequest", fmt.Sprintf("The upload was created using a crc32 checksum. "+
				"The complete request must include the checksum for each part. It was missing for part %d in the request.", ref.PartNumber)}
		}
		if ref.ChecksumCRC32 != "" && ref.ChecksumCRC32 != p.crc {
			return object{}, invalidPart
		}
		if i < len(req.Part)-1 && len(p.data) < minPart {
			return object{}, tooSmall
		}
		o.data = append(o.data, p.data...)
		sum := md5.Sum(p.data)
		sums = append(sums, sum[:]...)
	}
	o.etag = strings.TrimSuffix(etag(sums), `"`) + "-" + strconv.Itoa(len(req.Part)) + `"`
	return o, nil
}

type listed struct {
	Key          text
	LastModified string
	ETag         string
	Size         int
	StorageClass string
}

type commonPrefix struct{ Prefix text }

// text is an element's content, escaped already.
type text struct {
	XML string `xml:",innerxml"`
}

// plain escapes s as S3 does. A character XML 1.0 cannot carry becomes a
// reference no parser takes, where encoding/xml would replace it.
func plain(s string) text {
	var b strings.Builder
	for _, r := range s {
		if r < 0x20 && r != '\t' && r != '\n' && r != '\r' {
			fmt.Fprintf(&b, "&#x%x;", r)
		} else {
			xml.EscapeText(&b, []byte(string(r)))
		}
	}
	return text{b.String()}
}

// urlEncoded encodes s as S3 does for encoding-type=url: a space is +, and
// a / stays.
func urlEncoded(s string) text {
	return text{strings.ReplaceAll(url.QueryEscape(s), "%2F", "/")}
}

func (f *Fake) list(w http.ResponseWriter, bucket string, objects map[string]object, q url.Values) *refusal {
	for _, p := range []string{"start-after", "fetch-owner"} {
		if q.Has(p) {
			return unknown("list parameter " + p)
		}
	}
	encode := plain
	switch e := q.Get("encoding-type"); e {
	case "":
	case "url":
		encode = urlEncoded
	default:
		return unknown("encoding-type " + e)
	}
	prefix, delim := q.Get("prefix"), q.Get("delimiter")
	size := f.PageSize
	if s := q.Get("max-keys"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			return unknown("max-keys " + s)
		}
		size = min(size, n)
	}
	// The token is the last entry of the page before, not in clear.
	after, err := base64.URLEncoding.DecodeString(q.Get("continuation-token"))
	if err != nil {
		return &refusal{http.StatusBadRequest, "InvalidArgument", "The continuation token provided is incorrect"}
	}
	isPrefix := map[string]bool{} // entry → a common prefix, not a key
	for key := range objects {
		rest, ok := strings.CutPrefix(key, prefix)
		if !ok {
			continue
		}
		if i := strings.Index(rest, delim); delim != "" && i >= 0 {
			isPrefix[prefix+rest[:i+len(delim)]] = true
		} else {
			isPrefix[key] = false
		}
	}
	var entries []string
	for e := range isPrefix {
		if e > string(after) {
			entries = append(entries, e)
		}
	}
	slices.Sort(entries) // by bytes, as S3 does
	res := struct {
		XMLName               xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListBucketResult"`
		Name                  string
		Prefix                text
		Delimiter             *text
		EncodingType          string `xml:",omitempty"`
		KeyCount, MaxKeys     int
		IsTruncated           bool
		NextContinuationToken string `xml:",omitempty"`
		Contents              []listed
		CommonPrefixes        []commonPrefix
	}{Name: bucket, Prefix: encode(prefix), EncodingType: q.Get("encoding-type"), MaxKeys: size}
	if delim != "" {
		d := encode(delim)
		res.Delimiter = &d
	}
	if len(entries) > size {
		entries = entries[:size]
		res.IsTruncated = true
		res.NextContinuationToken = base64.URLEncoding.EncodeToString([]byte(entries[size-1]))
	}
	res.KeyCount = len(entries)
	for _, e := range entries {
		if isPrefix[e] {
			res.CommonPrefixes = append(res.CommonPrefixes, commonPrefix{encode(e)})
			continue
		}
		o := objects[e]
		res.Contents = append(res.Contents, listed{encode(e), o.time().Format("2006-01-02T15:04:05.000Z"), o.etag, len(o.data), "STANDARD"})
	}
	w.Header().Set("Content-Type", "application/xml")
	writeXML(w, res)
	return nil
}

func writeXML(w io.Writer, v any) {
	io.WriteString(w, xml.Header)
	xml.NewEncoder(w).Encode(v)
}
