package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gcs "cloud.google.com/go/storage"
	"google.golang.org/api/option"

	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/rills/internal/gcsfake"
	"runnel.stream/runnel/rills/internal/rilltest"
	"runnel.stream/runnel/rills/internal/s3fake"
)

// jsConfig is a config with code and the given fields.
func jsConfig(t *testing.T, code string, more map[string]any) string {
	t.Helper()
	m := map[string]any{"code": code}
	maps.Copy(m, more)
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

const oddKey = `in/a b+c%2F/ü?#`

func TestStorageRoundTrip(t *testing.T) {
	objects := map[string]string{"b/in/x": "{}", "b/in/y": "yy"}
	g, s := gcsfake.New(t, objects), s3fake.New(t, objects)
	for _, scheme := range []string{"gs", "s3"} {
		t.Run(scheme, func(t *testing.T) {
			// The top level may call storage too.
			code := `var top = storage.read("U://b/in/x");
				function transform(key) {
					var none = storage.write("U://b/" + key, "héllo", {contentType: "text/x-test"});
					var l = storage.list("U://b/in/");
					return [[top, none === undefined, l, storage.read(l[0].url)]];
				}`
			exit, out, errb := runJS(t, jsConfig(t, strings.ReplaceAll(code, "U", scheme), nil), oddKey+"\n")
			// Three objects are more than the fakes' page of 2. The members'
			// order is fixed: a replay must write the same bytes.
			want := `["{}",true,[` +
				`{"url":"U://b/in/a b+c%2F/ü?#","size":6,"updated":"2026-12-10T12:00:00Z"},` +
				`{"url":"U://b/in/x","size":2,"updated":"2026-12-10T12:00:00Z"},` +
				`{"url":"U://b/in/y","size":2,"updated":"2026-12-10T12:00:00Z"}],"héllo"]` + "\n"
			want = strings.ReplaceAll(want, "U", scheme)
			if exit != 0 || out != want {
				t.Fatalf("exit %d: %s\nstdout %q\nwant   %q", exit, errb, out, want)
			}
		})
	}
	if o := g.Get("b", oddKey); o == nil || string(o.Data) != "héllo" || o.ContentType != "text/x-test" {
		t.Errorf("gcs object %+v", o)
	}
	if body, ct, ok := s.Object("b", oddKey); !ok || body != "héllo" || ct != "text/x-test" {
		t.Errorf("s3 object %q %q %v", body, ct, ok)
	}
}

var wraps = map[string]string{
	"plain":   `return CALL`,
	"catch":   `try { return CALL } catch (e) { return "swallowed" }`,
	"finally": `try { return CALL } finally { return "swallowed" }`,
	"map":     `return [1].map(function () { return CALL })`,
	// What a promise's job or an async function swallows by itself.
	"job":         `Promise.resolve().then(function () { CALL }); return "row"`,
	"caught job":  `Promise.resolve().then(function () { CALL }).catch(function () {}); return "row"`,
	"async":       `return (async function () { return CALL })()`,
	"async items": `return [1, 2].map(async function () { return CALL })`,
	"getter":      `return {get a() { return CALL }}`,
	"item getter": `var a = [1]; Object.defineProperty(a, 0, {get: function () { return CALL }}); return a`,
}

var calls = map[string]string{ // op of s3fake → the call; gcsfake's ops below
	"GetObject":     `storage.read(u)`,
	"PutObject":     `storage.write(u, "x")`,
	"ListObjectsV2": `storage.list(u)`,
}

var gcsOps = map[string]string{"GetObject": "read", "PutObject": "write", "ListObjectsV2": "list"}

// eachCall runs f for every cloud, call and wrap, with code whose one call
// is never answered.
func eachCall(t *testing.T, f func(t *testing.T, code string)) {
	g, s := gcsfake.New(t, map[string]string{"b/k": "x"}), s3fake.New(t, map[string]string{"b/k": "x"})
	for op, gcsOp := range gcsOps {
		s.Delay(op, time.Hour)
		g.Delay(gcsOp, time.Hour)
	}
	for _, scheme := range []string{"gs", "s3"} {
		for op, call := range calls {
			for wrap, body := range wraps {
				t.Run(scheme+"/"+op+"/"+wrap, func(t *testing.T) {
					start := time.Now()
					f(t, `function transform(r) { var u = "`+scheme+`://b/k"; `+strings.ReplaceAll(body, "CALL", call)+` }`)
					if d := time.Since(start); d > 3*time.Second {
						t.Errorf("took %v", d)
					}
				})
			}
		}
	}
}

func TestStorageTimeoutNotSwallowed(t *testing.T) {
	eachCall(t, func(t *testing.T, code string) {
		exit, out, errb := runJS(t, jsConfig(t, code, map[string]any{"timeoutMs": 50}), "1\n")
		if exit != 1 || out != "" || !strings.Contains(errb, "transform(line 1)") || !strings.Contains(errb, "timed out after 50ms, in storage.") ||
			!strings.Contains(errb, "://b/k\n") {
			t.Errorf("exit %d, stdout %q, stderr %q", exit, out, errb)
		}
	})
}

func TestStorageStopNotSwallowed(t *testing.T) {
	eachCall(t, func(t *testing.T, code string) {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		var out, errb bytes.Buffer
		exit := run(ctx, rilltest.Config(t, jsConfig(t, code, map[string]any{"timeoutMs": 60000})), strings.NewReader("1\n"), &out, &errb)
		if exit != 0 || out.String() != "" {
			t.Errorf("exit %d, stdout %q, stderr %q", exit, out.String(), errb.String())
		}
	})
}

// A stop while process waits for storage is a stop too.
func TestStorageStopInProcess(t *testing.T) {
	s3fake.New(t, map[string]string{"b/k": "x"}).Delay("GetObject", time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	var out, errb bytes.Buffer
	cfg := rilltest.Config(t, jsConfig(t, `function process(l) { return storage.read("s3://b/k") }`, map[string]any{"timeoutMs": 60000}))
	if exit := run(ctx, cfg, strings.NewReader("1\n"), &out, &errb); exit != 0 || out.String() != "" {
		t.Errorf("exit %d, stdout %q, stderr %q", exit, out.String(), errb.String())
	}
}

// The lines of one process batch share a timeoutMs, transform has one each.
func TestStorageProcessSharesTimeout(t *testing.T) {
	g, s := gcsfake.New(t, map[string]string{"b/k": "x"}), s3fake.New(t, map[string]string{"b/k": "x"})
	g.Delay("read", 150*time.Millisecond)
	s.Delay("GetObject", 150*time.Millisecond)
	in := strings.Repeat("1\n", 10)
	for _, scheme := range []string{"gs", "s3"} {
		t.Run(scheme, func(t *testing.T) {
			read := `storage.read("` + scheme + `://b/k")`
			exit, out, errb := runJS(t, jsConfig(t, `function transform(r) { return `+read+`; }`, map[string]any{"timeoutMs": 1000}), in)
			if exit != 0 || out != strings.Repeat("x\n", 10) {
				t.Errorf("transform: exit %d, stdout %q, stderr %q", exit, out, errb)
			}
			exit, _, errb = runJS(t, jsConfig(t, `function process(l) { return l.map(function () { return `+read+`; }); }`,
				map[string]any{"timeoutMs": 1000}), in)
			if exit != 1 || !strings.Contains(errb, "process(lines 1 to 10)") || !strings.Contains(errb, "timed out after 1s") {
				t.Errorf("process: exit %d, stderr %q", exit, errb)
			}
		})
	}
}

// caught is code that writes the outcome of call: its value, or what it
// threw.
func caught(call string) string {
	return `function transform(r) { try { return [` + call + `] } catch (e) { return [(e instanceof Error) + " " + e.message] } }`
}

func TestStorageLimits(t *testing.T) {
	objects := map[string]string{"b/big": "12345678", "b/bin": "\xff\xfe"}
	for i := 1; i <= 5; i++ {
		objects[fmt.Sprintf("b/p/%d", i)] = "x"
	}
	gcsfake.New(t, objects)
	s3fake.New(t, objects)
	for _, scheme := range []string{"gs", "s3"} {
		for _, tc := range []struct {
			call string
			more map[string]any
			want string
		}{
			{`storage.read("U://b/big")`, map[string]any{"maxReadBytes": 8}, "12345678"},
			{`storage.read("U://b/big")`, map[string]any{"maxReadBytes": 7}, "true U://b/big: larger than maxReadBytes (7 bytes)"},
			{`storage.list("U://b/p/").length`, map[string]any{"maxListItems": 5}, "5"},
			{`storage.list("U://b/p/").length`, map[string]any{"maxListItems": 4}, "true U://b/p/: more than maxListItems (4) objects"},
			{`storage.list("U://b/").length`, nil, "7"},
			{`storage.list("U://b/none").length`, nil, "0"},
			{`storage.read("U://b/bin")`, nil, "true U://b/bin: not valid UTF-8"},
		} {
			call, want := strings.ReplaceAll(tc.call, "U", scheme), strings.Replace(tc.want, "U", scheme, 1)
			exit, out, errb := runJS(t, jsConfig(t, caught(call), tc.more), "1\n")
			if exit != 0 || out != want+"\n" {
				t.Errorf("%s %v: exit %d, stdout %q, want %q; %s", call, tc.more, exit, out, want, errb)
			}
		}
	}
	bytes, items, err := config{}.limits()
	if bytes != 16777216 || items != 10000 || err != nil {
		t.Errorf("defaults %d, %d, %v", bytes, items, err)
	}
}

func TestStorageErrors(t *testing.T) {
	const secret = "sa-name@example.iam ya29.token"
	objects := map[string]string{"b/a": "x"}
	g, s := gcsfake.New(t, objects), s3fake.New(t, objects)
	g.Fail("write", 403, secret)
	s.Deny("PutObject")
	clean := func(texts ...string) {
		t.Helper()
		for _, text := range texts {
			for _, bad := range []string{secret, "ya29", s3fake.AccessKeyID, s3fake.SecretAccessKey, s3fake.RequestID, s3fake.HostID} {
				if strings.Contains(text, bad) {
					t.Errorf("%q holds %q", text, bad)
				}
			}
		}
	}
	const (
		refused  = "not allowed by the credential's permissions or the bucket's policy"
		badURL   = " is not gs://bucket/key or s3://bucket/key"
		noURL    = "true storage.read: url must be a string"
		noText   = "true storage.write: text must be a string (JSON.stringify makes one)"
		badOpts  = "true storage.write: options may hold only contentType, a string"
		withLine = `"gs://b/a\n"`
	)
	for _, tc := range []struct{ call, want string }{
		{`storage.read("gs://b/none")`, "true gs://b/none: no such object or bucket"},
		{`storage.read("s3://b/none")`, "true s3://b/none: NoSuchKey: no such object"},
		{`storage.list("gs://none/p")`, "true gs://none/p: no such bucket"},
		{`storage.list("s3://none/p")`, "true s3://none/p: NoSuchBucket: no such bucket"},
		{`storage.write("gs://b/k", "x")`, "true gs://b/k: HTTP 403: " + refused},
		{`storage.write("s3://b/k", "x")`, "true s3://b/k: AccessDenied: " + refused},
		{`storage.read("gs://b/a\n")`, "true " + withLine + ": no such object or bucket"},
		{`storage.read("http://b/k")`, `true storage.read: "http://b/k"` + badURL},
		{`storage.read("gs://b")`, `true storage.read: "gs://b"` + badURL},
		{`storage.read("gs:///k")`, `true storage.read: "gs:///k"` + badURL},
		{`storage.read("gs://b/")`, `true storage.read: "gs://b/"` + badURL},
		{`storage.write("s3://b/", "x")`, `true storage.write: "s3://b/"` + badURL},
		{`storage.list("s3://b")`, `true storage.list: "s3://b"` + badURL},
		{`storage.read()`, noURL},
		{`storage.read(3)`, noURL},
		{`storage.write("gs://b/k", {a: 1})`, noText},
		{`storage.write("s3://b/k", {a: 1})`, noText},
		{`storage.write("gs://b/k", "x", {contenttype: "a"})`, badOpts},
		{`storage.write("s3://b/k", "x", {contentType: 3})`, badOpts},
		{`storage.write("s3://b/k", "x", "text/plain")`, badOpts},
	} {
		exit, out, errb := runJS(t, jsConfig(t, caught(tc.call), nil), "1\n")
		if exit != 0 || out != tc.want+"\n" {
			t.Errorf("%s: exit %d, stdout %q\nwant %q; %s", tc.call, exit, out, tc.want, errb)
		}
		clean(out, errb)
	}
	for _, u := range []string{"gs://b/k", "s3://b/k"} {
		exit, out, errb := runJS(t, jsConfig(t, `function transform(r) { storage.write("`+u+`", "x"); }`, nil), "1\n")
		if exit != 1 || out != "" || !strings.Contains(errb, "transform(line 1)") || !strings.Contains(errb, u) {
			t.Errorf("%s uncaught: exit %d, stdout %q, stderr %q", u, exit, out, errb)
		}
		clean(errb)
	}
}

func TestStorageRegion(t *testing.T) {
	objects := map[string]string{"b/k": "x"}
	gcsfake.New(t, objects)
	s3fake.New(t, objects)
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	for _, tc := range []struct {
		code, want string
		more       map[string]any
	}{
		{caught(`"none"`), "none", nil},
		{caught(`storage.read("gs://b/k")`), "x", nil},
		{caught(`storage.read("s3://b/k")`), "true s3://b/k: config: region is required (or set AWS_REGION)", nil},
		{caught(`storage.read("s3://b/k")`), "x", map[string]any{"region": "eu-west-1"}},
	} {
		if exit, out, errb := runJS(t, jsConfig(t, tc.code, tc.more), "1\n"); exit != 0 || out != tc.want+"\n" {
			t.Errorf("%s %v: exit %d, stdout %q, want %q; %s", tc.code, tc.more, exit, out, tc.want, errb)
		}
	}
}

func TestStorageContentType(t *testing.T) {
	g, s := gcsfake.New(t, map[string]string{"b/a": ""}), s3fake.NewTLS(t, map[string]string{"b/": ""})
	for _, scheme := range []string{"gs", "s3"} {
		t.Run(scheme, func(t *testing.T) {
			code := strings.ReplaceAll(`function transform(r) {
				storage.write("U://b/html", "<html>");
				storage.write("U://b/empty", "");
				storage.write("U://b/null", "<html>", null);
				storage.write("U://b/none", "<html>", {});
			}`, "U", scheme)
			if exit, _, errb := runJS(t, jsConfig(t, code, nil), "1\n"); exit != 0 {
				t.Fatalf("exit %d: %s", exit, errb)
			}
			for key, want := range map[string][2]string{
				"html":  {"<html>", "text/html; charset=utf-8"},
				"empty": {"", "text/plain; charset=utf-8"},
				"null":  {"<html>", "text/html; charset=utf-8"},
				"none":  {"<html>", "text/html; charset=utf-8"},
			} {
				var got [2]string
				if scheme == "s3" {
					body, ct, ok := s.Object("b", key)
					if !ok {
						t.Errorf("%s: not written", key)
					}
					got = [2]string{body, ct}
				} else if o := g.Get("b", key); o != nil {
					got = [2]string{string(o.Data), o.ContentType}
				}
				if got != want {
					t.Errorf("%s: %q, want %q", key, got, want)
				}
			}
		})
	}
}

// Code that has a storage of its own keeps it.
func TestOwnStorageName(t *testing.T) {
	for _, decl := range []string{"const", "let", "var"} {
		exit, out, errb := runJS(t, jsConfig(t, decl+` storage = {n: 1}; function transform(r) { return storage; }`, nil), "1\n")
		if exit != 0 || out != "{\"n\":1}\n" {
			t.Errorf("%s: exit %d, stdout %q: %s", decl, exit, out, errb)
		}
	}
}

func TestStorageConfig(t *testing.T) {
	for _, tc := range []struct {
		field string
		value int
		want  string
	}{
		{"maxReadBytes", 0, "config: maxReadBytes is 0, want 1 to 1073741824"},
		{"maxReadBytes", 1073741825, "config: maxReadBytes is 1073741825, want 1 to 1073741824"},
		{"maxListItems", 0, "config: maxListItems is 0, want 1 to 1000000"},
		{"maxListItems", 1000001, "config: maxListItems is 1000001, want 1 to 1000000"},
	} {
		exit, _, errb := runJS(t, jsConfig(t, "function transform(r) { return r }", map[string]any{tc.field: tc.value}), "")
		if exit != 1 || !strings.Contains(errb, tc.want) {
			t.Errorf("exit %d, stderr %q, want %q", exit, errb, tc.want)
		}
	}
}

func TestDescriptorNeeds(t *testing.T) {
	b, err := os.ReadFile("descriptor.json")
	if err != nil {
		t.Fatal(err)
	}
	d, err := pipeline.ParseDescriptor(string(b))
	if err != nil {
		t.Fatal(err)
	}
	if d.Version != "0.2.1" || !d.Network {
		t.Errorf("version %q, network %v", d.Version, d.Network)
	}
	want := []pipeline.Need{
		{Kind: "gcp", Name: "GCS read and write", Optional: true,
			Scopes: []string{"https://www.googleapis.com/auth/devstorage.read_write"}},
		{Kind: "aws", Name: "S3 read and write", Optional: true, Permissions: &pipeline.AWSPermissions{
			Actions:   []string{"s3:GetObject", "s3:PutObject", "s3:ListBucket", "s3:AbortMultipartUpload"},
			Resources: []string{"*"}}},
	}
	if !reflect.DeepEqual(d.Needs, want) {
		t.Errorf("needs %+v\nwant  %+v", d.Needs, want)
	}
	for _, s := range []string{"timeoutMs", "atomic", "maxReadBytes", "maxListItems", "region", "the code acts with them", "--x-s3", "--xa-s3", "`JSON.stringify` of a promise throws"} {
		if !strings.Contains(d.Docs, s) {
			t.Errorf("docs do not mention %q", s)
		}
	}
}

const promised = "returned a promise; the function must not be async"

// A promise is refused, and a failure in one is not lost.
func TestPromises(t *testing.T) {
	gcsfake.New(t, map[string]string{"b/k": "x"})
	s3fake.New(t, map[string]string{"b/k": "x"})
	for _, tc := range []struct{ body, want string }{ // want in stderr; "" is success with the row
		{`return (async function () { return 1 })()`, promised},
		{`return [1, 2].map(async function (n) { return n })`, promised},
		{`return Promise.resolve(1)`, promised},
		{`return {then: function () {}}`, promised},
		{`return (async function () { return storage.read("U://b/none") })()`, promised},
		{`return [1, 2].map(async function () { return storage.read("U://b/none") })`, promised},
		{`Promise.resolve().then(function () { storage.read("U://b/none") }); return "row"`, "unhandled rejection: Error: U://b/none: "},
		{`Promise.reject(new Error("bad")); return "row"`, "unhandled rejection: Error: bad"},
		{`Promise.reject("text"); return "row"`, "unhandled rejection: text"},
		{`Promise.reject(new Error("bad")).catch(function () {}); return "row"`, ""},
		{`Promise.resolve().then(function () { storage.read("U://b/k") }); return "row"`, ""},
	} {
		for _, scheme := range []string{"gs", "s3"} {
			body, want := strings.ReplaceAll(tc.body, "U", scheme), strings.Replace(tc.want, "U", scheme, 1)
			exit, out, errb := runJS(t, jsConfig(t, `function transform(r) { if (r == 1) return "first"; `+body+` }`, nil), "1\n2\n")
			if want == "" {
				if exit != 0 || out != "first\nrow\n" {
					t.Errorf("%s: exit %d, stdout %q: %s", body, exit, out, errb)
				}
				continue
			}
			if exit != 1 || out != "first\n" || !strings.Contains(errb, "transform(line 2): "+want) {
				t.Errorf("%s: exit %d, stdout %q, stderr %q, want %q", body, exit, out, errb, want)
			}
		}
	}
	exit, out, errb := runJS(t, jsConfig(t, `async function transform(r) { return r }`, nil), "1\n")
	if exit != 1 || out != "" || !strings.Contains(errb, "transform(line 1): "+promised) {
		t.Errorf("async function: exit %d, stdout %q, stderr %q", exit, out, errb)
	}
	exit, _, errb = runJS(t, jsConfig(t, `Promise.reject(new Error("bad")); function transform(r) { return r }`, nil), "")
	if exit != 1 || !strings.Contains(errb, "code: unhandled rejection: Error: bad") {
		t.Errorf("top level: exit %d, stderr %q", exit, errb)
	}
}

// Reading the returned value may run code: its failures are the call's, and
// it runs once.
func TestGetters(t *testing.T) {
	s := s3fake.New(t, map[string]string{"b/k": "x"})
	for _, ret := range []string{
		`{get a() { BODY }}`,
		`[{get a() { BODY }}]`,
		`Object.defineProperty([1], 0, {get: function () { BODY }})`,
	} {
		code := func(body string) string {
			return `function transform(r) { if (r == 1) return "first"; return ` + strings.Replace(ret, "BODY", body, 1) + `; }`
		}
		exit, out, errb := runJS(t, jsConfig(t, code(`throw new Error("bad getter")`), nil), "1\n2\n")
		if exit != 1 || out != "first\n" || !strings.Contains(errb, "transform(line 2): Error: bad getter") {
			t.Errorf("%s throws: exit %d, stdout %q, stderr %q", ret, exit, out, errb)
		}
		exit, out, errb = runJS(t, jsConfig(t, code(`while (true) {}`), map[string]any{"timeoutMs": 50}), "1\n2\n")
		if exit != 1 || out != "first\n" || !strings.Contains(errb, "transform(line 2): timed out after 50ms") {
			t.Errorf("%s loops: exit %d, stdout %q, stderr %q", ret, exit, out, errb)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		var stdout, stderr bytes.Buffer
		cfg := rilltest.Config(t, jsConfig(t, code(`while (true) {}`), map[string]any{"timeoutMs": 60000}))
		if exit := run(ctx, cfg, strings.NewReader("1\n2\n"), &stdout, &stderr); exit != 0 || stdout.String() != "first\n" {
			t.Errorf("%s stopped: exit %d, stdout %q, stderr %q", ret, exit, stdout.String(), stderr.String())
		}
		cancel()
		before := s.Requests("GetObject")
		exit, _, errb = runJS(t, jsConfig(t, code(`return storage.read("s3://b/k")`), nil), "2\n")
		if n := s.Requests("GetObject") - before; exit != 0 || n != 1 {
			t.Errorf("%s: exit %d, %d reads, want 1: %s", ret, exit, n, errb)
		}
	}
}

// What a returned value is written as, the odd ones as in 0.1.1.
func TestReturnedValues(t *testing.T) {
	for ret, want := range map[string]string{
		`new String("ab")`: "\"ab\"\n", `Symbol("s")`: "s\n", `[1, null, "x", undefined, [2]]`: "1\nx\n[2]\n",
		`{then: 1}`: "{\"then\":1}\n", `true`: "true\n",
	} {
		if exit, out, errb := runJS(t, jsConfig(t, `function transform(r) { return `+ret+`; }`, nil), "1\n"); exit != 0 || out != want {
			t.Errorf("%s: exit %d, stdout %q, want %q: %s", ret, exit, out, want, errb)
		}
	}
}

// Without a credential of its own the node must not act as the machine it
// runs on, whose metadata server the clients' default chains ask.
func TestStorageNeedsCredential(t *testing.T) {
	s3fake.New(t, nil)
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	for _, k := range []string{"GCE_METADATA_HOST", "GOOGLE_APPLICATION_CREDENTIALS", "STORAGE_EMULATOR_HOST",
		"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_EC2_METADATA_DISABLED"} {
		t.Setenv(k, "")
	}
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	made := newGCS
	defer func() { newGCS = made }()
	newGCS = func(context.Context, ...option.ClientOption) (*gcs.Client, error) {
		t.Error("a GCS client was made: it looks for the machine's metadata server")
		return nil, context.Canceled
	}
	for _, endpoint := range []string{srv.URL, ""} { // "": 169.254.169.254
		t.Setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT", endpoint)
		for _, call := range calls {
			for u, want := range map[string]string{
				"gs://b/k": "no Google credentials: give the node a gcp credential",
				"s3://b/k": "no AWS credentials: give the node an aws credential",
			} {
				start := time.Now()
				exit, out, errb := runJS(t, jsConfig(t, caught(strings.Replace(call, "u", `"`+u+`"`, 1)), nil), "1\n")
				if exit != 0 || out != "true "+u+": "+want+"\n" {
					t.Errorf("%s: exit %d, stdout %q, want %q: %s", call, exit, out, want, errb)
				}
				if d := time.Since(start); d > 500*time.Millisecond {
					t.Errorf("%s %s took %v", call, u, d)
				}
			}
		}
	}
	if n := requests.Load(); n != 0 {
		t.Errorf("%d requests left", n)
	}
}

func TestStorageRetries(t *testing.T) {
	const secret = "ya29.token"
	reasons := map[int]string{429: "HTTP 429: Google asks for fewer requests", 503: "HTTP 503: Google failed to answer; try again"}
	for op, call := range calls {
		gcsOp := gcsOps[op]
		call = strings.Replace(call, "u", `"gs://b/k"`, 1)
		code := `function transform(r) { ` + call + `; return "row"; }`
		for status, reason := range reasons {
			g := gcsfake.New(t, map[string]string{"b/k": "old"})
			g.Fail(gcsOp, status, secret)
			start := time.Now()
			exit, out, errb := runJS(t, jsConfig(t, code, map[string]any{"timeoutMs": 10000}), "1\n")
			if exit != 1 || out != "" || !strings.Contains(errb, "gs://b/k: "+reason) || strings.Contains(errb, secret) {
				t.Errorf("%s %d: exit %d, stdout %q, stderr %q", call, status, exit, out, errb)
			}
			if d := time.Since(start); d > 3*time.Second {
				t.Errorf("%s %d took %v", call, status, d)
			}
			if n := g.Requests(gcsOp); n != 3 {
				t.Errorf("%s %d: %d requests, want 3", call, status, n)
			}
			if o := g.Get("b", "k"); string(o.Data) != "old" {
				t.Errorf("%s %d: object %q", call, status, o.Data)
			}
		}
		for name, fail := range map[string]func(g *gcsfake.Server){
			"503":     func(g *gcsfake.Server) { g.FailTimes(gcsOp, 503, secret, 1) },
			"dropped": func(g *gcsfake.Server) { g.Drop(gcsOp, 1) },
		} {
			g := gcsfake.New(t, map[string]string{"b/k": "old"})
			fail(g)
			exit, out, errb := runJS(t, jsConfig(t, code, map[string]any{"timeoutMs": 10000}), "1\n")
			if exit != 0 || out != "row\n" || g.Requests(gcsOp) != 2 {
				t.Errorf("%s after one %s: exit %d, stdout %q, %d requests: %s", call, name, exit, out, g.Requests(gcsOp), errb)
			}
			if o := g.Get("b", "k"); gcsOp == "write" && string(o.Data) != "x" {
				t.Errorf("after one %s: object %q", name, o.Data)
			}
		}
	}
	g := gcsfake.New(t, map[string]string{"b/k": "x"})
	g.Fail("write", 403, secret)
	if exit, _, _ := runJS(t, jsConfig(t, `function transform(r) { storage.write("gs://b/k", "y") }`, nil), "1\n"); exit != 1 || g.Requests("write") != 1 {
		t.Errorf("a refusal: exit %d, %d requests, want 1", exit, g.Requests("write"))
	}
}

// A listing goes on where a failed page began.
func TestStorageListRetriesPage(t *testing.T) {
	objects := map[string]string{}
	for i := range 2500 {
		objects[fmt.Sprintf("b/%04d", i)] = "x"
	}
	g := gcsfake.New(t, objects)
	g.PageSize = 1000
	code := `function transform(r) {
		var l = storage.list("gs://b/"), bad = 0;
		l.forEach(function (o, i) { if (o.url !== "gs://b/" + ("000" + i).slice(-4)) bad++; });
		return [l.length + " " + bad];
	}`
	g.FailTimes("list", 503, "", 2)
	exit, out, errb := runJS(t, jsConfig(t, code, map[string]any{"timeoutMs": 10000}), "1\n")
	if exit != 0 || out != "2500 0\n" || g.Requests("list") != 5 {
		t.Errorf("exit %d, stdout %q, %d requests: %s", exit, out, g.Requests("list"), errb)
	}
}

func TestStorageRefusesArguments(t *testing.T) {
	gcsfake.New(t, map[string]string{"b/k": "x"})
	s := s3fake.New(t, map[string]string{"b/k": "x"})
	const badOpts = "true storage.write: options may hold only contentType, a string"
	for _, tc := range []struct{ call, want string }{
		{`storage.write("U://b/n", "x", {contentType: "a/b\r\nX-Evil: 1"})`, badOpts},
		{`storage.write("U://b/n", "x", {contentType: "a/b\u007f"})`, badOpts},
		{`storage.write("U://b/n\ud800", "x")`, "true storage.write: url holds a lone surrogate or bytes that are not UTF-8"},
		{`storage.read("U://b/\udc00n")`, "true storage.read: url holds a lone surrogate or bytes that are not UTF-8"},
		{`storage.list("U://b/\udc00")`, "true storage.list: url holds a lone surrogate or bytes that are not UTF-8"},
		{`storage.write("U://b/n", "a\ud800b")`, "true storage.write: text holds a lone surrogate or bytes that are not UTF-8"},
		{`storage.write("U://b/n", r)`, "true storage.write: text holds a lone surrogate or bytes that are not UTF-8"},
		{`storage.write("U://b/ok", "\ufffd \ud83d\ude00")`, "true"},
	} {
		for _, scheme := range []string{"gs", "s3"} {
			call := strings.ReplaceAll(tc.call, "U", scheme)
			want := tc.want
			code := caught(call)
			if want == "true" {
				code = caught(call + ` === undefined`)
			}
			exit, out, errb := runJS(t, jsConfig(t, code, nil), "\xff\n")
			if exit != 0 || out != want+"\n" {
				t.Errorf("%s: exit %d, stdout %q, want %q: %s", call, exit, out, want, errb)
			}
		}
	}
	if body, _, _ := s.Object("b", "ok"); body != "\ufffd \U0001f600" {
		t.Errorf("stored %q", body)
	}
	if _, _, ok := s.Object("b", "n"); ok {
		t.Error("a refused write landed")
	}
	want := "true s3://b--use1-az4--x-s3/k: S3 directory buckets are not supported\n"
	if _, out, _ := runJS(t, jsConfig(t, caught(`storage.read("s3://b--use1-az4--x-s3/k")`), nil), "1\n"); out != want {
		t.Errorf("directory bucket: %q", out)
	}
	want = "true s3://ap--use1-az4--xa-s3/k: S3 directory buckets are not supported\n"
	if _, out, _ := runJS(t, jsConfig(t, caught(`storage.read("s3://ap--use1-az4--xa-s3/k")`), nil), "1\n"); out != want {
		t.Errorf("access point of a directory bucket: %q", out)
	}
}

// A promise anywhere in the result is refused: JSON would make it {}.
func TestNestedPromises(t *testing.T) {
	const refused = "a promise in the result; the function must not be async"
	promises := map[string]string{
		"resolved": `Promise.resolve(1)`,
		"async":    `(async function () { return 1 })()`,
		"pending":  `new Promise(function () {})`,
		"rejected": `Promise.reject(new Error("bad"))`,
	}
	for name, p := range promises {
		want := refused
		if name == "rejected" {
			want = "unhandled rejection: Error: bad"
		}
		for _, ret := range []string{
			`{a: P}`, `[[P]]`, `{a: [{b: P}]}`, `{toJSON: function () { return P }}`, `{a: {toJSON: function () { return [P] }}}`,
		} {
			code := `function transform(r) { if (r == 1) return "first"; var p = ` + p + `; return ` + strings.Replace(ret, "P", "p", 1) + `; }`
			exit, out, errb := runJS(t, jsConfig(t, code, nil), "1\n2\n")
			if exit != 1 || out != "first\n" || !strings.Contains(errb, "transform(line 2): ") || !strings.Contains(errb, want) {
				t.Errorf("%s %s: exit %d, stdout %q, stderr %q", name, ret, exit, out, errb)
			}
		}
	}
	for _, tc := range []struct{ body, out, stderr string }{
		// The code's own JSON.stringify refuses one too, and that cannot be
		// undone.
		{`return JSON.stringify({a: Promise.resolve(1)})`, "", refused},
		{`delete Promise.prototype.toJSON; return 1`, "", "Cannot delete property"},
		{`Promise.prototype.toJSON = null; return 1`, "", "Cannot assign to read only property"},
		// Nor by a promise without that prototype.
		{`var p = Promise.resolve(1); Object.setPrototypeOf(p, null); return {a: p}`, "", refused},
		// A promise given a JSON form of its own has that.
		{`var p = Promise.resolve(1); Object.defineProperty(p, "toJSON", {value: function () { return 7 }}); return {a: p}`, "{\"a\":7}\n", ""},
		// Data that looks like a promise is data below the top.
		{`return {a: {then: function () {}, b: 1}}`, "{\"a\":{\"b\":1}}\n", ""},
		{`var n = []; for (var k in Promise.prototype) n.push(k); return n.length`, "0\n", ""},
	} {
		exit, out, errb := runJS(t, jsConfig(t, `function transform(r) { `+tc.body+` }`, nil), "1\n")
		if out != tc.out || !strings.Contains(errb, tc.stderr) || (exit == 0) != (tc.stderr == "") {
			t.Errorf("%s: exit %d, stdout %q, stderr %q", tc.body, exit, out, errb)
		}
	}
	// The data an async function read is not lost without a word.
	s3fake.New(t, map[string]string{"b/k": "x"})
	exit, out, errb := runJS(t, jsConfig(t, `async function load(k) { return storage.read("s3://b/" + k) }
		function transform(row) { row.doc = load(row.key); return row }`, nil), `{"key":"k"}`+"\n")
	if exit != 1 || out != "" || !strings.Contains(errb, refused) {
		t.Errorf("load: exit %d, stdout %q, stderr %q", exit, out, errb)
	}
}

// The holes of an array are skipped, for as long as the call may take.
func TestSparseArray(t *testing.T) {
	start := time.Now()
	exit, out, errb := runJS(t, jsConfig(t, `function transform(r) { var a = ["x"]; a.length = 4e9; return a }`, map[string]any{"timeoutMs": 100}), "1\n")
	if exit != 1 || out != "x\n" || !strings.Contains(errb, "transform(line 1): timed out after 100ms") {
		t.Errorf("exit %d, stdout %q, stderr %q", exit, out, errb)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("took %v", d)
	}
	exit, out, errb = runJS(t, jsConfig(t, `function transform(r) { var a = ["x"]; a[100000] = "y"; return a }`, nil), "1\n")
	if exit != 0 || out != "x\ny\n" {
		t.Errorf("exit %d, stdout %q: %s", exit, out, errb)
	}
}

// slowWriter takes its time, as a pipe to a slow node does, and runs f at
// the first write.
type slowWriter struct {
	bytes.Buffer
	f    func()
	once sync.Once
}

func (w *slowWriter) Write(p []byte) (int, error) {
	w.once.Do(w.f)
	time.Sleep(100 * time.Millisecond)
	return w.Buffer.Write(p)
}

// The time a slow reader takes is not the call's, and a stop between two
// rows writes no more.
func TestSlowOutput(t *testing.T) {
	const code = `function transform(r) { var a = []; for (var i = 0; i < 20; i++) a.push({n: i, get s() { return "x".repeat(70000) }}); return a }`
	cfg := rilltest.Config(t, jsConfig(t, code, map[string]any{"timeoutMs": 1500}))
	var errb bytes.Buffer
	out := &slowWriter{f: func() {}}
	if exit := run(context.Background(), cfg, strings.NewReader("1\n"), out, &errb); exit != 0 || strings.Count(out.String(), "\n") != 20 {
		t.Errorf("exit %d, %d rows: %s", exit, strings.Count(out.String(), "\n"), errb.String())
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out = &slowWriter{f: cancel}
	exit := run(ctx, cfg, strings.NewReader("1\n"), out, &errb)
	if n := strings.Count(out.String(), "\n"); exit != 0 || n > 2 {
		t.Errorf("stopped: exit %d, %d rows: %s", exit, n, errb.String())
	}
}

// The getters of a call's rows share its time.
func TestRowsShareTimeout(t *testing.T) {
	code := `function transform(r) { var a = []; for (var i = 0; i < 50; i++)
		a.push({get s() { var e = Date.now() + 20; while (Date.now() < e) {} return 1 }}); return a }`
	exit, out, errb := runJS(t, jsConfig(t, code, map[string]any{"timeoutMs": 200}), "1\n")
	if n := strings.Count(out, "\n"); exit != 1 || n == 0 || n > 10 || !strings.Contains(errb, "timed out after 200ms") {
		t.Errorf("exit %d, %d rows, stderr %q", exit, n, errb)
	}
}

// A connection that breaks while the content is read is no endless loop.
func TestStorageReadCut(t *testing.T) {
	code := `function transform(r) { return storage.read("gs://b/k") }`
	for _, after := range []int{0, 3} {
		g := gcsfake.New(t, map[string]string{"b/k": "content"})
		g.CutBody(after, -1)
		exit, out, errb := runJS(t, jsConfig(t, code, map[string]any{"timeoutMs": 10000}), "1\n")
		if exit != 1 || out != "" || !strings.Contains(errb, "gs://b/k: unexpected EOF") {
			t.Errorf("after %d: exit %d, stdout %q, stderr %q", after, exit, out, errb)
		}
		if n := g.Requests("read"); n != 3 {
			t.Errorf("after %d: %d requests, want 3", after, n)
		}
		g.CutBody(after, 2)
		exit, out, errb = runJS(t, jsConfig(t, code, map[string]any{"timeoutMs": 10000}), "1\n")
		if exit != 0 || out != "content\n" {
			t.Errorf("after %d, twice: exit %d, stdout %q: %s", after, exit, out, errb)
		}
	}
}

// Outside the emulator the client sends the token of the shim's metadata
// stand-in.
func TestGCSToken(t *testing.T) {
	md := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Metadata-Flavor", "Google")
		if strings.HasSuffix(r.URL.Path, "/token") {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"access_token":"tok-1","expires_in":3600,"token_type":"Bearer"}`)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer md.Close()
	var auth atomic.Value
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth.Store(r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusForbidden)
	}))
	defer api.Close()
	t.Setenv("GCE_METADATA_HOST", strings.TrimPrefix(md.URL, "http://"))
	t.Setenv("STORAGE_EMULATOR_HOST", "")
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	t.Setenv("HOME", t.TempDir())
	made := newGCS
	defer func() { newGCS = made }()
	newGCS = func(ctx context.Context, _ ...option.ClientOption) (*gcs.Client, error) {
		return made(ctx, option.WithEndpoint(api.URL+"/storage/v1/"))
	}
	for _, call := range calls {
		auth.Store("")
		_, out, _ := runJS(t, jsConfig(t, caught(strings.Replace(call, "u", `"gs://b/k"`, 1)), map[string]any{"timeoutMs": 10000}), "1\n")
		if auth.Load() != "Bearer tok-1" || !strings.Contains(out, "HTTP 403") {
			t.Errorf("%s: Authorization %q, stdout %q", call, auth.Load(), out)
		}
	}
}

// GCS speaks HTTP/2, where a server ends one request by resetting its
// stream.
func TestStorageHTTP2Reset(t *testing.T) {
	more := map[string]any{"timeoutMs": 10000}
	const reset = "gs://b/k: stream error: "
	for _, after := range []int{0, 3} {
		g := gcsfake.NewHTTP2(t, map[string]string{"b/k": "content"})
		code := `function transform(r) { return storage.read("gs://b/k") }`
		g.CutBody(after, 1)
		exit, out, errb := runJS(t, jsConfig(t, code, more), "1\n")
		if exit != 0 || out != "content\n" || g.Requests("read") != 2 {
			t.Errorf("reset once after %d: exit %d, stdout %q, %d requests: %s", after, exit, out, g.Requests("read"), errb)
		}
		if p := g.LastRequest("read").Proto; p != "HTTP/2.0" {
			t.Fatalf("over %s: the test shows nothing", p)
		}
		g.CutBody(after, -1)
		exit, out, errb = runJS(t, jsConfig(t, code, more), "1\n")
		if exit != 1 || out != "" || g.Requests("read") != 2+3 || !strings.Contains(errb, reset) {
			t.Errorf("reset always after %d: exit %d, stdout %q, %d requests: %s", after, exit, out, g.Requests("read")-2, errb)
		}
	}
	for op, call := range calls {
		op := gcsOps[op]
		code := `function transform(r) { ` + strings.Replace(call, "u", `"gs://b/k"`, 1) + `; return "row" }`
		g := gcsfake.NewHTTP2(t, map[string]string{"b/k": "old"})
		g.Drop(op, 1)
		exit, out, errb := runJS(t, jsConfig(t, code, more), "1\n")
		if exit != 0 || out != "row\n" || g.Requests(op) != 2 {
			t.Errorf("%s reset once: exit %d, stdout %q, %d requests: %s", op, exit, out, g.Requests(op), errb)
		}
		if o := g.Get("b", "k"); op == "write" && string(o.Data) != "x" {
			t.Errorf("object %q", o.Data)
		}
		g.Drop(op, 100)
		exit, _, errb = runJS(t, jsConfig(t, code, more), "1\n")
		if exit != 1 || g.Requests(op) != 2+3 || !strings.Contains(errb, reset) {
			t.Errorf("%s reset always: exit %d, %d requests: %s", op, exit, g.Requests(op)-2, errb)
		}
	}
}

// The requests can be found in an audit log.
func TestGCSUserAgent(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/k": "x"})
	for op, call := range calls {
		runJS(t, jsConfig(t, `function transform(r) { `+strings.Replace(call, "u", `"gs://b/k"`, 1)+` }`, nil), "1\n")
		if ua := g.LastRequest(gcsOps[op]).UserAgent; ua != "runnel-js" {
			t.Errorf("%s: User-Agent %q", op, ua)
		}
	}
}

// The token goes to the storage host only.
func TestGCSRedirect(t *testing.T) {
	var elsewhere atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
	defer other.Close()
	var hops atomic.Int32
	target := other.URL + "/x?token=ya29.secret"
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hops.Add(1)
		http.Redirect(w, r, target, http.StatusFound)
	}))
	defer api.Close()
	t.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(api.URL, "http://"))
	check := func(want string) {
		t.Helper()
		for _, call := range calls {
			_, out, errb := runJS(t, jsConfig(t, caught(strings.Replace(call, "u", `"gs://b/k"`, 1)), map[string]any{"timeoutMs": 10000}), "1\n")
			if out != "true gs://b/k: "+want+"\n" {
				t.Errorf("%s: stdout %q, want %q: %s", call, out, want, errb)
			}
		}
	}
	check("the storage server redirects to another address, which is not followed")
	if n := elsewhere.Load(); n != 0 {
		t.Errorf("%d requests reached the other host", n)
	}
	// The same host over another scheme.
	target = strings.Replace(api.URL, "http://", "https://", 1) + "/x"
	check("the storage server redirects to another address, which is not followed")
	// The same host is followed, though not for ever.
	target = "/b/again"
	hops.Store(0)
	check("the storage server redirects too often")
	if n := hops.Load(); n != 30 {
		t.Errorf("%d requests for 3 calls, want 30", n)
	}
}

// A key file of the node's own is used for storage only.
func TestGCSKeyFileScope(t *testing.T) {
	var mu sync.Mutex
	var scopes []string
	tokens := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var claims struct{ Scope string }
		if parts := strings.Split(r.FormValue("assertion"), "."); len(parts) == 3 {
			b, _ := base64.RawURLEncoding.DecodeString(parts[1])
			_ = json.Unmarshal(b, &claims)
		}
		mu.Lock()
		scopes = append(scopes, claims.Scope)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"access_token":"tok-1","expires_in":3600,"token_type":"Bearer"}`)
	}))
	defer tokens.Close()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) }))
	defer api.Close()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(map[string]string{"type": "service_account", "project_id": "p", "private_key_id": "1",
		"private_key":  string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
		"client_email": "sa@p.iam.gserviceaccount.com", "client_id": "1", "token_uri": tokens.URL})
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "key.json")
	if err := os.WriteFile(file, b, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", file)
	t.Setenv("GCE_METADATA_HOST", "")
	t.Setenv("STORAGE_EMULATOR_HOST", "")
	made := newGCS
	defer func() { newGCS = made }()
	newGCS = func(ctx context.Context, _ ...option.ClientOption) (*gcs.Client, error) {
		return made(ctx, option.WithEndpoint(api.URL+"/storage/v1/"))
	}
	for _, call := range calls {
		_, out, _ := runJS(t, jsConfig(t, caught(strings.Replace(call, "u", `"gs://b/k"`, 1)), map[string]any{"timeoutMs": 10000}), "1\n")
		if !strings.Contains(out, "HTTP 403") {
			t.Errorf("%s: %q", call, out)
		}
	}
	if len(scopes) != 3 {
		t.Errorf("%d token requests, want one per run", len(scopes))
	}
	for _, s := range scopes {
		if s != "https://www.googleapis.com/auth/devstorage.read_write" {
			t.Errorf("scope %q", s)
		}
	}
}

// heapProbe samples the heap in use while rows are written.
type heapProbe struct{ peak uint64 }

func (h *heapProbe) Write(p []byte) (int, error) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	h.peak = max(h.peak, m.HeapInuse)
	return len(p), nil
}

// The rows of a call are not gathered before they are written.
func TestRowsAreNotBuffered(t *testing.T) {
	cfg := rilltest.Config(t, jsConfig(t, `var big = "x".repeat(1 << 20); function process(l) { return l.map(function () { return big }) }`,
		map[string]any{"timeoutMs": 60000}))
	var probe heapProbe
	var errb bytes.Buffer
	if exit := run(context.Background(), cfg, strings.NewReader(strings.Repeat("1\n", 1000)), &probe, &errb); exit != 0 {
		t.Fatal(errb.String())
	}
	if mb := probe.peak >> 20; mb > 100 {
		t.Errorf("%d MB in use for 1000 times one string of 1 MB", mb)
	}
}

// BenchmarkProcessHeap reports the peak heap for one batch of 1000 rows.
func BenchmarkProcessHeap(b *testing.B) {
	for name, tc := range map[string]struct{ code, in string }{
		"distinct 100 KB": {`function process(l) { return l.map(function (s) { return s + "." }) }`, strings.Repeat(strings.Repeat("x", 100<<10)+"\n", 1000)},
		"shared 1 MB":     {`var big = "x".repeat(1 << 20); function process(l) { return l.map(function () { return big }) }`, strings.Repeat("1\n", 1000)},
		"small objects":   {`function process(l) { return l.map(function (s) { return {id: s, n: 1} }) }`, strings.Repeat("1\n", 1000)},
	} {
		b.Run(name, func(b *testing.B) {
			code, err := json.Marshal(map[string]any{"code": tc.code, "timeoutMs": 60000})
			if err != nil {
				b.Fatal(err)
			}
			cfg := rilltest.Config(b, string(code))
			var probe heapProbe
			for b.Loop() {
				var errb bytes.Buffer
				if run(context.Background(), cfg, strings.NewReader(tc.in), &probe, &errb) != 0 {
					b.Fatal(errb.String())
				}
			}
			b.ReportMetric(float64(probe.peak)/(1<<20), "peak-MB")
		})
	}
}
