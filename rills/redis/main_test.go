package main

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"runnel.stream/runnel/rills/internal/rilltest"
)

const payload = "S3NT1NEL" // in values and rows that must not be logged

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type result struct {
	code     int
	out, err string
}

func start(ctx context.Context, t testing.TB, cfg, creds string, in io.Reader, stdout, stderr io.Writer) int {
	t.Helper()
	return run(ctx, testOptions(t, cfg, creds), in, stdout, stderr)
}

func testOptions(t testing.TB, cfg, creds string) options {
	t.Helper()
	return options{configPath: rilltest.Config(t, cfg), credentialsDir: creds, answer: 2 * time.Second, grace: time.Second,
		idle: time.Minute, emptyPages: 1000}
}

func doWith(t testing.TB, cfg, creds, in string) result {
	t.Helper()
	var out, errb rilltest.Buffer
	code := start(context.Background(), t, cfg, creds, strings.NewReader(in), &out, &errb)
	r := result{code, out.String(), errb.String()}
	if strings.Contains(r.err, payload) {
		t.Errorf("the log has the payload: %s", r.err)
	}
	return r
}

func do(t testing.TB, cfg, in string) result { t.Helper(); return doWith(t, cfg, "", in) }

func (r result) gives(t testing.TB, out string, logs ...string) {
	t.Helper()
	if r.code != 0 || r.out != out {
		t.Errorf("exit %d, log %s\n%swant\n%s", r.code, r.err, r.out, out)
	}
	r.logs(t, logs...)
}

func (r result) fails(t testing.TB, texts ...string) {
	t.Helper()
	if r.code != 1 {
		t.Errorf("exit %d, want 1; log %s", r.code, r.err)
	}
	r.logs(t, texts...)
}

func (r result) logs(t testing.TB, texts ...string) {
	t.Helper()
	for _, s := range texts {
		if !strings.Contains(r.err, s) {
			t.Errorf("the log does not say %q: %s", s, r.err)
		}
	}
}

// conf is a config for the server m: fields after mode and host.
func conf(m *miniredis.Miniredis, mode, more string) string {
	return fmt.Sprintf(`{"mode":%q,"host":%q%s}`, mode, m.Addr(), more)
}

// sorted are the lines of out in order: a scan has none.
func sorted(out string) string {
	ls := strings.SplitAfter(out, "\n")
	slices.Sort(ls)
	return strings.Join(ls, "")
}

func list(t testing.TB, m *miniredis.Miniredis, key string) []string {
	t.Helper()
	if !m.Exists(key) {
		return nil
	}
	l, err := m.List(key)
	must(t, err)
	return l
}

func wantList(t testing.TB, m *miniredis.Miniredis, key string, want ...string) {
	t.Helper()
	if got := list(t, m, key); !slices.Equal(got, want) {
		t.Errorf("list %s: %q, want %q", key, got, want)
	}
}

// push fills a list from its left to its right.
func push(t testing.TB, m *miniredis.Miniredis, key string, items ...string) {
	t.Helper()
	_, err := m.Push(key, items...)
	must(t, err)
}

func TestScan(t *testing.T) {
	m := miniredis.RunT(t)
	must(t, m.Set("a:text", "<é> \"x\"\n"))
	m.SetTTL("a:text", 90*time.Second)
	m.HSet("a:hash", "f", "1")
	push(t, m, "a:list", "z", "y", "z")
	_, err := m.SetAdd("a:set", "one")
	must(t, err)
	for member, score := range map[string]float64{"low": 1.5, "high": 1e30} {
		_, err := m.ZAdd("a:zset", score, member)
		must(t, err)
	}
	must(t, m.Set("b", payload))
	r := do(t, conf(m, modeScan, `,"match":"a:*"`), "ignored\n")
	r.out = sorted(r.out)
	r.gives(t, `{"key":"a:hash","type":"hash","ttlMs":null,"value":{"f":"1"}}
{"key":"a:list","type":"list","ttlMs":null,"value":["z","y","z"]}
{"key":"a:set","type":"set","ttlMs":null,"value":["one"]}
{"key":"a:text","type":"string","ttlMs":90000,"value":"<é> \"x\"\n"}
{"key":"a:zset","type":"zset","ttlMs":null,"value":[{"member":"low","score":1.5},{"member":"high","score":1e+30}]}
`, "read 5 keys")
	do(t, conf(m, modeScan, `,"match":"a:*","type":"set","values":false`), "").gives(t, `{"key":"a:set","type":"set","ttlMs":null}`+"\n")
	do(t, conf(m, modeScan, `,"match":"none*"`), "").gives(t, "", "read 0 keys")
	do(t, conf(m, modeScan, `,"match":"a:set","valueFormat":"base64"`), "").gives(t, `{"key":"a:set","type":"set","ttlMs":null,"value":["b25l"]}`+"\n")
}

func TestScanOtherDatabase(t *testing.T) {
	m := miniredis.RunT(t)
	must(t, m.DB(3).Set("k", "v"))
	do(t, conf(m, modeScan, `,"match":"*","db":3`), "").gives(t, `{"key":"k","type":"string","ttlMs":null,"value":"v"}`+"\n")
	do(t, conf(m, modeScan, `,"match":"*"`), "").gives(t, "")
}

func TestScanMany(t *testing.T) {
	m := miniredis.RunT(t)
	for i := range 3500 {
		must(t, m.Set(fmt.Sprintf("k%04d", i), fmt.Sprint(i)))
	}
	r := do(t, conf(m, modeScan, `,"match":"k*","maxKeys":3500`), "")
	if n := strings.Count(r.out, "\n"); r.code != 0 || n != 3500 {
		t.Errorf("exit %d, %d rows, %s", r.code, n, r.err)
	}
	do(t, conf(m, modeScan, `,"match":"k*","maxKeys":3499`), "").fails(t, "more than 3499 keys match (maxKeys)")
}

func TestValueLimits(t *testing.T) {
	m := miniredis.RunT(t)
	const limit = `,"maxValueBytes":100`
	must(t, m.Set("fits", strings.Repeat("x", 100)))
	must(t, m.Set("large", strings.Repeat("x", 101)))
	push(t, m, "items", "1", "2", "3", "4", "5", "6")
	do(t, conf(m, modeScan, `,"match":"fits"`+limit), "").logs(t, "read 1 keys")
	do(t, conf(m, modeScan, `,"match":"large"`+limit), "").fails(t, `the value of the key "large" is larger than 100 bytes (maxValueBytes)`)
	do(t, conf(m, modeScan, `,"match":"items"`+limit), "").fails(t, `the key "items" is larger`)
	do(t, conf(m, modeGet, `,"key":"{{k}}"`+limit), `{"k":"large"}`).fails(t, `the key "large" is larger`)
	do(t, conf(m, modeScan, `,"match":"large","values":false`), "").logs(t, "read 1 keys")
}

func TestValueFormats(t *testing.T) {
	m := miniredis.RunT(t)
	must(t, m.Set("json", "{\"a\": 12345678901234567890,\n\"b\": \"<\"}"))
	must(t, m.Set("raw", "\xff\x00"))
	must(t, m.Set("no", payload+"{"))
	must(t, m.Set("bad\xff", "v"))
	m.HSet("h", "n\xff", "v")
	scan := func(more string) result { return do(t, conf(m, modeScan, more), "") }
	scan(`,"match":"json","valueFormat":"json"`).gives(t, `{"key":"json","type":"string","ttlMs":null,"value":{"a":12345678901234567890,"b":"<"}}`+"\n")
	scan(`,"match":"raw","valueFormat":"base64"`).gives(t, `{"key":"raw","type":"string","ttlMs":null,"value":"/wA="}`+"\n")
	scan(`,"match":"raw"`).fails(t, `the value of the key "raw" is not UTF-8 text: set valueFormat: base64`)
	scan(`,"match":"no","valueFormat":"json"`).fails(t, `"no" is not valid JSON`)
	scan(`,"match":"bad*"`).fails(t, `the key "bad\xff" is not UTF-8 text`)
	scan(`,"match":"h","valueFormat":"base64"`).fails(t, "a field whose name is not UTF-8")
	// Base64 of more than a piece.
	must(t, m.Set("long", strings.Repeat("ab", 50_000)))
	r := scan(`,"match":"long","valueFormat":"base64"`)
	var row struct{ Value []byte }
	must(t, json.Unmarshal([]byte(r.out), &row))
	if string(row.Value) != strings.Repeat("ab", 50_000) {
		t.Error("a long value in base64 is not the same")
	}
	must(t, m.Set("long", strings.Repeat("aé€\x00", 30_000)))
	r = scan(`,"match":"long"`)
	var text struct{ Value string }
	must(t, json.Unmarshal([]byte(r.out), &text))
	if text.Value != strings.Repeat("aé€\x00", 30_000) {
		t.Error("a long text is not the same")
	}
}

func TestScanStreams(t *testing.T) {
	m := miniredis.RunT(t)
	_, err := m.XAdd("s", "1-1", []string{"f", "v"})
	must(t, err)
	do(t, conf(m, modeScan, `,"match":"*"`), "").fails(t, `the key "s" holds a value of the type stream`)
	do(t, conf(m, modeScan, `,"match":"*","type":"stream","values":false`), "").gives(t, `{"key":"s","type":"stream","ttlMs":null}`+"\n")
}

func TestGet(t *testing.T) {
	m := miniredis.RunT(t)
	must(t, m.Set("u:1", `{"n":1}`))
	m.HSet("u:2", "f", "v")
	in := `{"id":1, "x": 1.50 }` + "\n\n" + `{"id":9}` + "\r\n" + `{"value":"old","id":2}`
	do(t, conf(m, modeGet, `,"key":"u:{{id}}","valueFormat":"json","batchSize":2`), in).gives(t,
		`{"id":1, "x": 1.50 ,"value":{"n":1}}`+"\n"+`{"id":9,"value":null}`+"\n"+`{"id":2,"value":{"f":"v"}}`+"\n",
		"looked up 3 keys, of which 1 were not there; wrote 3 rows")
	do(t, conf(m, modeGet, `,"key":"u:{{id}}","onMissing":"drop","into":"u"`), in).gives(t,
		`{"id":1, "x": 1.50 ,"u":"{\"n\":1}"}`+"\n"+`{"value":"old","id":2,"u":{"f":"v"}}`+"\n",
		"looked up 3 keys, of which 1 were not there; wrote 2 rows")
	do(t, conf(m, modeGet, `,"key":"u:{{id}}","onMissing":"fail"`), in).fails(t, `line 3: there is no key "u:9"`)
	do(t, conf(m, modeGet, `,"key":"u:1"`), `{}`).gives(t, `{"value":"{\"n\":1}"}`+"\n")
}

// Values that are too large for one answer together come in smaller parts.
func TestGetLargeValues(t *testing.T) {
	m := miniredis.RunT(t)
	var in, want strings.Builder
	for i := range 30 {
		v := strings.Repeat(string(rune('a'+i%26)), 1<<20)
		must(t, m.Set(fmt.Sprint("k", i), v))
		fmt.Fprintf(&in, `{"i":%d}`+"\n", i)
		fmt.Fprintf(&want, `{"i":%d,"value":"%s"}`+"\n", i, v)
	}
	r := do(t, conf(m, modeGet, `,"key":"k{{i}}"`), in.String())
	if r.code != 0 || r.out != want.String() {
		t.Errorf("exit %d, %d bytes, want %d; %s", r.code, len(r.out), want.Len(), r.err)
	}
}

func TestSet(t *testing.T) {
	m := miniredis.RunT(t)
	in := `{"id":1, "v":"<é>"}` + "\n" + `{"id":2,"v":{"a": 1}}` + "\n"
	for range 2 { // started again, it does the same
		do(t, conf(m, modeSet, `,"key":"k:{{id}}","ttlSeconds":60`), in).gives(t, in, "set 2 keys")
		m.CheckGet(t, "k:1", `{"id":1, "v":"<é>"}`)
		if d := m.TTL("k:1"); d != time.Minute {
			t.Errorf("ttl %v", d)
		}
	}
	do(t, conf(m, modeSet, `,"key":"k:{{id}}","valueField":"v"`), in).gives(t, in)
	m.CheckGet(t, "k:1", "<é>")
	m.CheckGet(t, "k:2", `{"a":1}`)
	if d := m.TTL("k:1"); d != 0 {
		t.Errorf("ttl %v", d)
	}
	do(t, conf(m, modeSet, `,"key":"k:{{id}}","onlyIfAbsent":true,"ttlSeconds":5`), `{"id":2}`+"\n"+`{"id":3}`).
		gives(t, `{"id":2}`+"\n"+`{"id":3}`+"\n", "set 1 keys; 1 were there already")
	m.CheckGet(t, "k:2", `{"a":1}`)
	m.CheckGet(t, "k:3", `{"id":3}`)
	if d := m.TTL("k:3"); d != 5*time.Second {
		t.Errorf("ttl %v", d)
	}
}

func TestSetHash(t *testing.T) {
	m := miniredis.RunT(t)
	in := `{"id":1,"s":"é","n":null,"o":{"a": [1]},"b":true}` + "\n"
	m.HSet("h1", "old", "stays")
	do(t, conf(m, modeSet, `,"key":"h{{id}}","hashFields":true,"ttlSeconds":9`), in).gives(t, in)
	got := map[string]string{}
	keys, err := m.HKeys("h1")
	must(t, err)
	for _, k := range keys {
		got[k] = m.HGet("h1", k)
	}
	if want := map[string]string{"old": "stays", "id": "1", "s": "é", "n": "", "o": `{"a":[1]}`, "b": "true"}; !reflect.DeepEqual(got, want) {
		t.Errorf("hash %q", got)
	}
	if d := m.TTL("h1"); d != 9*time.Second {
		t.Errorf("ttl %v", d)
	}
	must(t, m.Set("h2", "text"))
	for _, more := range []string{"", `,"ttlSeconds":9`} {
		do(t, conf(m, modeSet, `,"key":"h{{id}}","hashFields":true`+more), `{"id":3}`+"\n"+`{"id":2}`).fails(t, "line 2: WRONGTYPE", "lines 1 to 2")
	}
	do(t, conf(m, modeSet, `,"key":"h","hashFields":true`), `{}`).fails(t, "line 1: the row has no fields")
}

func TestDelete(t *testing.T) {
	m := miniredis.RunT(t)
	must(t, m.Set("k1", "v"))
	push(t, m, "k2", "v")
	must(t, m.Set("k3", "v"))
	in := `{"id":1}` + "\n" + `{"id":2}` + "\n" + `{"id":7}` + "\n"
	do(t, conf(m, modeDelete, `,"key":"k{{id}}"`), in).gives(t, in, "deleted 2 keys for 3 rows")
	if got := m.Keys(); !slices.Equal(got, []string{"k3"}) {
		t.Errorf("keys %q", got)
	}
}

func TestPublish(t *testing.T) {
	m := miniredis.RunT(t)
	sub := m.NewSubscriber()
	defer sub.Close()
	sub.Subscribe("c.eu")
	got := make(chan []string)
	go func() {
		var all []string
		for range 2 {
			all = append(all, (<-sub.Messages()).Message)
		}
		got <- all
	}()
	in := `{"r":"eu","v":"a"}` + "\n" + `{"r":"us","v":"b"}` + "\n" + `{"r":"eu","v":"c"}` + "\n"
	do(t, conf(m, modePublish, `,"channel":"c.{{r}}","valueField":"v"`), in).gives(t, in, "published 3 messages, received 2 times")
	if all := <-got; !slices.Equal(all, []string{"a", "c"}) {
		t.Errorf("messages %q", all)
	}
}

func TestPush(t *testing.T) {
	m := miniredis.RunT(t)
	in := `{"l":"a","v":"1"}` + "\n" + `{"l":"a","v":"2"}` + "\n" + `{"l":"b","v":3}` + "\n"
	do(t, conf(m, modePush, `,"key":"{{l}}","valueField":"v"`), in).gives(t, in, "pushed 3 items")
	wantList(t, m, "a", "1", "2")
	wantList(t, m, "b", "3")
	// Started again, it pushes again.
	do(t, conf(m, modePush, `,"key":"{{l}}","valueField":"v","maxLength":3`), in).gives(t, in)
	wantList(t, m, "a", "2", "1", "2")
	do(t, conf(m, modePush, `,"key":"{{l}}","valueField":"v","maxLength":1,"side":"left","batchSize":1`), in).gives(t, in)
	wantList(t, m, "a", "2")
	do(t, conf(m, modePush, `,"key":"whole"`), `{"a": 1} `).gives(t, `{"a": 1} `+"\n")
	wantList(t, m, "whole", `{"a": 1}`)
}

func TestPop(t *testing.T) {
	m := miniredis.RunT(t)
	push(t, m, "q", `{"n": 1}`, "2", `"3"`, "4", "5")
	do(t, conf(m, modePop, `,"key":"q","maxItems":3,"batchSize":2,"valueFormat":"json"`), "x\n").
		gives(t, `{"key":"q","value":{"n":1}}`+"\n"+`{"key":"q","value":2}`+"\n"+`{"key":"q","value":"3"}`+"\n", `took 3 items from the list "q"`)
	wantList(t, m, "q", "4", "5")
	do(t, conf(m, modePop, `,"key":"q","maxItems":9,"side":"right"`), "").
		gives(t, `{"key":"q","value":"5"}`+"\n"+`{"key":"q","value":"4"}`+"\n")
	do(t, conf(m, modePop, `,"key":"q","maxItems":9`), "").gives(t, "", "took 0 items")
	must(t, m.Set("text", "v"))
	do(t, conf(m, modePop, `,"key":"text","maxItems":9`), "").fails(t, "WRONGTYPE")
}

// An item that cannot be a row stays, and those before it are taken.
func TestPopBadItem(t *testing.T) {
	m := miniredis.RunT(t)
	push(t, m, "q", "1", "2", payload, "4")
	cfg := conf(m, modePop, `,"key":"q","maxItems":9,"valueFormat":"json"`)
	r := do(t, cfg, "")
	r.fails(t, "the next item of", "which was left there, is not valid JSON", "2 items were taken from the list before and are no longer in it")
	if strings.Count(r.out, "\n") != 2 {
		t.Errorf("rows %s", r.out)
	}
	wantList(t, m, "q", payload, "4")
	do(t, cfg, "").fails(t, "which was left there")
	wantList(t, m, "q", payload, "4")

	push(t, m, "big", strings.Repeat("x", 101))
	do(t, conf(m, modePop, `,"key":"big","maxItems":9,"maxValueBytes":100`), "").fails(t, "which was left there, is larger than 100 bytes")
	if n := len(list(t, m, "big")); n != 1 {
		t.Errorf("%d items left", n)
	}
}

// hook calls f after each write with all that was written.
type hook struct {
	b rilltest.Buffer
	f func(all string) error
}

func (h *hook) Write(p []byte) (int, error) {
	n, _ := h.b.Write(p)
	return n, h.f(h.b.String())
}

// Each batch is out before the next is taken.
func TestPopWritesBeforeItTakesMore(t *testing.T) {
	m := miniredis.RunT(t)
	push(t, m, "q", "1", "2", "3", "4", "5", "6", "7")
	h := &hook{f: func(all string) error {
		if out, left := strings.Count(all, "\n"), len(list(t, m, "q")); out+left != 7 {
			t.Errorf("%d rows are out while %d items are in the list", out, left)
		}
		return nil
	}}
	var errb rilltest.Buffer
	if code := start(context.Background(), t, conf(m, modePop, `,"key":"q","maxItems":7,"batchSize":3`), "", strings.NewReader(""), h, &errb); code != 0 {
		t.Error(errb.String())
	}

	// When the output fails, no more is taken.
	push(t, m, "q", "1", "2", "3", "4")
	h = &hook{f: func(string) error { return io.ErrClosedPipe }}
	if code := start(context.Background(), t, conf(m, modePop, `,"key":"q","maxItems":7,"batchSize":3`), "", strings.NewReader(""), h, &errb); code != 1 {
		t.Errorf("exit %d", code)
	}
	wantList(t, m, "q", "4")
	result{1, "", errb.String()}.logs(t, "3 items were taken from the list before")

	// Nor after a stop, but the batch at hand is written.
	push(t, m, "q", "5", "6", "7")
	ctx, cancel := context.WithCancel(context.Background())
	h = &hook{f: func(string) error { cancel(); return nil }}
	errb = rilltest.Buffer{}
	if code := start(ctx, t, conf(m, modePop, `,"key":"q","maxItems":7,"batchSize":3`), "", strings.NewReader(""), h, &errb); code != 0 {
		t.Errorf("exit %d", code)
	}
	wantList(t, m, "q", "7")
	if n := strings.Count(h.b.String(), "\n"); n != 3 {
		t.Errorf("%d rows, want 3", n)
	}
	result{0, "", errb.String()}.logs(t, "stopped; 3 items were taken")
}

func TestBadRows(t *testing.T) {
	m := miniredis.RunT(t)
	for in, want := range map[string]string{
		`{"id":1}` + "\n" + `[1]`:     "line 2: the row is not a JSON object",
		`{"id":1}` + "\n\n" + payload: "line 3: the row is not a JSON object",
		`{"x":"` + payload + `"}`:     "line 1: key: {{id}}: the row has no such field",
		`{"id":null}`:                 "line 1: the key is empty",
		`{"id":""}`:                   "line 1: the key is empty",
		"{\"id\":\"\xff\"}":           "line 1: the row is not valid UTF-8",
		`{"id":"\ud800"}`:             "half a character",
		`{"id":"` + strings.Repeat("x", 64<<10+1) + `"}`: "the key is more than 64 KiB",
		`{"id":"` + strings.Repeat("x", 1<<20) + `"}`:    "is more than 1 MiB",
		`{"x":"` + strings.Repeat("x", 8<<20) + `"}`:     "line 1: the row is more than 8 MiB",
	} {
		do(t, conf(m, modeSet, `,"key":"{{id}}"`), in).fails(t, want)
	}
	for in, want := range map[string]string{
		`{"id":1}`:              "line 1: the row has no field \"v\" (valueField)",
		`{"id":1,"v":null}`:     "is null, which Redis cannot hold",
		`{"id":1,"v":"\udc00"}`: "half a character",
	} {
		do(t, conf(m, modeSet, `,"key":"{{id}}","valueField":"v"`), in).fails(t, want)
	}
	var fields strings.Builder
	for i := range maxFields + 1 {
		fmt.Fprintf(&fields, `,"f%d":1`, i)
	}
	do(t, conf(m, modeSet, `,"key":"k","hashFields":true`), "{"+fields.String()[1:]+"}").fails(t, "more than 10000 fields")
	if n := len(m.Keys()); n != 0 {
		t.Errorf("%d keys were written", n)
	}
}

// A failure stops at its batch: rows of the ones before are out, no others.
func TestFailureInABatch(t *testing.T) {
	m := miniredis.RunT(t)
	push(t, m, "k3", "v")
	in := `{"k":"n1"}` + "\n" + `{"k":"n2"}` + "\n" + `{"k":"k3"}` + "\n" + `{"k":"n4"}` + "\n" + `{"k":"n5"}` + "\n"
	must(t, m.Set("n4", "text"))
	r := do(t, conf(m, modePush, `,"key":"{{k}}","batchSize":2`), in)
	r.fails(t, "line 4: WRONGTYPE", "; 2 rows were done before")
	if want := `{"k":"n1"}` + "\n" + `{"k":"n2"}` + "\n"; r.out != want {
		t.Errorf("rows %s", r.out)
	}
	if m.Exists("n5") {
		t.Error("it went on after the failure")
	}
}

// Rows are passed on while the input pauses.
func TestInputPauses(t *testing.T) {
	m := miniredis.RunT(t)
	in, inW := io.Pipe()
	outR, out := io.Pipe()
	var errb rilltest.Buffer
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	go func() { done <- start(ctx, t, conf(m, modeSet, `,"key":"{{id}}"`), "", in, out, &errb) }()
	br := bufio.NewReader(outR)
	for i := range 3 {
		row := fmt.Sprintf(`{"id":%d}`+"\n", i)
		_, err := io.WriteString(inW, row)
		must(t, err)
		if got, err := br.ReadString('\n'); err != nil || got != row {
			t.Fatalf("row %q, %v", got, err)
		}
	}
	// It stops while it waits for input.
	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Errorf("stopped: exit %d", code)
		}
		result{0, "", errb.String()}.logs(t, "stopped; 3 rows were done before")
	case <-time.After(5 * time.Second):
		t.Fatal("it does not stop")
	}
}

func TestTimeout(t *testing.T) {
	m := miniredis.RunT(t)
	in, _ := io.Pipe()
	var out, errb rilltest.Buffer
	if code := start(context.Background(), t, conf(m, modeSet, `,"key":"{{id}}","timeoutMs":200`), "", in, &out, &errb); code != 1 {
		t.Errorf("exit %d", code)
	}
	result{1, "", errb.String()}.logs(t, "the node took more than 200 ms (timeoutMs)")
}

func TestUnreachable(t *testing.T) {
	silent := rilltest.Silent(t)
	do(t, fmt.Sprintf(`{"mode":"delete","key":"k","host":%q,"connectTimeoutMs":200}`, silent), "").fails(t, "did not answer within 200ms (connectTimeoutMs)")
	do(t, `{"mode":"delete","key":"k","host":"127.0.0.1:1"}`, "").fails(t, "connecting to 127.0.0.1:1", "refused")

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, cancel)
	var out, errb rilltest.Buffer
	begin := time.Now()
	if code := start(ctx, t, fmt.Sprintf(`{"mode":"delete","key":"k","host":%q}`, silent), "", strings.NewReader(""), &out, &errb); code != 0 {
		t.Errorf("stopped: exit %d", code)
	}
	if d := time.Since(begin); d > 3*time.Second {
		t.Errorf("it took %v to stop", d)
	}
}

func creds(t testing.TB, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	must(t, os.Mkdir(filepath.Join(dir, "box"), 0o700))
	for k, v := range files {
		must(t, os.WriteFile(filepath.Join(dir, "box", k), []byte(v), 0o600))
	}
	return dir
}

const secret = "pa/ss wörd-77"

func TestLogin(t *testing.T) {
	m := miniredis.RunT(t)
	m.RequireAuth(secret)
	plain := conf(m, modeDelete, `,"key":"k","credential":"box","allowPlaintextAuth":true`)
	box := func(more ...string) string {
		files := map[string]string{"password": secret + "\n", "hosts": m.Addr(), "allowPlaintext": "true\n"}
		for i := 0; i < len(more); i += 2 {
			if files[more[i]] = more[i+1]; more[i+1] == "" {
				delete(files, more[i])
			}
		}
		return creds(t, files)
	}
	doWith(t, plain, box(), "").gives(t, "")
	doWith(t, plain, box("hosts", "other:1,\n "+m.Addr()+"\n"), "").gives(t, "")
	r := doWith(t, plain, box("hosts", "*\n"), "")
	r.gives(t, "", "WARNING: the key hosts of the credential box is *")

	refused := func(cfg, dir string, texts ...string) {
		t.Helper()
		before := m.TotalConnectionCount()
		r := doWith(t, cfg, dir, "")
		r.fails(t, texts...)
		if m.TotalConnectionCount() != before {
			t.Error("it connected")
		}
		if strings.Contains(r.err, secret) {
			t.Errorf("the log has the password: %s", r.err)
		}
	}
	refused(plain, box("hosts", ""), "no key hosts", "no connection was made")
	refused(plain, box("hosts", "", "password", "", "clientKey", "x"), "no key hosts")
	refused(plain, box("hosts", "127.0.0.1:\u0661"), "not a list of host:port")
	refused(plain, box("hosts", "example.com:6379"), "host is not one of those the credential box is for")
	refused(plain, box("hosts", "127.0.0.1:1"), "is not one of those")
	refused(plain, box("hosts", "127.0.0.1"), "not a list of host:port")
	refused(plain, box("hosts", "*,"+m.Addr()), "not a list of host:port")
	refused(plain, box("hosts", " \n"), "is empty")
	refused(plain, box("password", "\n"), "box/password is empty or holds more than one line")
	refused(plain, box("password", "", "username", "ann"), "a username and no password")
	refused(plain, creds(t, nil), "has none of the keys")
	// The Pipeline and the credential must both allow a login without TLS.
	refused(conf(m, modeDelete, `,"key":"k","credential":"box"`), box(), "a login without tls", "allowPlaintextAuth: true", "the key allowPlaintext")
	refused(plain, box("allowPlaintext", ""), "a login without tls", "give the credential the key allowPlaintext with the text true")
	refused(plain, box("allowPlaintext", "yes"), "the key allowPlaintext")
	refused(plain, box("ca", "x"), "has certificates", "tls is off")
	refused(plain, box("clientCert", "x"), "has certificates", "tls is off")
	refused(plain, creds(t, map[string]string{"ca": "x"}), "has certificates", "tls is off")

	wrong := doWith(t, plain, box("password", secret+"x"), "")
	wrong.fails(t, "WRONGPASS", "username or password is wrong")
	if strings.Contains(wrong.err, secret) {
		t.Error("the log has the password")
	}
	do(t, conf(m, modeDelete, `,"key":"k"`), "").fails(t, "NOAUTH", "give the node a credential")

	acl := miniredis.RunT(t)
	acl.RequireUserAuth("ann", secret)
	dir := creds(t, map[string]string{"username": "ann", "password": secret, "hosts": acl.Addr(), "allowPlaintext": "true"})
	doWith(t, conf(acl, modeDelete, `,"key":"k","credential":"box","allowPlaintextAuth":true`), dir, "").gives(t, "")
}

// authority signs certificates for the tests.
type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  string
}

func newAuthority(t *testing.T) *authority {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test authority"}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	must(t, err)
	cert, err := x509.ParseCertificate(der)
	must(t, err)
	return &authority{cert, key, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))}
}

// leaf is a certificate for ip, and its key, in PEM.
func (a *authority) leaf(t *testing.T, ip string) (cert, key string) {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "leaf"}, IPAddresses: []net.IP{net.ParseIP(ip)},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, a.cert, &k.PublicKey, a.key)
	must(t, err)
	kder, err := x509.MarshalPKCS8PrivateKey(k)
	must(t, err)
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kder}))
}

func TestTLS(t *testing.T) {
	a := newAuthority(t)
	serve := func(ip string, mutual bool) *miniredis.Miniredis {
		cert, key := a.leaf(t, ip)
		pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
		must(t, err)
		tc := &tls.Config{Certificates: []tls.Certificate{pair}}
		if mutual {
			tc.ClientAuth, tc.ClientCAs = tls.RequireAndVerifyClientCert, x509.NewCertPool()
			tc.ClientCAs.AddCert(a.cert)
		}
		m := miniredis.NewMiniRedis()
		must(t, m.StartTLS(tc))
		t.Cleanup(m.Close)
		return m
	}
	const with = `,"key":"k{{i}}","tls":true,"credential":"box"`
	ca := creds(t, map[string]string{"ca": a.pem})
	in := `{"i":1}` + "\n"

	m := serve("127.0.0.1", false)
	m.RequireAuth(secret)
	doWith(t, conf(m, modeSet, with), creds(t, map[string]string{"ca": a.pem, "password": secret, "hosts": m.Addr()}), in).gives(t, in)
	do(t, conf(m, modeSet, `,"key":"k","tls":true`), in).fails(t, "certificate is not trusted", "key ca")
	do(t, conf(m, modeSet, `,"key":"k"`), in).fails(t, "connecting to")
	doWith(t, conf(m, modeSet, with), creds(t, map[string]string{"ca": "no"}), in).fails(t, "box/ca is not one or more certificates")
	doWith(t, conf(serve("127.0.0.2", false), modeSet, with), ca, in).fails(t, "certificate is not for its address")
	doWith(t, conf(miniredis.RunT(t), modeSet, with), ca, in).fails(t, "connecting to", "tls may be on or off")

	m = serve("127.0.0.1", true)
	cert, key := a.leaf(t, "127.0.0.1")
	files := map[string]string{"ca": a.pem, "clientCert": cert, "clientKey": key, "hosts": m.Addr()}
	doWith(t, conf(m, modeSet, with), creds(t, files), in).gives(t, in)
	doWith(t, conf(m, modeSet, with), ca, in).fails(t, "connecting to")
	delete(files, "clientCert")
	doWith(t, conf(m, modeSet, with), creds(t, files), in).fails(t, "only one of the keys clientCert and clientKey")
}

func TestConfigRefused(t *testing.T) {
	const conn = `"host":"h:1"`
	for cfg, want := range map[string]string{
		`{}`:                       "mode is required",
		`{"mode":"flush"}`:         `mode "flush" is not one of`,
		`{"mode":"get","key":"k"}`: "host is required",
		`{"mode":"get","key":"k","host":"redis://u:` + payload + `@h:1"}`:              "host is not host:port",
		"{\"mode\":\"get\",\"key\":\"k\",\"host\":\"\u212aube:1\"}":                    "host is not host:port",
		`{"mode":"get","key":"k","host":"h"}`:                                          "host is not host:port",
		`{"mode":"get","key":"k","host":"h:0"}`:                                        "host is not host:port",
		`{"mode":"get",` + conn + `}`:                                                  "key is required in mode get",
		`{"mode":"get",` + conn + `,"key":"{{a"}`:                                      "config: key",
		`{"mode":"get",` + conn + `,"key":"k","x":1}`:                                  "unknown field",
		`{"mode":"get",` + conn + `,"key":"k","credential":"../x"}`:                    "not a credential name",
		`{"mode":"get",` + conn + `,"key":"k","ttlSeconds":1}`:                         "ttlSeconds is not for mode get",
		`{"mode":"get",` + conn + `,"key":"k","onMissing":"skip"}`:                     "onMissing",
		`{"mode":"get",` + conn + `,"key":"k","batchSize":10001}`:                      "batchSize is 10001",
		`{"mode":"get",` + conn + `,"key":"k","maxValueBytes":16777217}`:               "maxValueBytes is",
		`{"mode":"scan",` + conn + `}`:                                                 "match is required",
		`{"mode":"scan",` + conn + `,"match":"*","key":"k"}`:                           "key is not for mode scan",
		`{"mode":"scan",` + conn + `,"match":"*","type":"json"}`:                       "type \"json\" is not one of string, hash",
		`{"mode":"scan",` + conn + `,"match":"*","type":"stream"}`:                     "values: false",
		`{"mode":"scan",` + conn + `,"match":"a{{b}}"}`:                                "match is not a template",
		`{"mode":"scan",` + conn + `,"match":"*","values":false,"valueFormat":"json"}`: "not used with values: false",
		`{"mode":"scan",` + conn + `,"match":"*","values":false,"maxValueBytes":5}`:    "not used with values: false",
		`{"mode":"pop",` + conn + `,"key":"{{b}}","maxItems":1}`:                       "key is not a template",
		`{"mode":"pop",` + conn + `,"key":"k"}`:                                        "maxItems is required",
		`{"mode":"pop",` + conn + `,"maxItems":1}`:                                     "key is required in mode pop",
		`{"mode":"pop",` + conn + `,"key":"k","maxItems":1000001}`:                     "maxItems is 1000001",
		`{"mode":"publish",` + conn + `}`:                                              "channel is required",
		`{"mode":"push",` + conn + `,"key":"k","side":"top"}`:                          "side \"top\"",
		`{"mode":"set",` + conn + `,"key":"k","ttlSeconds":-1}`:                        "ttlSeconds is -1",
		`{"mode":"set",` + conn + `,"key":"k","hashFields":true,"valueField":"v"}`:     "leave valueField out",
		`{"mode":"set",` + conn + `,"key":"k","hashFields":true,"onlyIfAbsent":true}`:  "onlyIfAbsent is not for hashes",
	} {
		do(t, cfg, "").fails(t, want)
	}
}

// The environment, which the author of a Pipeline sets, cannot name an
// authority to trust. (macOS does not read these variables, so the test looks
// at them and not at a connection.)
func TestEnvironmentCannotChooseAuthorities(t *testing.T) {
	t.Setenv("SSL_CERT_FILE", "/x")
	t.Setenv("SSL_CERT_DIR", "/x")
	do(t, `{}`, "")
	for _, name := range []string{"SSL_CERT_FILE", "SSL_CERT_DIR"} {
		if v, ok := os.LookupEnv(name); ok {
			t.Errorf("%s is still %q", name, v)
		}
	}
}
