package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"reflect"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"runnel.stream/runnel/rills/internal/rilltest"
)

func row1(t *testing.T, doc bson.Raw) string {
	t.Helper()
	var b bytes.Buffer
	w := bufio.NewWriterSize(&b, 4096)
	must(t, writeRow(w, doc))
	must(t, w.Flush())
	return b.String()
}

// writeRow says what the driver says, of every type.
func TestWriteRowIsTheDrivers(t *testing.T) {
	dec, err := bson.ParseDecimal128("12.50")
	must(t, err)
	id, err := bson.ObjectIDFromHex("0123456789abcdef01234567")
	must(t, err)
	long := strings.Repeat("a", pieceSize-1) + strings.Repeat("é\n", pieceSize)
	doc, err := bson.Marshal(bson.D{
		{Key: "_id", Value: id}, {Key: "s", Value: "<é>\"\\\n\u2028&\x7f\x00"}, {Key: "long", Value: long}, {Key: "k\"ey", Value: ""},
		{Key: "i32", Value: int32(-5)}, {Key: "i64", Value: int64(math.MaxInt64)}, {Key: "f", Value: bson.A{1.0, 0.1, 1e300, -2.5e-9, math.NaN(), math.Inf(1), math.Inf(-1)}},
		{Key: "b", Value: true}, {Key: "null", Value: nil}, {Key: "empty", Value: bson.D{{Key: "d", Value: bson.D{}}, {Key: "a", Value: bson.A{}}}},
		{Key: "at", Value: bson.A{bson.DateTime(0), bson.DateTime(1766491200123), bson.DateTime(1766491200100), bson.DateTime(-1), bson.DateTime(math.MaxInt64 / 2)}},
		{Key: "bin", Value: bson.A{bson.Binary{Subtype: 4, Data: []byte("0123456789abcdef")}, bson.Binary{Data: []byte{0xff}}, bson.Binary{Data: []byte{}}}},
		{Key: "re", Value: bson.Regex{Pattern: "^a\"", Options: "i"}}, {Key: "dec", Value: dec}, {Key: "ts", Value: bson.Timestamp{T: 5, I: 6}},
		{Key: "code", Value: bson.JavaScript("f(\"x\")")}, {Key: "sym", Value: bson.Symbol("s\"")}, {Key: "cws", Value: bson.CodeWithScope{Code: "f()", Scope: bson.D{{Key: "x", Value: 1}}}},
		{Key: "ptr", Value: bson.DBPointer{DB: "db.c", Pointer: id}}, {Key: "min", Value: bson.MinKey{}}, {Key: "max", Value: bson.MaxKey{}}, {Key: "undef", Value: bson.Undefined{}},
	})
	must(t, err)
	want, err := bson.MarshalExtJSON(bson.Raw(doc), false, false)
	must(t, err)
	got := row1(t, doc)
	var g, w any
	must(t, json.Unmarshal([]byte(got), &g))
	must(t, json.Unmarshal(want, &w))
	if !reflect.DeepEqual(g, w) || strings.Count(got, "\n") != 1 {
		t.Errorf("got\n%.3000s\nwant\n%.3000s", got, want)
	}
	// And it is read back as it was, but for the width of whole numbers.
	back, err := toBSON([]byte(got))
	must(t, err)
	if again := row1(t, back); again != got {
		t.Errorf("read back\n%.3000s\nwant\n%.3000s", again, got)
	}
	for _, bad := range []bson.Raw{nil, doc[:20], append(bytes.Clone(doc[:len(doc)-1]), 1), {5, 0, 0, 0, 1}, {9, 0, 0, 0, 2, 'a', 0, 9, 0}} {
		if err := writeRow(bufio.NewWriter(io.Discard), bad); err == nil {
			t.Errorf("bad BSON of %d bytes was written", len(bad))
		}
	}
	// A text that is not UTF-8, longer than a piece.
	doc, err = bson.Marshal(bson.D{{Key: "s", Value: strings.Repeat("\x80", 2*pieceSize+5)}})
	must(t, err)
	if !json.Valid([]byte(row1(t, doc))) {
		t.Error("a text that is not UTF-8 makes no JSON")
	}
}

func TestToBSON(t *testing.T) {
	doc, err := toBSON([]byte(` {"b":1,"a":5000000000,"f":1.0,"d":{"$date":"2026-12-26T10:00:00.5Z"},"big":9223372036854775807,"s":"\ud83d\ude00 \\ud800","q":"a\"b\\","l":{"$numberLong":"7"},"e":1e2} `))
	must(t, err)
	want := bson.D{{Key: "b", Value: int32(1)}, {Key: "a", Value: int64(5000000000)}, {Key: "f", Value: 1.0},
		{Key: "d", Value: bson.NewDateTimeFromTime(time.Date(2026, 12, 26, 10, 0, 0, 5e8, time.UTC))}, {Key: "big", Value: int64(math.MaxInt64)},
		{Key: "s", Value: "😀 \\ud800"}, {Key: "q", Value: "a\"b\\"}, {Key: "l", Value: int64(7)}, {Key: "e", Value: 100.0}}
	var got bson.D
	must(t, bson.Unmarshal(doc, &got))
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %#v", got)
	}
}

// peak is the most heap f takes above what there was.
func peak(f func()) uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	base := m.HeapInuse
	var most atomic.Uint64
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			if m.HeapInuse > base+most.Load() {
				most.Store(m.HeapInuse - base)
			}
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
	}()
	f()
	close(stop)
	<-done
	return most.Load()
}

// kept is the heap that is still in use after f.
func kept(f func()) int64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.GC()
	runtime.ReadMemStats(&after)
	return int64(after.HeapAlloc) - int64(before.HeapAlloc)
}

// The documents and rows that grow most stay within some times their limit.
func TestMemory(t *testing.T) {
	doc, err := bson.Marshal(bson.D{{Key: "s", Value: strings.Repeat("\x01", maxDocument-100)}})
	must(t, err)
	if got := peak(func() { must(t, writeRow(bufio.NewWriter(io.Discard), doc)) }); got > 64<<20 {
		t.Errorf("writing a document of control characters took %d MiB", got>>20)
	}
	for name, text := range map[string]string{
		"numbers":      `{"a":[` + strings.Repeat("0,", maxValues-10) + `0]}`,
		"many numbers": `{"a":[` + strings.Repeat("0,", maxRow/2-10) + `0]}`,
		"objects":      `{"a":[` + strings.Repeat(`{"a":0},`, maxValues/2-10) + `0]}`,
		"escapes":      `{"a":"` + strings.Repeat(`\u0001`, maxRow/6-10) + `"}`,
	} {
		if got := peak(func() { _, err = toBSON([]byte(text)) }); got > 160<<20 {
			t.Errorf("reading %s took %d MiB", name, got>>20)
		} else {
			t.Logf("%s: %d MiB, %v", name, got>>20, err)
		}
	}
}

// An input far larger than the bounds is never held.
func TestMemoryOfAnInput(t *testing.T) {
	f := newFake(t)
	f.fail["insert"] = bson.D{{Key: "n", Value: int32(1)}, ok1} // stored nowhere
	rows := 300
	if raceEnabled {
		rows = 40
	}
	line := fmt.Sprintf("{\"a\":%q}\n", strings.Repeat("x", 1<<20))
	in := io.LimitReader(&repeat{text: line}, int64(rows*len(line)))
	var code int
	got := peak(func() {
		r := &fakeSink{}
		code = run(t.Context(), options{configPath: rilltest.Config(t, f.config("insert", ""))}, in, r, io.Discard)
		if r.n != rows*len(line) {
			t.Errorf("%d bytes passed on", r.n)
		}
	})
	f.mu.Lock()
	kept := 0 // the fake keeps the commands, though not their lists
	for _, c := range f.commands {
		kept += len(c)
	}
	f.mu.Unlock()
	t.Logf("%d MiB, %d MiB kept by the fake", got>>20, kept>>20)
	if code != 0 || got > 250<<20 {
		t.Errorf("exit %d, %d MiB", code, got>>20)
	}
}

type repeat struct {
	text string
	at   int
}

func (r *repeat) Read(p []byte) (int, error) {
	n := copy(p, r.text[r.at:])
	r.at = (r.at + n) % len(r.text)
	return n, nil
}

type fakeSink struct{ n int }

func (s *fakeSink) Write(p []byte) (int, error) { s.n += len(p); return len(p), nil }

// Values whose length lies: an error, or JSON, but no panic.
func TestLyingLengths(t *testing.T) {
	le := func(n int32, more ...byte) []byte {
		return append(binary.LittleEndian.AppendUint32(nil, uint32(n)), more...)
	}
	for name, c := range map[string]struct {
		kind byte
		data []byte
	}{
		"text of length 0": {2, le(0)}, "negative": {2, le(-1)}, "overflow": {2, le(math.MaxInt32)}, "no final zero": {2, le(2, 'a', 'b')},
		"code": {13, le(0)}, "symbol": {14, le(0)}, "code with scope": {15, le(4)}, "pointer": {12, le(0, make([]byte, 12)...)}, "array": {4, le(4)},
		"old binary": {5, le(4, append([]byte{2}, le(100)...)...)}, "short old binary": {5, le(2, 2, 1, 2)},
	} {
		doc := append(le(int32(4+3+len(c.data)+1), c.kind, 'a', 0), c.data...)
		doc = append(doc, 0)
		var b bytes.Buffer
		w := bufio.NewWriter(&b)
		err := safely(func() error { return writeRow(w, doc) })
		must(t, w.Flush())
		if err == nil {
			t.Errorf("%s: written as %s", name, b.String())
		}
	}
}
