package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/rilltest"
)

// repeat reads as head, n times s, and tail, without holding them.
func repeat(head, s string, n int, tail string) io.Reader {
	return io.MultiReader(strings.NewReader(head), &repeater{s: s, left: n * len(s)}, strings.NewReader(tail))
}

type repeater struct {
	s         string
	off, left int
}

func (r *repeater) Read(p []byte) (int, error) {
	if r.left == 0 {
		return 0, io.EOF
	}
	n := 0
	for n < len(p) && r.left > 0 {
		c := copy(p[n:min(len(p), n+r.left)], r.s[r.off:])
		r.off = (r.off + c) % len(r.s)
		n, r.left = n+c, r.left-c
	}
	return n, nil
}

// maxPeak is what the heap may grow by, garbage included, whatever the input.
const maxPeak = 192 << 20

// The caps hold for the memory taken, not only for what comes out.
func TestMemoryBounded(t *testing.T) {
	const mib = 1 << 20
	summary := func(more obj) obj { return merge(obj{"mode": "summary"}, more) }
	for name, c := range map[string]struct {
		conf obj
		in   func() io.Reader
		want string // of the failure; "": sent
	}{
		"a row of quotes, html": {obj{"html": "{{a}}"}, func() io.Reader { return repeat(`{"a":"`, "'", 30*mib, "\"}\n") }, "line 1: the row is more than 1 MiB"},
		"five placeholders":     {obj{"html": "{{a}}{{a}}{{a}}{{a}}{{a}}"}, func() io.Reader { return repeat(`{"a":"`, "'", 30*mib, "\"}\n") }, "line 1: the row is more than 1 MiB"},
		"an array not read":     {obj{"text": "{{b}}"}, func() io.Reader { return repeat(`{"b":1,"a":[1`, ",1", 15*mib, "]}\n") }, "line 1: the row is more than 1 MiB"},
		"one line":              {nil, func() io.Reader { return repeat("", "x", 200*mib, "\n") }, "line 1: the row is more than 1 MiB"},
		"one line, summary":     {summary(nil), func() io.Reader { return repeat("", "x", 200*mib, "\n") }, "line 1: the row is more than 10 MiB"},
		"tiny rows, attached":   {summary(obj{"attachRows": obj{}}), func() io.Reader { return repeat("", "1\n", 5*mib-1, "") }, ""},
		"tiny rows, csv":        {summary(obj{"attachRows": obj{"format": "csv"}}), func() io.Reader { return repeat("", "{\"\":1}\n", mib, "") }, ""},
		"allowed, quotes":       {obj{"html": strings.Repeat("{{a}}", 50)}, func() io.Reader { return repeat(`{"a":"`, "'", mib-10, "\"}\n") }, "html: it has more than 2 MiB"},
		"allowed, array":        {obj{"text": "{{b}}"}, func() io.Reader { return repeat(`{"b":1,"a":[1`, ",1", mib/2-10, "]}\n") }, ""},
		"allowed, last array":   {summary(obj{"text": "{{first.b}} {{last.b}}"}), func() io.Reader { return repeat("", `{"b":1,"a":[1`+strings.Repeat(",1", mib/2-10)+"]}\n", 5, "") }, ""},
		"allowed, all rows":     {obj{"text": "{{a}}"}, func() io.Reader { return repeat("", `{"a":"`+strings.Repeat("x", mib-20)+"\"}\n", 31, "") }, ""},
		"allowed, all at once": {summary(obj{"text": "{{rows}}", "html": "{{rows}}", "attachRows": obj{"format": "csv"}}),
			func() io.Reader { return repeat("", `{"a":"`+strings.Repeat("é", 4500)+"\"}\n", 9*mib/9010, "") }, ""},
		"allowed, small objects": {summary(obj{"text": "{{first.b}} {{last.b}} {{rows.1.b}}"}), func() io.Reader {
			return repeat("", `{"b":1,"a":[{"a":1}`+strings.Repeat(`,{"a":1}`, mib/16-10)+"]}\n", 2, `{"b":1,"a":[{"a":1}`+strings.Repeat(`,{"a":1}`, mib/8-10)+"]}\n")
		}, "{{rows}}: the first 3 rows"},
		"allowed, small objects, last": {summary(obj{"text": "{{first.b}} {{last.b}} {{rows.1.b}}"}), func() io.Reader {
			return repeat("", `{"b":1,"a":[{"a":1}`+strings.Repeat(`,{"a":1}`, mib/800-10)+"]}\n", 100, `{"b":1,"a":[{"a":1}`+strings.Repeat(`,{"a":1}`, mib/8-10)+"]}\n")
		}, ""},
		"allowed, one large row to csv": {summary(obj{"attachRows": obj{"format": "csv"}}), func() io.Reader { return repeat(`{"a":[1`, ",1", 4*mib, "]}\n") }, ""},
	} {
		t.Run(name, func(t *testing.T) {
			f := (&fakeSMTP{discard: true}).start(t)
			o := options{configPath: rilltest.Config(t, conf(f, c.conf)), credentialsDir: t.TempDir()}
			var m runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&m)
			before, peak := m.HeapAlloc, uint64(0)
			stop, done := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(done)
				var m runtime.MemStats
				for {
					runtime.ReadMemStats(&m)
					peak = max(peak, m.HeapAlloc)
					select {
					case <-stop:
						return
					case <-time.After(500 * time.Microsecond):
					}
				}
			}()
			var errb rilltest.Buffer
			code := run(t.Context(), o, c.in(), io.Discard, &errb)
			close(stop)
			<-done
			grown := uint64(0)
			if peak > before {
				grown = peak - before
			}
			t.Logf("peak heap %d MiB", grown/mib)
			if grown > maxPeak {
				t.Errorf("the heap grew by %d MiB, want at most %d", grown/mib, maxPeak/mib)
			}
			if (code == 0) != (c.want == "") || !strings.Contains(errb.String(), c.want) || (len(f.emails()) > 0) != (c.want == "") {
				t.Errorf("exit %d, %d emails: %s", code, len(f.emails()), errb.String())
			}
		})
	}
}

// A password is sent only to servers the operator named.
func TestLoginNeedsHosts(t *testing.T) {
	f := (&fakeSMTP{auth: "PLAIN", user: user, pass: pass}).start(t)
	c := conf(f, obj{"credential": "mail", "allowPlaintextAuth": true})
	dir := creds(t, map[string]string{"username": user, "password": pass, "allowPlaintext": "true"})
	must(t, os.Remove(filepath.Join(dir, "mail", "hosts")))
	r := runEmail(t, options{credentialsDir: dir}, c, strings.NewReader("1\n"))
	wantFail(t, r, "the credential mail has a password and no key hosts", "add the key hosts", "* for any server")
	if f.connections() != 0 {
		t.Errorf("%d connections", f.connections())
	}
	for _, hosts := range []string{"*\n", "smtp.example.com, *"} {
		r = runEmail(t, options{credentialsDir: creds(t, map[string]string{"username": user, "password": pass, "hosts": hosts, "allowPlaintext": "true"})}, c, strings.NewReader("1\n"))
		if r.code != 0 || r.err != "email: WARNING: the key hosts of the credential mail has *: whoever edits the Pipeline can have its login sent to any server\n"+
			"email: sent 1 email, for the one row\n" {
			t.Errorf("%q: %+v", hosts, r)
		}
	}
	if len(f.emails()) != 2 {
		t.Errorf("%d emails", len(f.emails()))
	}
}

// What a server says to a login stays out of the log, whole or in part.
func TestLoginAnswerNotLogged(t *testing.T) {
	blob := base64.StdEncoding.EncodeToString([]byte("\x00" + user + "\x00" + pass))
	for _, mech := range []string{"PLAIN", "LOGIN"} {
		f := (&fakeSMTP{auth: mech, user: user, pass: "other"}).start(t)
		r := runEmail(t, options{credentialsDir: creds(t, map[string]string{"username": user, "password": pass, "allowPlaintext": "true"})},
			conf(f, obj{"credential": "mail", "allowPlaintextAuth": true}), strings.NewReader("1\n"))
		wantFail(t, r, "the login (AUTH): the server answered 535 5.7.8; 0 of 1 emails were sent")
		if strings.Contains(r.err, blob[:8]) || strings.Contains(r.err, "no login for") {
			t.Errorf("%s: %s", mech, r.err)
		}
	}
}

func TestRecipientsNotLogged(t *testing.T) {
	f := (&fakeSMTP{refuse: map[string]string{"ann@example.com": "550 5.1.1 <Ann@Example.com>: unknown, not joann@example.com or bob@example.com"}}).start(t)
	r := runEmail(t, options{}, conf(f, obj{"to": []string{"bob@example.com", "ann@example.com"}}), strings.NewReader("1\n"))
	wantFail(t, r, `recipient to[1], so this email went to nobody: the server answered 550 "5.1.1 <***>: unknown, not jo*** or ***"`)
	if strings.Contains(strings.ToLower(r.err), "@example.com") {
		t.Errorf("log %s", r.err)
	}
	// Answers that are not SMTP go another way to the log.
	for _, answer := range []string{"no mailbox Ann@Example.com here", "5x0 ann@example.com", "ann@example.com"} {
		f := (&fakeSMTP{refuse: map[string]string{"ann@example.com": answer}}).start(t)
		r := runEmail(t, options{}, conf(f, nil), strings.NewReader("1\n"))
		wantFail(t, r, "recipient to[0]", "is not SMTP", "***")
		if strings.Contains(strings.ToLower(r.err), "example.com") {
			t.Errorf("%q: log %s", answer, r.err)
		}
	}
}

func TestBlankLines(t *testing.T) {
	const in = "\n{\"n\":1}\n \t\r\n{\"n\":2}\n\n  "
	for _, mode := range []string{modeEach, modeSummary} {
		f := (&fakeSMTP{}).start(t)
		c := obj{"mode": mode, "text": "{{n}}"}
		want := []string{"1\r\n", "2\r\n"}
		if mode == modeSummary {
			c = obj{"mode": mode, "text": "{{count}} {{first.n}} {{last.n}}", "attachRows": obj{"format": "csv"}}
			want = []string{"2 1 2\r\n"}
		}
		r := runEmail(t, options{workID: "w"}, conf(f, c), strings.NewReader(in))
		if r.code != 0 || r.out != "{\"n\":1}\n{\"n\":2}\n" {
			t.Fatalf("%s: %+v", mode, r)
		}
		var got []string
		for _, e := range f.emails() {
			_, parts := parse(t, e)
			for _, p := range parts {
				if p.mediaType == "text/plain" {
					got = append(got, p.body)
				}
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %q", mode, got)
		}
		if r := runEmail(t, options{}, conf(f, obj{"mode": mode}), strings.NewReader("\n \n")); r.code != 0 || len(f.emails()) != len(want) {
			t.Errorf("%s, blank lines only: %+v, %d emails", mode, r, len(f.emails()))
		}
	}
	// The line of an error is that of the input.
	r := runEmail(t, options{}, conf(&fakeSMTP{addr: "127.0.0.1:1"}, obj{"text": "{{n}}"}), strings.NewReader("\n\n{}\n"))
	wantFail(t, r, "line 3: text: {{n}}")
}

func TestCSVCells(t *testing.T) {
	for _, c := range []struct {
		in, escaped, plain string
	}{
		{`{"a":null}` + "\n" + `{"a":""}` + "\n{}\n" + `{"a":1}` + "\n", "\"a\"\n\"\"\n\"\"\n\"\"\n1\n", "a\n\"\"\n\"\"\n\"\"\n1\n"},
		{`{"":"x"}` + "\n", "\"\"\n\"x\"\n", "\"\"\nx\n"},
		{`{"=a":"=1+1","b":-5,"c":"-5","d":true,"e":null,"f":[-1,-5],"g":"a=1 \"q\""}` + "\n",
			`"'=a","b","c","d","e","f","g"` + "\n" + `"'=1+1",-5,"'-5",true,,"[-1,-5]","a=1 ""q"""` + "\n",
			"=a,b,c,d,e,f,g\n=1+1,-5,-5,true,,\"[-1,-5]\",\"a=1 \"\"q\"\"\"\n"},
	} {
		for escape, want := range map[bool]string{true: c.escaped, false: c.plain} {
			got, _, err := attachment(&attachRows{Format: formatCSV, EscapeFormulas: &escape}, []byte(c.in))
			if err != nil || string(got) != want {
				t.Errorf("%s, %v: %q, %v, want %q", c.in, escape, got, err, want)
			}
			if recs, err := csv.NewReader(strings.NewReader(string(got))).ReadAll(); err != nil || len(recs) != 1+strings.Count(c.in, "\n") {
				t.Errorf("%s: %d records, %v", c.in, len(recs), err)
			}
		}
		if got, _, _ := attachment(&attachRows{Format: formatCSV}, []byte(c.in)); string(got) != c.escaped {
			t.Errorf("by default %q", got)
		}
	}
}

// No cell begins with a formula, whichever character a program splits the
// file at, and a CSV reader gets the values back.
func TestCSVFormulas(t *testing.T) {
	for in, want := range map[string]string{
		"=1+1": "'=1+1", "+1": "'+1", "-1": "'-1", "@x": "'@x", "＝1+1": "'＝1+1", "＋1": "'＋1", "－1": "'－1", "＠x": "'＠x",
		"\tx": "'\tx", "\rx": "'\rx", "\nx": "'\nx", "\t=1": "'\t'=1",
		"x;=1+1": "x;'=1+1", "x\t=1+1": "x\t'=1+1", "x,-1;＝2": "x,'-1;'＝2", "x\r@a": "x\r'@a", "x\n+1": "x\n'+1", `x;"=1+1"`: `x;'"=1+1"`,
		"a=1; b - c": "a=1; b - c", "it's \"quoted\"": "it's \"quoted\"", "": "", ";": ";", "Zoë": "Zoë",
	} {
		// As a value, as a column's name, and inside an object.
		b, err := json.Marshal([]any{in, in, in, 1})
		must(t, err)
		var v []json.RawMessage
		must(t, json.Unmarshal(b, &v))
		row := fmt.Sprintf(`{"n":%s,"text":%s,"object":{"a":%s,"b":[1,-5]},%s:2}`, v[3], v[0], v[1], v[2]) + "\n"
		got, _, err := attachment(&attachRows{Format: formatCSV}, []byte(row))
		must(t, err)
		recs, err := csv.NewReader(bytes.NewReader(got)).ReadAll()
		if err != nil || len(recs) != 2 || len(recs[1]) != 4 {
			t.Fatalf("%q: %q, %v", in, got, err)
		}
		if recs[1][1] != want || recs[0][3] != want {
			t.Errorf("%q: %q and %q, want %q", in, recs[1][1], recs[0][3], want)
		}
		var o struct {
			A string
			B []int
		}
		if err := json.Unmarshal([]byte(recs[1][2]), &o); err != nil || o.A != in || !reflect.DeepEqual(o.B, []int{1, -5}) {
			t.Errorf("%q: the object %s, %v", in, recs[1][2], err)
		}
		for _, sep := range []string{";", "\t"} {
			for _, c := range strings.FieldsFunc(string(got), func(r rune) bool { return strings.ContainsRune(sep+"\r\n", r) }) {
				if startsFormula(strings.TrimLeft(c, `"`)) {
					t.Errorf("%q split at %q has the cell %q", in, sep, c)
				}
			}
		}
	}
}

// An email that was begun when the node is told to stop gets a bounded time.
func TestStopWhileStalled(t *testing.T) {
	for name, f := range map[string]*fakeSMTP{"content": {silentAfter: "content"}, "RCPT": {silentAfter: "RCPT"}} {
		f.start(t)
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(200*time.Millisecond, cancel)
		start := time.Now()
		r := runCtx(t, ctx, options{stopWait: 300 * time.Millisecond}, conf(f, nil), strings.NewReader("1\n2\n"))
		if d := time.Since(start); d < 400*time.Millisecond || d > 5*time.Second {
			t.Errorf("%s: it took %v", name, d)
		}
		if r.code != 0 || !strings.Contains(r.err, "told to stop") || !strings.Contains(r.err, "0 of 2 emails") || strings.Contains(r.err, "may have been sent") != (name == "content") {
			t.Errorf("%s: %+v", name, r)
		}
		cancel()
	}
	if stopWait+quitTimeout >= 30*time.Second {
		t.Error("a pod has 30 s to end")
	}
}

func TestReconnectSaysWhy(t *testing.T) {
	for want, f := range map[string]*fakeSMTP{
		"the server closed the connection":                                {perConn: 1, closeAfter: true},
		"the server did not answer in time: 1000 ms (timeoutMs) are over": {perConn: 1, hangAfter: true},
	} {
		f.start(t)
		r := runEmail(t, options{}, conf(f, obj{"timeoutMs": 1000}), strings.NewReader("1\n2\n"))
		if r.code != 0 || len(f.emails()) != 2 || r.err != fmt.Sprintf("email: the connection cannot be used after 1 emails: %s: connecting again\nemail: sent 2 emails, one for each row\n", want) {
			t.Errorf("%+v, %d emails", r, len(f.emails()))
		}
	}
}
