package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net"
	"net/mail"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/rilltest"
)

const (
	user = "mail-SENTINEL-user"
	pass = "pa ss/SENTINEL+word"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type obj = map[string]any

// conf is a config for the server f in plain text, with more over it; a nil
// value takes a field away.
func conf(f *fakeSMTP, more obj) string {
	host, port, _ := net.SplitHostPort(f.addr)
	p, _ := strconv.Atoi(port)
	c := obj{"host": host, "port": p, "security": "none", "from": "Shop <shop@example.com>", "to": []string{"ann@example.com"},
		"subject": "Hello", "text": "Hi"}
	for k, v := range more {
		if c[k] = v; v == nil {
			delete(c, k)
		}
	}
	b, _ := json.Marshal(c)
	return string(b)
}

// creds makes a credentials directory where the credential "mail" has keys,
// and hosts when it has a password.
func creds(t *testing.T, keys map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	must(t, os.MkdirAll(filepath.Join(dir, "mail"), 0o755))
	if _, ok := keys["hosts"]; !ok && keys["password"] != "" {
		must(t, os.WriteFile(filepath.Join(dir, "mail", "hosts"), []byte("127.0.0.1"), 0o600))
	}
	for k, v := range keys {
		must(t, os.WriteFile(filepath.Join(dir, "mail", k), []byte(v), 0o600))
	}
	return dir
}

type result struct {
	code     int
	out, err string
}

func runEmail(t *testing.T, o options, config string, stdin io.Reader) result {
	t.Helper()
	return runCtx(t, t.Context(), o, config, stdin)
}

func runCtx(t *testing.T, ctx context.Context, o options, config string, stdin io.Reader) result {
	t.Helper()
	o.configPath = rilltest.Config(t, config)
	if o.credentialsDir == "" {
		o.credentialsDir = t.TempDir()
	}
	var out, errb rilltest.Buffer
	code := run(ctx, o, stdin, &out, &errb)
	r := result{code, out.String(), errb.String()}
	for _, s := range []string{user, pass, "SENTINEL", base64.StdEncoding.EncodeToString([]byte(pass)),
		base64.StdEncoding.EncodeToString([]byte("\x00" + user + "\x00" + pass)), "BEGIN CERT"} {
		if strings.Contains(r.err, s) {
			t.Errorf("the log has the secret %q: %s", s, r.err)
		}
	}
	return r
}

func wantFail(t *testing.T, r result, parts ...string) {
	t.Helper()
	if r.code != 1 || strings.Count(r.err, "\n") != 1 {
		t.Errorf("exit %d, log %q, want 1 and one line", r.code, r.err)
	}
	for _, p := range parts {
		if !strings.Contains(r.err, p) {
			t.Errorf("the log %q does not mention %q", r.err, p)
		}
	}
}

// part is a leaf of an email's MIME tree, decoded.
type part struct{ mediaType, filename, body string }

func parse(t *testing.T, r received) (*mail.Message, []part) {
	t.Helper()
	m, err := mail.ReadMessage(strings.NewReader(r.data))
	must(t, err)
	var parts []part
	var walk func(ct, enc, disp string, body io.Reader)
	walk = func(ct, enc, disp string, body io.Reader) {
		mt, params, err := mime.ParseMediaType(ct)
		must(t, err)
		if strings.HasPrefix(mt, "multipart/") {
			parts = append(parts, part{mediaType: mt})
			mr := multipart.NewReader(body, params["boundary"])
			for {
				p, err := mr.NextRawPart()
				if err == io.EOF {
					return
				}
				must(t, err)
				walk(p.Header.Get("Content-Type"), p.Header.Get("Content-Transfer-Encoding"), p.Header.Get("Content-Disposition"), p)
			}
		}
		switch enc {
		case "quoted-printable":
			body = quotedprintable.NewReader(body)
		case "base64":
			body = base64.NewDecoder(base64.StdEncoding, body)
		default:
			t.Errorf("transfer encoding %q", enc)
		}
		b, err := io.ReadAll(body)
		must(t, err)
		_, dp, _ := mime.ParseMediaType(disp)
		parts = append(parts, part{mt, dp["filename"], string(b)})
	}
	walk(m.Header.Get("Content-Type"), m.Header.Get("Content-Transfer-Encoding"), "", m.Body)
	return m, parts
}

func subject(t *testing.T, m *mail.Message) string {
	t.Helper()
	s, err := new(mime.WordDecoder).DecodeHeader(m.Header.Get("Subject"))
	must(t, err)
	return s
}

func TestEach(t *testing.T) {
	f := (&fakeSMTP{}).start(t)
	in := `{"n":1,"name":"Lee, Ann","mail":"ann@example.com","t":"<b>&"}` + "\n" + `{"n":2,"name":"Zoë \"Z\" <x@evil.example>","mail":"zoe@example.com","t":null}`
	r := runEmail(t, options{workID: "uid_node"}, conf(f, obj{
		"to": []string{"{{name}} <{{mail}}>"}, "cc": []string{"Boss <boss@example.com>"}, "bcc": []string{"log@example.com", "boss@example.com"},
		"replyTo": "{{mail}}", "subject": "Order {{n}} – привіт", "text": "t={{t}}", "html": "<p>{{t}}</p>"}), strings.NewReader(in))
	if r.code != 0 || r.out != in+"\n" || r.err != "email: sent 2 emails, one for each row\n" {
		t.Fatalf("%+v", r)
	}
	got := f.emails()
	if len(got) != 2 || f.connections() != 1 {
		t.Fatalf("%d emails, %d connections", len(got), f.connections())
	}
	for i, want := range []struct {
		name, addr, text, html string
	}{{"Lee, Ann", "ann@example.com", "t=<b>&\r\n", "<p>&lt;b&gt;&amp;</p>\r\n"}, {`Zoë "Z" <x@evil.example>`, "zoe@example.com", "t=\r\n", "<p></p>\r\n"}} {
		g := got[i]
		if !strings.HasPrefix(g.from, "FROM:<shop@example.com>") || !reflect.DeepEqual(g.to, []string{want.addr, "boss@example.com", "log@example.com"}) {
			t.Errorf("envelope %q %q", g.from, g.to)
		}
		m, parts := parse(t, g)
		to, err := m.Header.AddressList("To")
		must(t, err)
		if len(to) != 1 || *to[0] != (mail.Address{Name: want.name, Address: want.addr}) {
			t.Errorf("To %+v", to[0])
		}
		if s := subject(t, m); s != fmt.Sprintf("Order %d – привіт", i+1) {
			t.Errorf("subject %q", s)
		}
		if id := m.Header.Get("Message-ID"); id != fmt.Sprintf("<runnel.uid_node.%d@example.com>", i+1) {
			t.Errorf("Message-ID %q", id)
		}
		if m.Header.Get("Bcc") != "" || strings.Contains(g.data, "log@example.com") {
			t.Error("the email tells its bcc")
		}
		if m.Header.Get("Reply-To") != want.addr || m.Header.Get("Cc") != `"Boss" <boss@example.com>` || m.Header.Get("From") != `"Shop" <shop@example.com>` {
			t.Errorf("headers %v", m.Header)
		}
		if _, err := m.Header.Date(); err != nil {
			t.Error(err)
		}
		if !reflect.DeepEqual(parts, []part{{mediaType: "multipart/alternative"}, {"text/plain", "", want.text}, {"text/html", "", want.html}}) {
			t.Errorf("parts %q", parts)
		}
	}
	if !strings.Contains(f.commands(), "EHLO [127.0.0.1]") || !strings.Contains(f.commands(), "QUIT") {
		t.Errorf("commands %s", f.commands())
	}
}

// Rows need not be JSON when no template reads them, and the Message-IDs
// are random without a work ID that can be part of one.
func TestEachFixed(t *testing.T) {
	for _, id := range []string{"", "a b>"} {
		f := (&fakeSMTP{}).start(t)
		r := runEmail(t, options{workID: id}, conf(f, nil), strings.NewReader("a\nb\n"))
		got := f.emails()
		if r.code != 0 || len(got) != 2 || (id != "") != strings.Contains(r.err, "cannot be part of a Message-ID") {
			t.Fatalf("%+v, %d emails", r, len(got))
		}
		a, _ := parse(t, got[0])
		b, _ := parse(t, got[1])
		if x, y := a.Header.Get("Message-ID"), b.Header.Get("Message-ID"); x == y || !strings.HasPrefix(x, "<runnel.") {
			t.Errorf("Message-IDs %q %q", x, y)
		}
	}
	f := (&fakeSMTP{}).start(t)
	if r := runEmail(t, options{}, conf(f, nil), strings.NewReader("")); r.code != 0 || f.connections() != 0 {
		t.Errorf("no rows: %+v, %d connections", r, f.connections())
	}
}

func TestSummary(t *testing.T) {
	f := (&fakeSMTP{}).start(t)
	in := `{"id":1,"a":"x"}` + "\n" + `{"id":2,"b":[1, 2],"a":"é,\"q\""}` + "\n"
	c := obj{"mode": "summary", "to": nil, "bcc": []string{"a@example.com"}, "subject": "{{count}} rows",
		"text": "{{first.id}} {{last.id}} {{rows.1.a}} {{rows}}", "html": "<b>{{count}}</b>",
		"attachRows": obj{"filename": "звіт {{count}}.csv", "format": "csv"}}
	r := runEmail(t, options{workID: "uid_node"}, conf(f, c), strings.NewReader(in))
	got := f.emails()
	if r.code != 0 || r.out != in || len(got) != 1 {
		t.Fatalf("%+v, %d emails", r, len(got))
	}
	m, parts := parse(t, got[0])
	if subject(t, m) != "2 rows" || m.Header.Get("Message-ID") != "<runnel.uid_node.summary@example.com>" || m.Header.Get("To") != "undisclosed-recipients:;" {
		t.Errorf("headers %v", m.Header)
	}
	want := []part{{mediaType: "multipart/mixed"}, {mediaType: "multipart/alternative"},
		{"text/plain", "", `1 2 é,"q" [{"a":"x","id":1},{"a":"é,\"q\"","b":[1,2],"id":2}]` + "\r\n"}, {"text/html", "", "<b>2</b>\r\n"},
		{"text/csv", "звіт 2.csv", "\"id\",\"a\",\"b\"\n1,\"x\",\n2,\"é,\"\"q\"\"\",\"[1,2]\"\n"}}
	if !reflect.DeepEqual(parts, want) {
		t.Errorf("parts\n%q\nwant\n%q", parts, want)
	}

	// The rows as they came, not JSON even, with one body.
	f = (&fakeSMTP{}).start(t)
	in = strings.Repeat("not JSON\n", 1000)
	r = runEmail(t, options{}, conf(f, obj{"mode": "summary", "attachRows": obj{}}), strings.NewReader(in))
	if r.code != 0 {
		t.Fatalf("%+v", r)
	}
	if _, parts := parse(t, f.emails()[0]); !reflect.DeepEqual(parts, []part{{mediaType: "multipart/mixed"}, {"text/plain", "", "Hi\r\n"}, {"application/x-ndjson", "rows.ndjson", in}}) {
		t.Errorf("parts %.200q", parts)
	}
}

func TestSummaryRowsBounded(t *testing.T) {
	f := (&fakeSMTP{}).start(t)
	var in strings.Builder
	for i := range 150 {
		fmt.Fprintf(&in, "{\"n\":%d}\n", i)
	}
	r := runEmail(t, options{}, conf(f, obj{"mode": "summary", "text": "{{count}} {{rows}}"}), strings.NewReader(in.String()))
	if r.code != 0 {
		t.Fatalf("%+v", r)
	}
	_, parts := parse(t, f.emails()[0])
	if b := parts[0].body; !strings.HasPrefix(b, `150 [{"n":0},`) || !strings.HasSuffix(b, `{"n":99}]`+"\r\n") {
		t.Errorf("body %s", b)
	}
	r = runEmail(t, options{}, conf(f, obj{"mode": "summary", "text": "{{rows.7.n}}"}), strings.NewReader("{\"n\":1}\n"))
	wantFail(t, r, "{{rows.7.n}}", "no email was sent")
	big := `{"a":"` + strings.Repeat("x", maxRow-10) + "\"}\n"
	r = runEmail(t, options{}, conf(f, obj{"mode": "summary", "text": "{{rows}}"}), strings.NewReader(strings.Repeat(big, 3)))
	wantFail(t, r, "{{rows}}: the first 2 rows are more than 1 MiB")
	if len(f.emails()) != 1 {
		t.Errorf("%d emails", len(f.emails()))
	}
}

func TestSummaryEmpty(t *testing.T) {
	f := (&fakeSMTP{}).start(t)
	if r := runEmail(t, options{}, conf(f, obj{"mode": "summary"}), strings.NewReader("")); r.code != 0 || f.connections() != 0 {
		t.Errorf("%+v, %d connections", r, f.connections())
	}
	r := runEmail(t, options{}, conf(f, obj{"mode": "summary", "sendWhenEmpty": true, "text": "{{count}} {{rows}}", "attachRows": obj{"format": "csv"}}), strings.NewReader(""))
	if r.code != 0 || len(f.emails()) != 1 {
		t.Fatalf("%+v", r)
	}
	if _, parts := parse(t, f.emails()[0]); parts[1].body != "0 []\r\n" || parts[2] != (part{"text/csv", "rows.csv", ""}) {
		t.Errorf("parts %q", parts)
	}
}

func TestAttachmentCap(t *testing.T) {
	f := (&fakeSMTP{}).start(t)
	row := `{"a":"` + strings.Repeat("x", 1<<20) + "\"}\n"
	r := runEmail(t, options{}, conf(f, obj{"mode": "summary", "attachRows": obj{}}), strings.NewReader(strings.Repeat(row, 10)))
	wantFail(t, r, "attachRows: the rows are more than 10 MiB", "no email was sent")
	r = runEmail(t, options{}, conf(f, obj{"mode": "summary", "attachRows": obj{}}), strings.NewReader(strings.Repeat(row, 9)))
	if r.code != 0 || len(f.emails()) != 1 {
		t.Errorf("9 MiB: %+v", r.err)
	}
	// Few bytes of rows that make a large table.
	var wide strings.Builder
	for i := range 5000 {
		fmt.Fprintf(&wide, "{\"c%d\":1}\n", i)
	}
	r = runEmail(t, options{}, conf(f, obj{"mode": "summary", "attachRows": obj{"format": "csv"}}), strings.NewReader(wide.String()))
	wantFail(t, r, "attachRows: the rows are more than 10 MiB")
	for i := range 6000 {
		fmt.Fprintf(&wide, "{\"d%d\":1}\n", i)
	}
	r = runEmail(t, options{}, conf(f, obj{"mode": "summary", "attachRows": obj{"format": "csv"}}), strings.NewReader(wide.String()))
	wantFail(t, r, "more than 10000 different fields")
	r = runEmail(t, options{}, conf(f, obj{"mode": "summary", "attachRows": obj{"format": "csv"}}), strings.NewReader("{}\n[1]\n"))
	wantFail(t, r, "row 2", "not a JSON object", "no email was sent")
	if len(f.emails()) != 1 {
		t.Errorf("%d emails", len(f.emails()))
	}
}

// Too many rows, or one that makes no email, send nothing at all.
func TestEachChecksFirst(t *testing.T) {
	f := (&fakeSMTP{}).start(t)
	r := runEmail(t, options{}, conf(f, obj{"maxMessages": 2}), strings.NewReader("1\n2\n3\n"))
	wantFail(t, r, "more than 2 rows (maxMessages)", "no email was sent")
	r = runEmail(t, options{}, conf(f, nil), strings.NewReader(strings.Repeat("1\n", 101)))
	wantFail(t, r, "more than 100 rows (maxMessages)")
	r = runEmail(t, options{}, conf(f, obj{"text": "{{a}}"}), strings.NewReader("{\"a\":1}\n{\"b\":1}\n"))
	wantFail(t, r, "line 2: text: {{a}}: the row has no such field", "no email was sent")
	r = runEmail(t, options{}, conf(f, obj{"text": "{{a}}"}), strings.NewReader("{\"a\":1}\nx\n"))
	wantFail(t, r, "line 2: not JSON")
	r = runEmail(t, options{}, conf(f, nil), strings.NewReader(strings.Repeat(strings.Repeat("x", 1<<20)+"\n", 32)))
	wantFail(t, r, "the rows are more than 32 MiB")
	r = runEmail(t, options{}, conf(f, obj{"text": "{{a}}{{a}}{{a}}"}), strings.NewReader(`{"a":"`+strings.Repeat("x", maxRow-10)+`"}`))
	wantFail(t, r, "line 1: text: it has more than 2 MiB", "no email was sent")
	r = runEmail(t, options{}, conf(f, nil), strings.NewReader("1\n"+strings.Repeat("x", maxRow+1)))
	wantFail(t, r, "line 2: the row is more than 1 MiB", "no email was sent")
	if f.connections() != 0 {
		t.Errorf("%d connections", f.connections())
	}
	if r := runEmail(t, options{}, conf(f, obj{"maxMessages": 2}), strings.NewReader("1\n2\n")); r.code != 0 || len(f.emails()) != 2 {
		t.Errorf("%+v", r)
	}
}

func TestHeaderInjection(t *testing.T) {
	f := (&fakeSMTP{}).start(t)
	for name, c := range map[string]struct {
		conf  obj
		value string
		want  string
	}{
		"subject LF":       {obj{"subject": "s {{v}}"}, "x\nBcc: evil@example.com", "subject: has a line break"},
		"subject CR":       {obj{"subject": "s {{v}}"}, "x\rBcc: evil@example.com", "subject: has a line break"},
		"subject NEL":      {obj{"subject": "s {{v}}"}, "x\u0085y", "subject: has a line break"},
		"address":          {obj{"to": []string{"{{v}}"}}, "a@example.com\r\nBcc: evil@example.com", "to[0]: has a line break"},
		"address parts":    {obj{"to": []string{"Ann <{{v}}>"}}, "a@example.com\r\n", "to[0]: has a line break"},
		"name":             {obj{"cc": []string{"{{v}} <a@example.com>"}}, "Ann\r\nBcc: evil@example.com", "cc[0]: has a line break"},
		"encoded name":     {obj{"bcc": []string{"{{v}}"}}, "=?utf-8?q?a=0D=0AX?= <a@example.com>", "bcc[0]: has a line break"},
		"reply to":         {obj{"replyTo": "{{v}}"}, "a@example.com\nX: y", "replyTo: has a line break"},
		"filename":         {obj{"mode": "summary", "attachRows": obj{"filename": "{{first.v}}"}}, "a\r\nX: y", "attachRows.filename: has a line break"},
		"filename path":    {obj{"mode": "summary", "attachRows": obj{"filename": "{{first.v}}"}}, "../a", "no / or"},
		"two addresses":    {obj{"to": []string{"{{v}}"}}, "a@example.com, evil@example.com", "to[0]: is not one email address"},
		"two in brackets":  {obj{"to": []string{"Ann <{{v}}>"}}, "a@example.com>, <evil@example.com", "to[0]: is not one"},
		"name in brackets": {obj{"to": []string{"Ann <{{v}}>"}}, "Bob <evil@example.com>", "to[0]: has a name inside"},
		"command":          {obj{"to": []string{"{{v}}"}}, `"a> NOTIFY=NEVER X=<b"@example.com`, "to[0]: is not an address this rill"},
		"not ASCII":        {obj{"to": []string{"{{v}}"}}, "a@exämple.com", "xn--"},
		"empty":            {obj{"to": []string{"{{v}}"}}, "", "to[0]: is empty"},
		"encoded word":     {obj{"to": []string{"{{v}}"}}, "=?utf-8?q?evil=40example.com?=@example.com", "to[0]: has =? in its address"},
		"long subject":     {obj{"subject": "{{v}}"}, strings.Repeat("x", 501), "subject: it has 501 characters"},
	} {
		t.Run(name, func(t *testing.T) {
			b, _ := json.Marshal(obj{"v": c.value})
			r := runEmail(t, options{}, conf(f, c.conf), bytes.NewReader(b))
			wantFail(t, r, c.want, "no email was sent")
			if strings.Contains(r.err, "evil") {
				t.Errorf("the log quotes the value: %s", r.err)
			}
		})
	}
	if f.connections() != 0 {
		t.Errorf("%d connections", f.connections())
	}
	// In a body the same text is only text.
	r := runEmail(t, options{}, conf(f, obj{"text": "{{v}}"}), strings.NewReader(`{"v":"a\r\n.\r\nMAIL FROM:<evil@example.com>\r\n"}`))
	got := f.emails()
	if r.code != 0 || len(got) != 1 {
		t.Fatalf("%+v", r)
	}
	if _, p := parse(t, got[0]); p[0].body != "a\r\n.\r\nMAIL FROM:<evil@example.com>\r\n\r\n" {
		t.Errorf("body %q", p[0].body)
	}
}

func TestDotStuffingAndLongLines(t *testing.T) {
	f := (&fakeSMTP{}).start(t)
	text := ".\n..two\n.hidden\n" + strings.Repeat("ü long ", 1000) + "\nend \t"
	r := runEmail(t, options{}, conf(f, obj{"text": text}), strings.NewReader("1\n"))
	got := f.emails()
	if r.code != 0 || len(got) != 1 {
		t.Fatalf("%+v", r)
	}
	if !strings.Contains(got[0].raw, "\r\n..\r\n...two\r\n..hidden\r\n") {
		t.Errorf("the dots are not doubled: %.600q", got[0].raw)
	}
	if _, p := parse(t, got[0]); p[0].body != strings.ReplaceAll(text, "\n", "\r\n")+"\r\n" {
		t.Errorf("body %.200q", p[0].body)
	}
	for _, l := range strings.Split(got[0].data, "\r\n") {
		if len(l) > 78 || !isASCII(l) {
			t.Errorf("line %q", l)
		}
	}
}

// Long and strange subjects and names come out as they went in, on lines of
// a good length.
func TestHeadersRoundTrip(t *testing.T) {
	for _, s := range []string{
		"a", strings.Repeat("word ", 60) + "end", "a  b" + strings.Repeat("   c", 40), strings.Repeat("щ", 300), "=?utf-8?q?hidden?=", `q"uo\te, <x>`,
		strings.Repeat("😀 x", 100), "x" + strings.Repeat("y", 480),
	} {
		e := &email{subject: s, text: new(string)}
		if len(s) <= maxName {
			e.to = []*mail.Address{{Name: s, Address: "a@example.com"}, {Address: "b@example.com"}}
		}
		b, err := e.encode(&mail.Address{Address: "f@example.com"}, "id", time.Now())
		must(t, err)
		m, err := mail.ReadMessage(bytes.NewReader(b))
		must(t, err)
		if got := subject(t, m); got != s {
			t.Errorf("subject %q, want %q", got, s)
		}
		if e.to != nil {
			l, err := m.Header.AddressList("To")
			if err != nil || len(l) != 2 || l[0].Name != s {
				t.Errorf("%q: %v %v", s, l, err)
			}
		}
		for _, l := range strings.Split(string(b), "\r\n") {
			if len(l) > 78 && !strings.Contains(s, "  ") && strings.Contains(strings.TrimPrefix(l, "Subject: "), " ") && !strings.HasPrefix(l, "To: ") {
				t.Errorf("a line of %d: %q", len(l), l)
			}
			if l != "" && strings.TrimSpace(l) == "" {
				t.Errorf("%q: a line of spaces", s)
			}
		}
	}
}

func TestSecurity(t *testing.T) {
	ca, cert := certificate(t, "127.0.0.1")
	otherCA, otherCert := certificate(t, "mail.example.com")
	login := map[string]string{"username": user + "\n", "password": pass + "\n", "ca": ca}
	with := func(k, v string) map[string]string {
		m := map[string]string{k: v}
		for k, v := range login {
			if _, ok := m[k]; !ok {
				m[k] = v
			}
		}
		return m
	}
	for name, c := range map[string]struct {
		f    *fakeSMTP
		conf obj
		keys map[string]string
		want []string // of the failure; nil: sent
	}{
		"starttls plain":        {&fakeSMTP{cert: cert, auth: "LOGIN PLAIN"}, obj{"security": nil}, login, nil},
		"starttls login":        {&fakeSMTP{cert: cert, auth: "CRAM-MD5 LOGIN"}, obj{"security": "starttls"}, login, nil},
		"tls":                   {&fakeSMTP{cert: cert, auth: "PLAIN", implicit: true}, obj{"security": "tls"}, login, nil},
		"tls, no login":         {&fakeSMTP{cert: cert, implicit: true}, obj{"security": "tls"}, map[string]string{"ca": ca}, nil},
		"plain text, allowed":   {&fakeSMTP{auth: "PLAIN"}, obj{"allowPlaintextAuth": true}, map[string]string{"username": user, "password": pass, "allowPlaintext": "true"}, nil},
		"plain text, login":     {&fakeSMTP{auth: "PLAIN"}, nil, map[string]string{"username": user, "password": pass, "allowPlaintext": "true"}, []string{"set allowPlaintextAuth: true"}},
		"no starttls":           {&fakeSMTP{cert: cert, noStartTLS: true, auth: "PLAIN"}, obj{"security": "starttls"}, login, []string{"does not offer STARTTLS"}},
		"no starttls, allow":    {&fakeSMTP{auth: "PLAIN"}, obj{"security": "starttls", "allowPlaintextAuth": true}, login, []string{"does not offer STARTTLS"}},
		"starttls, unknown ca":  {&fakeSMTP{cert: cert, auth: "PLAIN"}, obj{"security": "starttls"}, with("ca", otherCA), []string{"STARTTLS", "not from an authority", "key ca"}},
		"tls, unknown ca":       {&fakeSMTP{cert: cert, implicit: true}, obj{"security": "tls"}, with("ca", otherCA), []string{"TLS", "not from an authority"}},
		"tls, other name":       {&fakeSMTP{cert: otherCert, implicit: true}, obj{"security": "tls"}, with("ca", otherCA), []string{"not for the config's host"}},
		"tls on a plain port":   {&fakeSMTP{}, obj{"security": "tls"}, login, []string{"does not speak TLS"}},
		"wrong password":        {&fakeSMTP{cert: cert, auth: "PLAIN", pass: "x"}, obj{"security": "starttls"}, login, []string{"(AUTH): the server answered 535 5.7.8;"}},
		"wrong password, LOGIN": {&fakeSMTP{cert: cert, auth: "LOGIN", pass: "x"}, obj{"security": "starttls"}, login, []string{"(AUTH): the server answered 535 5.7.8;"}},
		"no login offered":      {&fakeSMTP{cert: cert}, obj{"security": "starttls"}, login, []string{"offers no login"}},
		"no known login":        {&fakeSMTP{cert: cert, auth: "XOAUTH2"}, obj{"security": "starttls"}, login, []string{"neither PLAIN nor LOGIN"}},
		"username only":         {&fakeSMTP{}, nil, map[string]string{"username": user}, []string{"only one of the keys"}},
		"two lines":             {&fakeSMTP{}, obj{"security": "starttls"}, with("password", pass+"\nx"), []string{"mail/password is empty or holds more than one line"}},
		"bad ca":                {&fakeSMTP{}, obj{"security": "starttls"}, with("ca", "-----BEGIN CERTIFICATE-----\nSENTINEL"), []string{"mail/ca is not one or more"}},
		"no keys":               {&fakeSMTP{}, nil, nil, []string{"has none of the keys"}},
	} {
		t.Run(name, func(t *testing.T) {
			f := c.f
			f.user = user
			if f.pass == "" {
				f.pass = pass
			}
			f.start(t)
			conf := conf(f, merge(obj{"credential": "mail"}, c.conf))
			r := runEmail(t, options{credentialsDir: creds(t, c.keys)}, conf, strings.NewReader("1\n"))
			got := f.emails()
			if c.want != nil {
				wantFail(t, r, c.want...)
				if len(got) != 0 {
					t.Errorf("%d emails", len(got))
				}
				if !strings.HasPrefix(name, "wrong password") && strings.Contains(f.commands(), "AUTH") {
					t.Errorf("the login was sent: %s", f.commands())
				}
				return
			}
			if r.code != 0 || r.err != "email: sent 1 email, for the one row\n" || len(got) != 1 {
				t.Fatalf("%+v, %d emails", r, len(got))
			}
			if got[0].tls != (f.cert != nil) || (f.auth != "") != (got[0].user == user) {
				t.Errorf("tls %v, user %q", got[0].tls, got[0].user)
			}
		})
	}
}

func merge(a, b obj) obj {
	for k, v := range b {
		a[k] = v
	}
	return a
}

func TestHosts(t *testing.T) {
	f := (&fakeSMTP{auth: "PLAIN", user: user, pass: pass}).start(t)
	_, port, _ := net.SplitHostPort(f.addr)
	for hosts, want := range map[string]string{
		"127.0.0.1":                           "",
		"smtp.example.com, 127.0.0.1:" + port: "",
		"smtp.example.com\n127.0.0.1\n":       "",
		"127.0.0.1:1":                         "is not one of those the credential mail is for",
		"smtp.example.com":                    "is not one of those the credential mail is for",
		"127.0.0.10":                          "is not one of those the credential mail is for",
		" ,\n":                                "mail/hosts is empty",
		"127.0.0.1:x":                         "mail/hosts is not a list",
		"smtp://127.0.0.1":                    "mail/hosts is not a list",
	} {
		before := f.connections()
		dir := creds(t, map[string]string{"username": user, "password": pass, "hosts": hosts, "allowPlaintext": "true"})
		r := runEmail(t, options{credentialsDir: dir}, conf(f, obj{"credential": "mail", "allowPlaintextAuth": true}), strings.NewReader("1\n"))
		if want == "" {
			if r.code != 0 {
				t.Errorf("%q: %+v", hosts, r)
			}
			continue
		}
		wantFail(t, r, want)
		if f.connections() != before {
			t.Errorf("%q: a connection was made", hosts)
		}
	}
	// Names are compared without case, IPv6 addresses by what they are.
	for _, c := range [][2]string{{"SMTP.Example.com", "smtp.example.COM:587"}, {"smtp.example.com.", "smtp.example.com"}, {"::1", "[0:0::1]:587"}, {"::1", "::1"}} {
		if _, err := (&config{Host: c[0], Port: 587, Credential: "m"}).checkHosts(c[1]); err != nil {
			t.Errorf("%v: %v", c, err)
		}
	}
}

// Every step ends in bounded time.
func TestTimeouts(t *testing.T) {
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	closed.Close()
	ca, cert := certificate(t, "127.0.0.1")
	big := `"` + strings.Repeat("x", 9<<20) + "\"\n" // more than the sockets hold
	short := obj{"connectTimeoutMs": 1000, "timeoutMs": 1000}
	for name, c := range map[string]struct {
		f    *fakeSMTP
		conf obj
		in   string
		want []string
	}{
		"silent":            {&fakeSMTP{silentAfter: "connect"}, nil, "1\n", []string{"greeting", "1000 ms (connectTimeoutMs)", "0 of 1"}},
		"silent, tls":       {&fakeSMTP{silentAfter: "connect"}, obj{"security": "tls"}, "1\n", []string{"TLS", "connectTimeoutMs"}},
		"silent at EHLO":    {&fakeSMTP{silentAfter: "EHLO"}, nil, "1\n", []string{"EHLO", "connectTimeoutMs"}},
		"silent, STARTTLS":  {&fakeSMTP{silentAfter: "STARTTLS", cert: cert}, obj{"security": "starttls"}, "1\n", []string{"STARTTLS", "connectTimeoutMs"}},
		"silent at MAIL":    {&fakeSMTP{silentAfter: "MAIL"}, nil, "1\n", []string{"the sender", "1000 ms (timeoutMs)"}},
		"silent at RCPT":    {&fakeSMTP{silentAfter: "RCPT"}, nil, "1\n", []string{"to[0]", "1000 ms (timeoutMs)"}},
		"silent at DATA":    {&fakeSMTP{silentAfter: "DATA"}, nil, "1\n", []string{"DATA", "1000 ms (timeoutMs)"}},
		"stalls in content": {&fakeSMTP{stallData: true}, obj{"mode": "summary", "attachRows": obj{}}, big, []string{"sending the email's content", "1000 ms (timeoutMs) are over; no email was sent"}},
		"no last answer":    {&fakeSMTP{silentAfter: "content"}, nil, "1\n", []string{"1000 ms (timeoutMs)", "this email may have been sent", "0 of 1 emails were sent before it"}},
		"endless greeting":  {&fakeSMTP{endless: true}, obj{"connectTimeoutMs": 20000}, "1\n", []string{"do not end"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := c.f.start(t)
			start := time.Now()
			r := runEmail(t, options{credentialsDir: creds(t, map[string]string{"ca": ca})}, conf(f, merge(merge(obj{}, short), c.conf)), strings.NewReader(c.in))
			wantFail(t, r, c.want...)
			// Every case must end well before the 20 s the endless greeting
			// is given to connect: it ends by its size, not by that time. A
			// shared CI machine has taken 12 s for it.
			if d := time.Since(start); d > 18*time.Second {
				t.Errorf("it took %v", d)
			}
			if len(f.emails()) != 0 {
				t.Error("an email was accepted")
			}
		})
	}
	r := runEmail(t, options{}, conf(&fakeSMTP{addr: closed.Addr().String()}, short), strings.NewReader("1\n"))
	wantFail(t, r, "line 1: connecting to "+closed.Addr().String(), "refused", "0 of 1 emails were sent")
}

func TestRefusals(t *testing.T) {
	rows := "{\"to\":\"a@example.com\"}\n{\"to\":\"b@example.com\"}\n{\"to\":\"c@example.com\"}\n"
	f := (&fakeSMTP{refuse: map[string]string{"b@example.com": "550 5.1.1 no such user"}}).start(t)
	r := runEmail(t, options{}, conf(f, obj{"to": []string{"ok@example.com", "{{to}}"}}), strings.NewReader(rows))
	wantFail(t, r, `line 2: recipient to[1], so this email went to nobody: the server answered 550 "5.1.1 no such user"; 1 of 3 emails were sent before it`)
	if len(f.emails()) != 1 || strings.Count(r.out, "\n") != 1 || strings.Contains(r.err, "ok@example.com") {
		t.Errorf("%d emails, %+v", len(f.emails()), r)
	}

	f = (&fakeSMTP{dataAnswer: func(n int) string {
		if n == 3 {
			return "554 looks like spam " + strings.Repeat("x", 400)
		}
		return ""
	}}).start(t)
	r = runEmail(t, options{}, conf(f, nil), strings.NewReader(rows))
	wantFail(t, r, `line 3: the server refused the email: the server answered 554 "looks like spam`, "2 of 3 emails were sent before it")
	if len(r.err) > 600 || strings.Contains(r.err, "may have been") {
		t.Errorf("log %s", r.err)
	}

	f = (&fakeSMTP{size: "500"}).start(t)
	r = runEmail(t, options{}, conf(f, obj{"text": strings.Repeat("x", 600)}), strings.NewReader("1\n"))
	wantFail(t, r, "the server takes at most 500")
	if strings.Contains(f.commands(), "MAIL") {
		t.Error("the email was begun")
	}
}

// A server that ends the connection between two emails is connected to
// again, and no email is sent twice.
func TestReconnects(t *testing.T) {
	f := (&fakeSMTP{perConn: 2}).start(t)
	r := runEmail(t, options{workID: "w"}, conf(f, nil), strings.NewReader("1\n2\n3\n4\n5\n"))
	got := f.emails()
	if r.code != 0 || len(got) != 5 || f.connections() != 3 || strings.Count(r.err, `after 2 emails: the server answered 421 "too many emails on this connection": connecting again`) != 2 {
		t.Fatalf("%+v, %d emails, %d connections", r, len(got), f.connections())
	}
	for i, g := range got {
		if m, _ := parse(t, g); m.Header.Get("Message-ID") != fmt.Sprintf("<runnel.w.%d@example.com>", i+1) {
			t.Errorf("Message-ID %q", m.Header.Get("Message-ID"))
		}
	}
}

func TestStop(t *testing.T) {
	// While an email is sent: that one is brought to its end.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f := (&fakeSMTP{onData: func(n int) {
		if n == 2 {
			cancel()
			time.Sleep(50 * time.Millisecond)
		}
	}}).start(t)
	r := runCtx(t, ctx, options{}, conf(f, nil), strings.NewReader("1\n2\n3\n"))
	if r.code != 0 || len(f.emails()) != 2 || !strings.Contains(r.err, "stopped: 2 of 3 emails were sent") || !strings.Contains(f.commands(), "QUIT") {
		t.Errorf("%+v, %d emails", r, len(f.emails()))
	}

	// While it waits for input, or for a silent server.
	for _, mode := range []string{modeEach, modeSummary} {
		for name, in := range map[string]func() io.Reader{
			"input": func() io.Reader {
				r, w := io.Pipe()
				t.Cleanup(func() { w.Close() })
				go io.WriteString(w, "1\n")
				return r
			},
			"server": func() io.Reader { return strings.NewReader("1\n") },
		} {
			f := (&fakeSMTP{silentAfter: "connect"}).start(t)
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			stopCtx, stop := context.WithCancel(t.Context())
			context.AfterFunc(ctx, stop)
			start := time.Now()
			r := runCtx(t, stopCtx, options{}, conf(f, obj{"mode": mode}), in())
			if r.code != 0 || time.Since(start) > 5*time.Second || (name == "input" && f.connections() != 0) {
				t.Errorf("%s, %s: %+v after %v", mode, name, r, time.Since(start))
			}
			cancel()
			stop()
		}
	}
}

type brokenWriter struct{}

func (brokenWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestOutputFails(t *testing.T) {
	f := (&fakeSMTP{}).start(t)
	var errb bytes.Buffer
	code := run(t.Context(), options{configPath: rilltest.Config(t, conf(f, nil))}, strings.NewReader("1\n2\n"), brokenWriter{}, &errb)
	if code != 1 || !strings.Contains(errb.String(), "1 of 2 emails were sent") || len(f.emails()) != 1 {
		t.Errorf("exit %d: %s", code, errb.String())
	}
}

func TestConfigRefused(t *testing.T) {
	f := (&fakeSMTP{}).start(t)
	for _, c := range []struct {
		conf obj
		want string
	}{
		{obj{"host": nil}, "host is required"},
		{obj{"host": "smtp://u:SENTINEL@h"}, "host is not a host name"},
		{obj{"host": "h:25"}, "host is not a host name"},
		{obj{"port": 70000}, "port is 70000"},
		{obj{"security": "ssl"}, `security "ssl"`},
		{obj{"credential": "../x"}, "is not a credential name"},
		{obj{"from": nil}, "from is required"},
		{obj{"from": "{{a}}"}, "not a template"},
		{obj{"from": "a@b, c@d"}, "from: is not one email address"},
		{obj{"to": nil}, "to is required"},
		{obj{"to": []string{"nobody"}}, "to[0]: is not one email address"},
		{obj{"to": make([]string, 0), "cc": strings.Split(strings.Repeat("a@b ", 100)+"a@b", " ")}, "have 101 addresses"},
		{obj{"subject": " "}, "subject is required"},
		{obj{"subject": "a\nb"}, "subject: has a line break"},
		{obj{"subject": "{{a"}, "subject"},
		{obj{"text": nil}, "text or html is required"},
		{obj{"mode": "all"}, `mode "all"`},
		{obj{"maxMessages": 0}, "maxMessages is 0"},
		{obj{"maxMessages": 10001}, "maxMessages is 10001"},
		{obj{"mode": "summary", "maxMessages": 5}, "maxMessages is for mode each"},
		{obj{"sendWhenEmpty": true}, "sendWhenEmpty is for mode summary"},
		{obj{"attachRows": obj{}}, "attachRows is for mode summary"},
		{obj{"mode": "summary", "attachRows": obj{"format": "xlsx"}}, `attachRows.format "xlsx"`},
		{obj{"mode": "summary", "attachRows": obj{"escapeFormulas": false}}, "escapeFormulas is for format csv"},
		{obj{"mode": "summary", "attachRows": obj{"filename": "a/b"}}, "attachRows.filename"},
		{obj{"mode": "summary", "text": "{{id}}"}, "{{last.id}}"},
		{obj{"mode": "summary", "text": "{{last.id}}", "sendWhenEmpty": true}, "sendWhenEmpty"},
		{obj{"timeoutMs": -1}, "timeoutMs is -1"},
		{obj{"connectTimeoutMs": 600001}, "connectTimeoutMs is 600001"},
		{obj{"password": "x"}, "password"},
	} {
		r := runEmail(t, options{}, conf(f, c.conf), strings.NewReader("1\n"))
		wantFail(t, r, c.want)
	}
	if f.connections() != 0 {
		t.Errorf("%d connections", f.connections())
	}
	for sec, port := range map[string]int{"": 587, "starttls": 587, "tls": 465, "none": 587} {
		m, err := newEmails(config{Host: "h", Security: sec, From: "a@b", To: []string{"a@b"}, Subject: "s", Text: "t"})
		if err != nil || m.cfg.Port != port {
			t.Errorf("security %q: %v", sec, err)
		}
	}
}

// The config alone cannot have the login sent in plain text: the credential
// must allow it too.
func TestPlaintextLoginNeedsTheCredential(t *testing.T) {
	for name, c := range map[string]struct {
		keys map[string]string
		sent bool
	}{
		"no key":    {nil, false},
		"yes":       {map[string]string{"allowPlaintext": "yes"}, false},
		"false":     {map[string]string{"allowPlaintext": "false"}, false},
		"empty":     {map[string]string{"allowPlaintext": ""}, false},
		"true":      {map[string]string{"allowPlaintext": "true"}, true},
		"true, end": {map[string]string{"allowPlaintext": "true\n"}, true},
	} {
		t.Run(name, func(t *testing.T) {
			f := (&fakeSMTP{auth: "PLAIN", user: user, pass: pass}).start(t)
			keys := map[string]string{"username": user, "password": pass}
			for k, v := range c.keys {
				keys[k] = v
			}
			r := runEmail(t, options{credentialsDir: creds(t, keys)}, conf(f, obj{"credential": "mail", "allowPlaintextAuth": true}), strings.NewReader("1\n"))
			got := f.emails()
			if c.sent {
				if r.code != 0 || len(got) != 1 || got[0].user != user {
					t.Errorf("%+v, %d emails", r, len(got))
				}
				return
			}
			wantFail(t, r, "the credential mail does not allow that", "nothing was sent", "the key allowPlaintext with the text true")
			if r.out != "" || len(got) != 0 || f.connections() != 0 {
				t.Errorf("output %q, %d emails, %d connections", r.out, len(got), f.connections())
			}
		})
	}
}

// The log says what was sent, also when that is nothing.
func TestLogSaysWhatWasSent(t *testing.T) {
	const none = "email: no rows came in, so no email was sent (sendWhenEmpty is off)\n"
	for name, c := range map[string]struct {
		conf   obj
		in     string
		want   string
		emails int
	}{
		"each":                 {nil, "1\n2\n3\n", "email: sent 3 emails, one for each row\n", 3},
		"each, no rows":        {nil, "", "email: no rows came in, so no email was sent\n", 0},
		"summary":              {obj{"mode": "summary"}, "1\n2\n3\n", "email: sent one email about 3 rows\n", 1},
		"summary, no rows":     {obj{"mode": "summary"}, "", none, 0},
		"summary, blank lines": {obj{"mode": "summary"}, "\n \n", none, 0},
		"summary, when empty":  {obj{"mode": "summary", "sendWhenEmpty": true}, "", "email: sent one email about 0 rows\n", 1},
	} {
		t.Run(name, func(t *testing.T) {
			f := (&fakeSMTP{}).start(t)
			r := runEmail(t, options{}, conf(f, c.conf), strings.NewReader(c.in))
			if r.code != 0 || r.err != c.want || len(f.emails()) != c.emails {
				t.Errorf("%+v, %d emails, want %d and the log %q", r, len(f.emails()), c.emails, c.want)
			}
		})
	}
}

// The environment, which the author of a Pipeline sets, cannot name an
// authority to trust. (macOS does not read these variables, so the test looks
// at them and not at a connection.)
func TestEnvironmentCannotChooseAuthorities(t *testing.T) {
	t.Setenv("SSL_CERT_FILE", "/x")
	t.Setenv("SSL_CERT_DIR", "/x")
	runEmail(t, options{}, `{}`, strings.NewReader(""))
	for _, name := range []string{"SSL_CERT_FILE", "SSL_CERT_DIR"} {
		if v, ok := os.LookupEnv(name); ok {
			t.Errorf("%s is still %q", name, v)
		}
	}
}
