package main

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/rilltest"
)

const pass = "pa ss/SENTINEL+word"

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type obj = map[string]any

// request is what the fake server got.
type request struct {
	query  url.Values
	header http.Header
	body   string
	uri    string
}

// fake stands in for ClickHouse's HTTP interface: answer, when set, answers.
type fake struct {
	*httptest.Server
	mu       sync.Mutex
	requests []request
	answer   func(w http.ResponseWriter, r request)
}

func unstarted(answer func(http.ResponseWriter, request)) (*fake, http.Handler) {
	f := &fake{answer: answer}
	return f, http.HandlerFunc(func(w http.ResponseWriter, hr *http.Request) {
		b, _ := io.ReadAll(hr.Body)
		r := request{hr.URL.Query(), hr.Header, string(b), hr.RequestURI}
		f.mu.Lock()
		f.requests = append(f.requests, r)
		f.mu.Unlock()
		if hr.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("X-ClickHouse-Query-Id", "id-1")
		if f.answer != nil {
			f.answer(w, r)
		}
	})
}

func newFake(t *testing.T, answer func(http.ResponseWriter, request)) *fake {
	t.Helper()
	f, h := unstarted(answer)
	f.Server = httptest.NewServer(h)
	t.Cleanup(f.Close)
	return f
}

func (f *fake) port() int { return f.Listener.Addr().(*net.TCPAddr).Port }
func (f *fake) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.requests)
}
func (f *fake) address() string { return f.Listener.Addr().String() }

// conf is a config for the fake server, without TLS and login; a nil value
// takes a field out.
func (f *fake) conf(mode string, more obj) string {
	c := obj{"mode": mode, "host": "127.0.0.1", "port": f.port(), "tls": "disable"}
	if mode == "query" {
		c["sql"] = "SELECT 1"
	} else {
		c["table"] = "t"
	}
	for k, v := range more {
		c[k] = v
		if v == nil {
			delete(c, k)
		}
	}
	b, _ := json.Marshal(c)
	return string(b)
}

func says(body string) func(http.ResponseWriter, request) {
	return func(w http.ResponseWriter, _ request) { _, _ = io.WriteString(w, body) }
}

// refuses answers as the server does to a statement that fails at once.
func refuses(status, code int, text string) func(http.ResponseWriter, request) {
	return func(w http.ResponseWriter, _ request) {
		w.Header().Set("X-ClickHouse-Exception-Code", fmt.Sprint(code))
		w.WriteHeader(status)
		fmt.Fprintf(w, "Code: %d. DB::Exception: %s (version 25.8.1.5101 (official build))\n", code, text)
	}
}

// creds makes a credentials directory where the credential "ch" has keys.
func creds(t *testing.T, keys map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	must(t, os.MkdirAll(filepath.Join(dir, "ch"), 0o755))
	for k, v := range keys {
		must(t, os.WriteFile(filepath.Join(dir, "ch", k), []byte(v), 0o600))
	}
	return dir
}

type result struct {
	code     int
	out, err string
}

func runCH(t *testing.T, credentials, config, stdin string) result {
	t.Helper()
	return runCtx(t, t.Context(), credentials, config, strings.NewReader(stdin))
}

// runCtx runs the rill. Its log may never have a word of the tests' secrets
// (SENTINEL) and values (PRIVATE).
func runCtx(t *testing.T, ctx context.Context, credentials, config string, stdin io.Reader) result {
	t.Helper()
	var out, errb rilltest.Buffer
	code := run(ctx, options{configPath: rilltest.Config(t, config), credentialsDir: credentials, retryWait: time.Millisecond}, stdin, &out, &errb)
	r := result{code, out.String(), errb.String()}
	for _, s := range []string{"SENTINEL", "PRIVATE", "BEGIN CERT", "param_"} {
		if strings.Contains(r.err, s) {
			t.Errorf("the log has %q: %s", s, r.err)
		}
	}
	return r
}

func want(t *testing.T, r result, code int, parts ...string) {
	t.Helper()
	if r.code != code {
		t.Errorf("exit %d, want %d: %s", r.code, code, r.err)
	}
	for _, p := range parts {
		if !strings.Contains(r.err, p) {
			t.Errorf("the log %q does not mention %q", r.err, p)
		}
	}
}

func TestQuery(t *testing.T) {
	rows := `{"id":"18446744073709551615","name":"привіт <1>"}` + "\n" + `{"id":"2","name":null}` + "\n"
	f := newFake(t, says(rows))
	r := runCH(t, "", f.conf("query", obj{
		"sql": "SELECT id, name FROM t WHERE x = {a:String} -- the end;\n ; ", "database": "shop", "user": "reader",
		"params":   obj{"a": "PRIVATE\t'\\\n", "n": json.Number("12345678901234567890"), "none": nil, "yes": true, "list": []any{"PRIVATE'\t", 1.5, nil, []any{"b"}}},
		"settings": obj{"output_format_json_quote_64bit_integers": true, "date_time_output_format": "iso"},
	}), "{}\n")
	want(t, r, 0, "read 2 rows")
	if r.out != rows {
		t.Errorf("output %q", r.out)
	}
	if len(f.requests) != 1 {
		t.Fatalf("%d requests", len(f.requests))
	}
	got := f.requests[0]
	if got.body != "SELECT id, name FROM t WHERE x = {a:String} -- the end;\n \nFORMAT JSONEachRow" {
		t.Errorf("statement %q", got.body)
	}
	for k, v := range map[string]string{
		"database": "shop", "param_a": `PRIVATE\t\'\\\n`, "param_n": "12345678901234567890", "param_none": `\N`, "param_yes": "true",
		"param_list": `['PRIVATE\'\t',1.5,NULL,['b']]`, writesException: "0",
		"output_format_json_quote_64bit_integers": "1", "date_time_output_format": "iso",
	} {
		if got.query.Get(k) != v {
			t.Errorf("%s is %q, want %q", k, got.query.Get(k), v)
		}
	}
	if got.header.Get("X-ClickHouse-User") != "reader" || got.header.Get("X-ClickHouse-Key") != "" {
		t.Errorf("headers %v", got.header)
	}
	f.answer = says("")
	if r := runCH(t, "", f.conf("query", nil), ""); r.code != 0 || r.out != "" {
		t.Errorf("no rows: %+v", r)
	}
}

func TestQueryWaitsForInput(t *testing.T) {
	f := newFake(t, says("{\"a\":1}\n"))
	in, out := io.Pipe()
	done := make(chan result)
	go func() { done <- runCtx(t, t.Context(), "", f.conf("query", nil), in) }()
	fmt.Fprintln(out, "{}")
	time.Sleep(20 * time.Millisecond)
	n := f.count()
	out.Close()
	if r := <-done; n != 0 || r.out != "{\"a\":1}\n" {
		t.Errorf("%d requests before the input ended; %+v", n, r)
	}
}

// The first rows are passed on while the server still makes the others.
func TestQueryStreams(t *testing.T) {
	row := `{"a":"` + strings.Repeat("x", 1000) + "\"}\n"
	more := make(chan bool)
	f := newFake(t, func(w http.ResponseWriter, _ request) {
		_, _ = io.WriteString(w, strings.Repeat(row, 200))
		w.(http.Flusher).Flush()
		<-more
	})
	pr, pw := io.Pipe()
	done := make(chan int, 1)
	go func() {
		done <- run(t.Context(), options{configPath: rilltest.Config(t, f.conf("query", nil))}, strings.NewReader(""), pw, io.Discard)
		pw.Close()
	}()
	if _, err := io.ReadFull(pr, make([]byte, 64<<10)); err != nil {
		t.Error(err)
	}
	close(more)
	_, _ = io.Copy(io.Discard, pr)
	if code := <-done; code != 0 {
		t.Errorf("exit %d", code)
	}
}

const thrown = "Code: 395. DB::Exception: Value passed to 'throwIf' function is non-zero PRIVATE: while executing 'FUNCTION throwIf(PRIVATE)'. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO) (version 25.11.1.1)"

// cut ends an answer as the server does since 24.11: without the last chunk.
func cut(body string) func(http.ResponseWriter, request) {
	return func(w http.ResponseWriter, _ request) {
		_, _ = io.WriteString(w, body)
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}
}

func TestErrorInTheMiddle(t *testing.T) {
	const rows = "{\"a\":1}\n{\"a\":2}\n"
	const failed = "ClickHouse error 395 FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"
	block := "\r\n__exception__\r\nabcdefghijklmnop\r\n" + thrown + "\n262 abcdefghijklmnop\r\n__exception__\r\n"
	row, _ := json.Marshal(obj{"exception": thrown})
	for name, c := range map[string]struct {
		answer func(http.ResponseWriter, request)
		want   string
		rows   int
	}{
		"text":                     {says(rows + thrown + "\n"), failed, 2},
		"text at once":             {says(thrown + "\n"), failed, 0},
		"text in a row":            {says(rows + `{"a":"PRIVATE` + thrown + "\n"), failed, 2},
		"text in a long row":       {says(rows + `{"a":"` + strings.Repeat("PRIVATE", 50_000) + thrown + "\n"), failed, 2},
		"marker":                   {cut(rows + "__exception__\r\n" + thrown + "\n"), failed, 2},
		"marker, tag":              {cut(rows + block), failed, 2},
		"marker, tag, proper end":  {says(rows + block), failed, 2},
		"marker in a row":          {cut(rows + `{"a":"PRIVATE Code: 1. DB::` + block), failed, 2},
		"marker alone":             {cut(rows + "\r\n__exception__\r\n"), "ClickHouse error of an unknown code", 2},
		"as a row":                 {says(rows + string(row) + "\n"), failed, 2},
		"as the only row":          {says(string(row) + "\n"), failed, 0},
		"cut after a row":          {cut(rows), "closed the connection before the end", -1},
		"cut in a row":             {cut(rows + `{"a":"PRIVATE`), "closed the connection before the end", -1},
		"ended in a row":           {says(rows + `{"a":"PRIVATE`), "ended in the middle of row 3", -1},
		"ended without a line end": {says(rows + `{"a":"PRIVATE"}`), "ended in the middle of row 3", -1},
		"another server":           {says("<html>PRIVATE</html>\n"), "not the rows of a query", -1},
		"an array of rows":         {says("[\n{\"a\":1}\n]\n"), "not the rows of a query", -1},
		"not UTF-8":                {says("{\"a\":\"PRIVATE\xff\"}\n"), "row 1 of the result has a text that is not UTF-8", -1},
		"columns of one name":      {says("{\"a\":{\"b\":1},\"a\":2}\n"), `two columns named "a"`, -1},
		"code in a header": {func(w http.ResponseWriter, _ request) {
			w.Header().Set("X-ClickHouse-Exception-Code", "395")
			_, _ = io.WriteString(w, thrown)
		}, failed, -1},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t, c.answer)
			f.Config.ErrorLog = nil
			r := runCH(t, "", f.conf("query", nil), "")
			want(t, r, 1, c.want)
			if c.rows >= 0 {
				want(t, r, 1, fmt.Sprintf("failed after %d rows", c.rows), "query_id id-1")
			}
			if strings.Contains(r.out, "xception") || strings.Contains(r.out, "PRIVATE") {
				t.Errorf("output %q", r.out)
			}
		})
	}
	// Rows with a column of that name are rows.
	for _, rows := range []string{string(row) + "\n{\"exception\":\"\"}\n", `{"exception":"Code: 1. DB::Exception: x","b":1}` + "\n", "{\"exception\":\"no\"}\n"} {
		f := newFake(t, says(rows))
		if r := runCH(t, "", f.conf("query", nil), ""); r.code != 0 || r.out != rows {
			t.Errorf("%q: %+v", rows, r)
		}
	}
}

// A server that does not let the rill make the setting is asked without it.
func TestExceptionSettingRefused(t *testing.T) {
	for _, code := range []int{codeUnknownSetting, codeReadonly, codeConstraint} {
		f := newFake(t, nil)
		f.answer = func(w http.ResponseWriter, r request) {
			if r.query.Has(writesException) {
				refuses(500, code, "Cannot modify '"+writesException+"' setting")(w, r)
				return
			}
			_, _ = io.WriteString(w, "{\"a\":1}\n")
		}
		if r := runCH(t, "", f.conf("query", nil), ""); r.code != 0 || r.out != "{\"a\":1}\n" || len(f.requests) != 2 {
			t.Errorf("%d: %d requests, %+v", code, len(f.requests), r)
		}
		f = newFake(t, refuses(500, code, "Cannot modify 'other' setting"))
		want(t, runCH(t, "", f.conf("query", nil), ""), 1, fmt.Sprint("error ", code))
		if len(f.requests) != 1 {
			t.Errorf("%d: %d requests", code, len(f.requests))
		}
	}
}

func TestRefused(t *testing.T) {
	for _, c := range []struct {
		code int
		text string
		want string
		not  string
	}{
		{62, "Syntax error: failed at position 8 (FORM) (line 1, col 8): FORM t WHERE a = PRIVATE. Expected one of: x. (SYNTAX_ERROR)", "error 62 SYNTAX_ERROR: at character 8 of sql", "Expected"},
		{47, "Unknown expression identifier `price` in scope SELECT price FROM t WHERE x = PRIVATE. (UNKNOWN_IDENTIFIER)", "UNKNOWN_IDENTIFIER: Unknown expression identifier price", "scope"},
		{47, "Unknown expression identifier `other` in scope SELECT PRIVATE. (UNKNOWN_IDENTIFIER)", "Unknown expression identifier …", "other"},
		{60, "Table shop.t does not exist. (UNKNOWN_TABLE)", "error 60 UNKNOWN_TABLE: Table shop.t does not exist", "PRIVATE"},
		{497, "reader: Not enough privileges. To execute this query, it's necessary to have the grant SELECT(id, name) ON shop.t. (ACCESS_DENIED)", "it's necessary to have the grant SELECT(id, name) ON shop.t", "…"},
		{43, "Illegal type of argument 4111: While processing PRIVATE. (ILLEGAL_TYPE_OF_ARGUMENT)", "Illegal type of argument …", "4111"},
		{457, "Value PRIVATE cannot be parsed as UInt8 for query parameter 'a'. (BAD_QUERY_PARAMETER)", "error 457 BAD_QUERY_PARAMETER (a value in params", "parsed"},
		{6, "Cannot parse string PRIVATE as Int32. (CANNOT_PARSE_TEXT)", "error 6 CANNOT_PARSE_TEXT (the server's system.query_log", "Int32"},
		{516, "default: Authentication failed: " + pass + " PRIVATE. (AUTHENTICATION_FAILED)", "refuses the login", "failed:"},
	} {
		f := newFake(t, refuses(400, c.code, c.text))
		r := runCH(t, "", f.conf("query", obj{"sql": "SELECT price FROM t", "params": obj{"a": "PRIVATE"}}), "")
		want(t, r, 1, c.want, "query_id id-1")
		if strings.Contains(r.err, c.not) || r.out != "" || len(f.requests) != 1 {
			t.Errorf("%d requests, %+v", len(f.requests), r)
		}
	}
	// A parameter's value in a message that is shown otherwise.
	f := newFake(t, refuses(400, 60, "Table secretly does not exist"))
	if r := runCH(t, "", f.conf("query", obj{"params": obj{"a": []string{"secretly"}}}), ""); strings.Contains(r.err, "secretly") {
		t.Error(r.err)
	}
	f = newFake(t, func(w http.ResponseWriter, _ request) { http.Error(w, "PRIVATE", 502) })
	want(t, runCH(t, "", f.conf("query", nil), ""), 1, "HTTP 502 Bad Gateway")
}

func TestBusyIsTriedAgain(t *testing.T) {
	for _, mode := range []string{"query", "write"} {
		f := newFake(t, nil)
		f.answer = func(w http.ResponseWriter, r request) {
			if len(f.requests) < 3 {
				refuses(500, codeTooManyQueries, "Too many simultaneous queries. (TOO_MANY_SIMULTANEOUS_QUERIES)")(w, r)
			}
		}
		want(t, runCH(t, "", f.conf(mode, nil), "{}\n"), 0)
		if len(f.requests) != 3 {
			t.Errorf("%s: %d requests", mode, len(f.requests))
		}
		f = newFake(t, refuses(500, codeTooManyQueries, "Too many"))
		want(t, runCH(t, "", f.conf(mode, nil), "{}\n"), 1, "tried 6 times")
	}
}

func TestWrite(t *testing.T) {
	t.Setenv(envWorkID, "run_node")
	f := newFake(t, nil)
	in := "{\"a\":1}\n\n {\"a\":2} \r\n{\"a\":3}\n{\"a\":4}\n{\"a\":5}"
	r := runCH(t, "", f.conf("write", obj{"table": "t-1", "database": "shop", "columns": []string{"a", "n.b"}, "batchRows": 2,
		"settings": obj{"input_format_skip_unknown_fields": true, "input_format_null_as_default": 0}}), in)
	want(t, r, 0, "wrote 5 rows to t-1 in 3 batches")
	if r.out != "" || strings.Count(r.err, "\n") != 1 {
		t.Errorf("%+v", r)
	}
	tokens := func() (all []string) {
		for _, r := range f.requests {
			all = append(all, r.query.Get("insert_deduplication_token")+" "+r.body)
		}
		f.requests = nil
		return all
	}
	q := f.requests[0].query
	for k, v := range map[string]string{"query": "INSERT INTO `shop`.`t-1` (`a`, `n.b`) FORMAT JSONEachRow", "async_insert": "0", "wait_end_of_query": "1",
		"input_format_skip_unknown_fields": "1", "input_format_null_as_default": "0", "date_time_input_format": "best_effort"} {
		if q.Get(k) != v {
			t.Errorf("%s is %q, want %q", k, q.Get(k), v)
		}
	}
	first := tokens()
	if got := strings.Join(first, "|"); got != "run_node-1 {\"a\":1}\n{\"a\":2}\n|run_node-2 {\"a\":3}\n{\"a\":4}\n|run_node-3 {\"a\":5}\n" {
		t.Errorf("batches %q", got)
	}

	// Started again after the second batch failed, with the input coming in
	// other pieces: the same batches under the same tokens.
	conf := f.conf("write", obj{"batchRows": 2})
	f.answer = func(w http.ResponseWriter, r request) {
		if len(f.requests) == 2 {
			refuses(500, 252, "Too many parts. (TOO_MANY_PARTS)")(w, r)
		}
	}
	want(t, runCH(t, "", conf, in), 1, "batch 2 (lines 4 to 5)", "TOO_MANY_PARTS", "2 rows were written to t before it")
	f.answer = nil
	if got := tokens(); strings.Join(got, "|") != strings.Join(first[:2], "|") {
		t.Errorf("batches %q", got)
	}
	pr, pw := io.Pipe()
	go func() {
		for _, b := range []byte(in) {
			_, _ = pw.Write([]byte{b})
		}
		pw.Close()
	}()
	want(t, runCtx(t, t.Context(), "", conf, pr), 0)
	if got := tokens(); strings.Join(got, "|") != strings.Join(first, "|") {
		t.Errorf("after a restart: batches %q, want %q", got, first)
	}

	// Without a name for the work there is no token.
	for _, id := range []string{"", "a/b"} {
		t.Setenv(envWorkID, id)
		want(t, runCH(t, "", conf, "{}\n"), 0, "restart protection is off")
		if f.requests[0].query.Has("insert_deduplication_token") {
			t.Error("a token without a work ID")
		}
		f.requests = nil
	}
	want(t, runCH(t, "", conf, "\n"), 0, "wrote 0 rows")
	if len(f.requests) != 0 {
		t.Error("a request without rows")
	}
}

func TestWriteBatchBytes(t *testing.T) {
	f := newFake(t, nil)
	in := strings.Repeat("{\"a\":1}\n", 5) + `{"a":"` + strings.Repeat("x", 40) + "\"}\n{}\n"
	want(t, runCH(t, "", f.conf("write", obj{"batchBytes": 24}), in), 0, "7 rows", "4 batches")
	var sizes []int
	all := ""
	for _, r := range f.requests {
		sizes = append(sizes, len(r.body))
		all += r.body
	}
	if fmt.Sprint(sizes) != "[24 16 49 3]" || all != in {
		t.Errorf("batches of %v bytes", sizes)
	}
}

func TestWriteFails(t *testing.T) {
	f := newFake(t, nil)
	for in, w := range map[string]string{
		"{}\nPRIVATE\n":           "line 2: the row is not a JSON object",
		"[1]\n":                   "line 1: the row is not a JSON object",
		"{\"a\":\"PRIVATE\xff\"}": "line 1: the row is not a JSON object",
		`{"a":"` + strings.Repeat("x", maxRow) + `"}`: "line 1: the row is more than 16 MiB",
	} {
		want(t, runCH(t, "", f.conf("write", nil), in), 1, w, "0 rows were written")
	}
	if len(f.requests) != 0 {
		t.Error("a bad batch was sent")
	}
	const bad = "Cannot parse input: expected '\"' before: 'PRIVATE': (while reading the value of key a): (at row 2)\n. (CANNOT_PARSE_INPUT_ASSERTION_FAILED)"
	f.answer = refuses(400, 27, bad)
	r := runCH(t, "", f.conf("write", nil), "{\"a\":1}\n{\"a\":\"PRIVATE\"}\n")
	want(t, r, 1, "batch 1 (lines 1 to 2)", "error 27 CANNOT_PARSE_INPUT_ASSERTION_FAILED", "at row 2 of the batch")
	f.answer = says(thrown)
	want(t, runCH(t, "", f.conf("write", nil), "{}\n"), 1, "error 395")
	f.answer = says("<html>PRIVATE")
	want(t, runCH(t, "", f.conf("write", nil), "{}\n"), 1, "not that of an INSERT", "may have been written")

	// An answer that is lost: the batch is not sent a second time.
	f.requests = nil
	f.answer = func(w http.ResponseWriter, _ request) {
		c, _, _ := w.(http.Hijacker).Hijack()
		c.Close()
	}
	t.Setenv(envWorkID, "w")
	want(t, runCH(t, "", f.conf("write", nil), "{}\n"), 1, "may have been written")
	if f.count() != 1 {
		t.Errorf("%d requests", f.count())
	}
}

func TestLogin(t *testing.T) {
	f := newFake(t, says("{\"a\":1}\n"))
	here := f.address()
	keys := func(more map[string]string) map[string]string {
		m := map[string]string{"password": pass + "\n", "hosts": here, "allowPlaintext": "true"}
		for k, v := range more {
			m[k] = v
			if v == "-" {
				delete(m, k)
			}
		}
		return m
	}
	const other, list = "is not one of those the credential ch is for (its key hosts): no connection was made", "is not a list of host or host:port"
	for name, c := range map[string]struct {
		keys map[string]string
		conf obj
		want string // "" when the login is sent
		user string
	}{
		"login":                {nil, nil, "", "default"},
		"user of the config":   {nil, obj{"user": "u"}, "", "u"},
		"username":             {map[string]string{"username": "op\n"}, nil, "", "op"},
		"the same user":        {map[string]string{"username": "op"}, obj{"user": "op"}, "", "op"},
		"another user":         {map[string]string{"username": "op"}, obj{"user": "u"}, "user is not the username", ""},
		"no password":          {map[string]string{"password": "-"}, nil, "has no key password", ""},
		"empty password":       {map[string]string{"password": "\n"}, nil, "is empty", ""},
		"password with space":  {map[string]string{"password": "SENTINEL "}, nil, "space at an end", ""},
		"no hosts":             {map[string]string{"hosts": "-"}, nil, "has a password and no key hosts", ""},
		"empty hosts":          {map[string]string{"hosts": " ,\n"}, nil, "hosts is empty", ""},
		"host of any port":     {map[string]string{"hosts": "a.example.com\r\n127.0.0.1\n"}, nil, "", "default"},
		"any host":             {map[string]string{"hosts": "*"}, nil, "", "default"},
		"another host":         {map[string]string{"hosts": "a.example.com"}, nil, other, ""},
		"another port":         {map[string]string{"hosts": "127.0.0.1:1"}, nil, other, ""},
		"bad hosts":            {map[string]string{"hosts": "SENTINEL://a"}, nil, list, ""},
		"plaintext refused":    {map[string]string{"allowPlaintext": "-"}, nil, "does not allow that, so nothing was sent", ""},
		"plaintext not true":   {map[string]string{"allowPlaintext": "yes", "allowUnverifiedTLS": "true"}, nil, "does not allow that, so nothing was sent", ""},
		"unverified refused":   {map[string]string{"allowPlaintext": "-"}, obj{"tls": "require"}, "allowUnverifiedTLS with the text true", ""},
		"plaintext and ca":     {map[string]string{"ca": testCA(t)}, nil, "has the key ca", ""},
		"unverified and ca":    {map[string]string{"ca": testCA(t)}, obj{"tls": "require"}, "has the key ca", ""},
		"bad ca":               {map[string]string{"ca": "SENTINEL"}, nil, "not one or more certificates", ""},
		"another name for TLS": {nil, obj{"tls": "verify-full", "tlsServerName": "b.example.com"}, "tlsServerName is neither", ""},
	} {
		t.Run(name, func(t *testing.T) {
			f.requests = nil
			conf := obj{"credential": "ch"}
			for k, v := range c.conf {
				conf[k] = v
			}
			r := runCH(t, creds(t, keys(c.keys)), f.conf("query", conf), "")
			if c.want != "" {
				want(t, r, 1, c.want)
				if len(f.requests) != 0 {
					t.Error("a request was sent")
				}
				return
			}
			want(t, r, 0)
			if len(f.requests) != 1 {
				t.Fatalf("%d requests", len(f.requests))
			}
			got := f.requests[0]
			if got.header.Get("X-ClickHouse-User") != c.user || got.header.Get("X-ClickHouse-Key") != pass || strings.Contains(got.uri, "SENTINEL") || got.header.Get("Authorization") != "" {
				t.Errorf("%s %v", got.uri, got.header)
			}
			if star := c.keys["hosts"] == "*"; strings.Contains(r.err, "WARNING: the key hosts of the credential ch has *") != star {
				t.Errorf("log %s", r.err)
			}
		})
	}
	want(t, runCH(t, creds(t, nil), f.conf("query", obj{"credential": "ch"}), ""), 1, "has no key password")
	want(t, runCH(t, creds(t, keys(map[string]string{"password": "abc"})), f.conf("query", obj{"credential": "ch"}), ""), 0, "fewer than 6 characters")
	// What a server says of the login is not logged.
	f.answer = refuses(500, 60, "Table "+pass+" does not exist")
	want(t, runCH(t, creds(t, keys(nil)), f.conf("query", obj{"credential": "ch"}), ""), 1, "Table *** does not exist")
}

// The list is looked at before each request too.
func TestHostsBeforeEachRequest(t *testing.T) {
	f := newFake(t, nil)
	var c config
	must(t, json.Unmarshal([]byte(f.conf("query", obj{"credential": "ch"})), &c))
	must(t, c.check())
	cl := newClient(&c, secrets{user: "u", password: pass, hosts: &hostList{entries: []hostEntry{{host: "a.example.com"}}}}, 0)
	err := cl.send(t.Context(), nil, nil, func(io.Reader) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "no connection was made") || len(f.requests) != 0 {
		t.Errorf("%v, %d requests", err, len(f.requests))
	}
}

func testCA(t *testing.T) string {
	t.Helper()
	s := httptest.NewUnstartedServer(nil)
	s.StartTLS()
	defer s.Close()
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw}))
}

func TestTLS(t *testing.T) {
	f, h := unstarted(says("{\"a\":1}\n"))
	f.Server = httptest.NewUnstartedServer(h)
	f.Config.ErrorLog = nil
	f.StartTLS()
	defer f.Close()
	ca := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: f.Certificate().Raw}))
	login := func(more map[string]string) string {
		keys := map[string]string{"password": pass, "hosts": f.address() + ",example.com,other.test"}
		for k, v := range more {
			keys[k] = v
		}
		return creds(t, keys)
	}
	full := obj{"credential": "ch", "tls": nil}
	want(t, runCH(t, login(map[string]string{"ca": ca}), f.conf("query", full), ""), 0)
	want(t, runCH(t, login(nil), f.conf("query", full), ""), 1, "certificate was not trusted: its certificate authority is not known")
	named := func(name string) obj { return obj{"credential": "ch", "tls": "verify-full", "tlsServerName": name} }
	want(t, runCH(t, login(map[string]string{"ca": ca}), f.conf("query", named("example.com")), ""), 0)
	want(t, runCH(t, login(map[string]string{"ca": ca}), f.conf("query", named("other.test")), ""), 1, "not for the name")
	want(t, runCH(t, login(map[string]string{"allowUnverifiedTLS": "true"}), f.conf("query", obj{"credential": "ch", "tls": "require"}), ""), 0)
	if len(f.requests) != 3 {
		t.Errorf("%d requests, want 3", len(f.requests))
	}
	plain := newFake(t, nil)
	want(t, runCH(t, "", plain.conf("query", obj{"tls": "verify-full"}), ""), 1, "does not speak TLS")
}

func TestRedirect(t *testing.T) {
	other := newFake(t, nil)
	for _, status := range []int{301, 302, 303, 307, 308} {
		f := newFake(t, func(w http.ResponseWriter, _ request) {
			w.Header().Set("Location", other.URL)
			w.WriteHeader(status)
		})
		dir := creds(t, map[string]string{"password": pass, "hosts": "*", "allowPlaintext": "true"})
		for _, mode := range []string{"query", "write"} {
			want(t, runCH(t, dir, f.conf(mode, obj{"credential": "ch"}), "{}\n"), 1, "a redirect, which is not followed")
		}
	}
	if len(other.requests) != 0 {
		t.Error("a redirect was followed")
	}
}

// The environment, which the author of a Pipeline sets, chooses neither a
// proxy nor the authorities.
func TestEnvironment(t *testing.T) {
	proxy := newFake(t, nil)
	for _, name := range []string{"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy"} {
		t.Setenv(name, proxy.URL)
	}
	t.Setenv("SSL_CERT_FILE", "/x")
	t.Setenv("SSL_CERT_DIR", "/x")
	var c config
	must(t, json.Unmarshal([]byte(`{"mode":"query","host":"h","sql":"SELECT 1"}`), &c))
	must(t, c.check())
	if newClient(&c, secrets{}, 0).http.Transport.(*http.Transport).Proxy != nil {
		t.Error("the client takes a proxy")
	}
	runCH(t, "", `{}`, "")
	for _, name := range []string{"SSL_CERT_FILE", "SSL_CERT_DIR"} {
		if v, ok := os.LookupEnv(name); ok {
			t.Errorf("%s is still %q", name, v)
		}
	}
}

func TestConnection(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	f := newFake(t, nil)
	start := time.Now()
	want(t, runCH(t, "", f.conf("query", obj{"port": port, "params": obj{"a": "PRIVATE"}}), ""), 1, "connecting to 127.0.0.1", "refused")
	want(t, runCH(t, "", f.conf("write", obj{"port": port}), "{}\n"), 1, "connecting to 127.0.0.1")
	_, p, _ := net.SplitHostPort(rilltest.Silent(t))
	silent := f.conf("query", obj{"port": json.Number(p), "statementTimeoutMs": 50, "params": obj{"a": "PRIVATE"}})
	want(t, runCH(t, "", silent, ""), 1, "more than 50 ms (statementTimeoutMs)")
	if time.Since(start) > 5*time.Second {
		t.Error("too slow")
	}
}

// A server that has answered and is then gone is tried again, since the batch
// was not sent.
func TestWriteAfterRestartOfServer(t *testing.T) {
	f, h := unstarted(nil)
	f.Server = httptest.NewServer(h)
	addr := f.address()
	conf := f.conf("write", obj{"batchRows": 1})
	in, out := io.Pipe()
	done := make(chan result)
	go func() { done <- runCtx(t, t.Context(), "", conf, in) }()
	fmt.Fprint(out, "{\"a\":1}\n{\"a\":2}\n")
	for n := 0; n == 0; time.Sleep(time.Millisecond) {
		n = f.count()
	}
	f.Close()
	time.Sleep(30 * time.Millisecond) // the client sees it
	fmt.Fprint(out, "{\"a\":3}\n")
	time.Sleep(3 * time.Millisecond)
	l, err := net.Listen("tcp", addr)
	must(t, err)
	again := &http.Server{Handler: h}
	go func() { _ = again.Serve(l) }()
	defer again.Close()
	out.Close()
	want(t, <-done, 0, "wrote 3 rows")
	if len(f.requests) != 3 {
		t.Errorf("%d requests", len(f.requests))
	}
}

func TestStop(t *testing.T) {
	for _, mode := range []string{"query", "write"} {
		ctx, stop := context.WithCancel(t.Context())
		f := newFake(t, nil)
		f.answer = func(w http.ResponseWriter, _ request) {
			_, _ = io.WriteString(w, "{\"a\":1}\n")
			w.(http.Flusher).Flush()
			stop()
			time.Sleep(50 * time.Millisecond)
		}
		start := time.Now()
		if r := runCtx(t, ctx, "", f.conf(mode, nil), strings.NewReader("{}\n")); r.code != 0 || time.Since(start) > 3*time.Second {
			t.Errorf("%s: %+v", mode, r)
		}
		// While the input pauses.
		f = newFake(t, nil)
		ctx, stop = context.WithCancel(t.Context())
		in, out := io.Pipe()
		time.AfterFunc(20*time.Millisecond, stop)
		if r := runCtx(t, ctx, "", f.conf(mode, nil), in); r.code != 0 || len(f.requests) != 0 {
			t.Errorf("%s: %+v", mode, r)
		}
		out.Close()
	}
}

func TestConfig(t *testing.T) {
	f := newFake(t, nil)
	q := func(more obj) string { return f.conf("query", more) }
	w := func(more obj) string { return f.conf("write", more) }
	for conf, part := range map[string]string{
		`{}`:                                                       "mode is required",
		`{"mode":"lookup"}`:                                        `mode "lookup"`,
		`{"mode":"query"}`:                                         "host is required",
		q(obj{"other": 1}):                                         `unknown field "other"`,
		q(obj{"host": "https://a"}):                                "host is not",
		q(obj{"host": "a:8443"}):                                   "host is not",
		q(obj{"host": "fe80::1%eth0"}):                             "host is not",
		q(obj{"port": 65536}):                                      "port is 65536",
		q(obj{"tls": "prefer"}):                                    `tls "prefer"`,
		q(obj{"tlsServerName": "a b"}):                             "tlsServerName",
		q(obj{"database": "a`b"}):                                  "database",
		q(obj{"user": "a\nb"}):                                     "user has",
		q(obj{"credential": "../a"}):                               "is not a credential name",
		q(obj{"connectTimeoutMs": -1}):                             "connectTimeoutMs",
		q(obj{"statementTimeoutMs": 1e8}):                          "statementTimeoutMs",
		q(obj{"table": "t"}):                                       "table is for mode write",
		q(obj{"batchRows": 5}):                                     "batchRows is for mode write",
		w(obj{"sql": "SELECT 1"}):                                  "sql is for mode query",
		w(obj{"params": obj{"a": 1}}):                              "params is for mode query",
		q(obj{"sql": " "}):                                         "sql is required",
		q(obj{"params": obj{"a b": 1}}):                            "is not a parameter's name",
		q(obj{"params": obj{"a": obj{}}}):                          "params.a: ",
		q(obj{"params": obj{"a": []obj{{}}}}):                      "params.a: ",
		q(obj{"settings": obj{"max_threads": 1}}):                  "not one of those that can be set",
		q(obj{"settings": obj{writesException: 1}}):                "not one of those that can be set",
		q(obj{"settings": obj{"date_time_input_format": "basic"}}): "is for mode write",
		q(obj{"settings": obj{"date_time_output_format": "PRIVATE&a=b"}}): "is not a boolean",
		q(obj{"settings": obj{"date_time_output_format": []int{1}}}):      "is not a boolean",
		w(obj{"table": nil}):                      "table is required",
		w(obj{"table": "a.b.c"}):                  "not table or database.table",
		w(obj{"table": "a.b", "database": "c"}):   "names another database",
		w(obj{"table": "t` (a) SELECT 1 --"}):     "is not a plain name",
		w(obj{"table": `t\`}):                     "is not a plain name",
		w(obj{"table": "1t"}):                     "is not a plain name",
		w(obj{"table": "a."}):                     "is not a plain name",
		w(obj{"table": strings.Repeat("a", 129)}): "is not a plain name",
		w(obj{"columns": []string{"a`"}}):         "is not a plain name",
		w(obj{"columns": []string{""}}):           "is not a plain name",
		w(obj{"columns": []string{"a..b"}}):       "is not a plain name",
		w(obj{"columns": []string{"a", "a"}}):     "given twice",
		w(obj{"batchRows": 1000001}):              "batchRows is",
		w(obj{"batchBytes": -1}):                  "batchBytes is",
	} {
		want(t, runCH(t, "", conf, "{}\n"), 1, part)
	}
	if len(f.requests) != 0 {
		t.Errorf("%d requests", len(f.requests))
	}
	for tls, port := range map[string]string{"": "https://h:8443/", "require": "https://h:8443/", "disable": "http://h:8123/"} {
		c := config{Mode: "query", Host: "h", TLS: tls, SQL: "SELECT 1"}
		if err := c.check(); err != nil || c.base() != port {
			t.Errorf("%q: %v %s", tls, err, c.base())
		}
	}
	c := config{Mode: "write", Host: "::1", Table: "d.t", Database: "d"}
	if err := c.check(); err != nil || c.base() != "https://[::1]:8443/" || c.statement != "INSERT INTO `d`.`t` FORMAT JSONEachRow" {
		t.Errorf("%v %s %s", err, c.base(), c.statement)
	}
}

func TestSelectText(t *testing.T) {
	for _, sql := range []string{
		"SELECT 1", "select format('{}', a) FROM t", "SELECT a FROM t ORDER BY format DESC", "SELECT format FROM t", "SELECT a AS format",
		"SELECT ';' , 'it''s; FORMAT JSON', \"a;b\", `FORMAT x` FROM t", `SELECT 'a\'; b'`, "SELECT 1 /* ; /* FORMAT JSON */ ; */", "SELECT 1 -- ; FORMAT JSON",
		"SELECT $x$ ; FORMAT JSON $x$", "WITH a AS (SELECT 1) SELECT * FROM a SETTINGS max_threads = 1", "(SELECT 1) UNION ALL (SELECT 2)", "FROM t SELECT a", "SHOW TABLES",
		"SELECT * FROM format(JSONEachRow, '{}')", "SELECT 1 # x", "SELECT {format:String}",
	} {
		if got, err := selectText(sql); err != nil || got != sql {
			t.Errorf("%s: %q, %v", sql, got, err)
		}
	}
	for sql, want := range map[string]string{"SELECT 1;": "SELECT 1", "SELECT 1 ;; -- x": "SELECT 1 "} {
		if got, err := selectText(sql); err != nil || got != want {
			t.Errorf("%s: %q, %v", sql, got, err)
		}
	}
	for sql, want := range map[string]string{
		"SELECT 1 FORMAT JSON": "FORMAT clause", "SELECT 1\nformat Null;": "FORMAT clause", "SELECT 1 FORMAT CSV SETTINGS a = 1": "FORMAT clause",
		"SELECT 1; SELECT 2": "more than one", "SELECT 1; DROP TABLE t": "more than one", "INSERT INTO t PRIVATES (1)": "mode query runs one SELECT", "DROP TABLE t": "mode query runs one SELECT",
		"SELECT 'a": "not closed", "SELECT /* a": "not closed", "-- a": "no statement", ";": "no statement", "SELECT 1 SETTINGS " + writesException + " = 1": "take it out",
		`SELECT 'a\'`: "not closed",
	} {
		if _, err := selectText(sql); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", sql, err, want)
		}
	}
}

func FuzzSelectText(f *testing.F) {
	f.Add("SELECT 'a' /* b */ $c$ d $c$ `e` -- f\n;")
	f.Fuzz(func(t *testing.T, sql string) {
		if got, err := selectText(sql); err == nil && !strings.HasPrefix(sql, got) {
			t.Errorf("%q became %q", sql, got)
		}
	})
}
