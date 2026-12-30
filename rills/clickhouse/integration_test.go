//go:build clickhouserill_integration

package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

// TestRealServer makes tables named runnel_chtest_… on a real ClickHouse
// server, writes to them, reads them back, and drops them:
//
//	RUNNEL_CLICKHOUSE_TEST_URL=http://127.0.0.1:8123 \
//	  go test -tags clickhouserill_integration -run TestRealServer -count=1 -v ./rills/clickhouse
//
// A server that wants a login takes RUNNEL_CLICKHOUSE_TEST_USER and
// RUNNEL_CLICKHOUSE_TEST_PASSWORD.
func TestRealServer(t *testing.T) {
	server := os.Getenv("RUNNEL_CLICKHOUSE_TEST_URL")
	if server == "" {
		t.Skip("RUNNEL_CLICKHOUSE_TEST_URL is not set")
	}
	u, err := url.Parse(server)
	must(t, err)
	base := obj{"host": u.Hostname(), "tls": "verify-full"}
	if u.Scheme == "http" {
		base["tls"] = "disable"
	}
	if p := u.Port(); p != "" {
		base["port"] = json.Number(p)
	}
	user := os.Getenv("RUNNEL_CLICKHOUSE_TEST_USER")
	dir := ""
	if password := os.Getenv("RUNNEL_CLICKHOUSE_TEST_PASSWORD"); password != "" {
		keys := map[string]string{"password": password, "hosts": u.Hostname(), "allowPlaintext": "true"}
		if user != "" {
			keys["username"] = user
		}
		dir = creds(t, keys)
		base["credential"] = "ch"
	} else if user != "" {
		base["user"] = user
	}
	conf := func(mode string, more obj) string {
		c := obj{"mode": mode}
		for _, m := range []obj{base, more} {
			for k, v := range m {
				c[k] = v
			}
		}
		b, err := json.Marshal(c)
		must(t, err)
		return string(b)
	}
	query := func(more obj) result { t.Helper(); return runCH(t, dir, conf("query", more), "") }
	rows := func(more obj) []obj {
		t.Helper()
		r := query(more)
		want(t, r, 0)
		var out []obj
		for line := range strings.Lines(r.out) {
			var row obj
			must(t, json.Unmarshal([]byte(line), &row))
			out = append(out, row)
		}
		return out
	}

	// Tables are made with the rill's own client: mode query does not.
	exec := func(sql string) {
		t.Helper()
		var c config
		must(t, json.Unmarshal([]byte(conf("query", obj{"sql": "SELECT 1"})), &c))
		must(t, c.check())
		sec, err := c.readSecrets(dir, &scrubber{}, t.Logf)
		must(t, err)
		cl := newClient(&c, sec, time.Second)
		defer cl.http.CloseIdleConnections()
		must(t, cl.send(t.Context(), url.Values{"wait_end_of_query": {"1"}}, []byte(sql), func(r io.Reader) error {
			_, err := io.Copy(io.Discard, r)
			return err
		}))
	}
	name := fmt.Sprintf("runnel_chtest_%d", time.Now().UnixNano())
	defer exec("DROP TABLE IF EXISTS " + name)
	defer exec("DROP TABLE IF EXISTS " + name + "_plain")
	columns := " (id UInt64, name String, at DateTime('UTC'), tags Array(String), note Nullable(String), more String DEFAULT 'none') ENGINE = MergeTree ORDER BY id"
	exec("CREATE TABLE " + name + columns + " SETTINGS non_replicated_deduplication_window = 1000")
	exec("CREATE TABLE " + name + "_plain" + columns)
	count := func(table string) string {
		t.Helper()
		return fmt.Sprint(rows(obj{"sql": "SELECT toString(count()) AS n FROM " + table})[0]["n"])
	}

	const n = 2500
	var in strings.Builder
	for i := range n {
		fmt.Fprintf(&in, "{\"id\":%d,\"name\":\"привіт\\t'<%d>'\\\\\",\"at\":\"2026-12-01T10:00:00Z\",\"tags\":[\"a\",\"b%d\"],\"note\":null}\n", i, i, i%2)
	}
	t.Setenv(envWorkID, name+"_write")
	write := conf("write", obj{"table": name, "columns": []string{"id", "name", "at", "tags", "note"}, "batchRows": 1000})
	want(t, runCH(t, dir, write, in.String()), 0, "wrote 2500 rows", "3 batches")
	if got := count(name); got != "2500" {
		t.Fatalf("%s rows", got)
	}
	// Started again: the table knows the batches.
	want(t, runCH(t, dir, write, in.String()), 0)
	if got := count(name); got != "2500" {
		t.Errorf("%s rows after a restart, want 2500", got)
	}
	// As the docs warn, a table without the window takes them twice.
	plain := strings.Replace(write, `"`+name+`"`, `"`+name+`_plain"`, 1)
	for range 2 {
		want(t, runCH(t, dir, plain, in.String()), 0)
	}
	if got := count(name + "_plain"); got != "5000" {
		t.Errorf("%s rows in the plain table, want 5000", got)
	}

	got := rows(obj{
		"sql": "SELECT id, name, at, tags, note, more FROM " + name + " WHERE name = {name:String} AND id IN {ids:Array(UInt64)} AND hasAny(tags, {tags:Array(String)})" +
			" AND at = {at:DateTime('UTC')} AND isNull({none:Nullable(String)}) ORDER BY id; -- the end",
		"params":   obj{"name": "привіт\t'<7>'\\", "ids": []int{6, 7}, "tags": []string{"it's", "b1"}, "at": "2026-12-01 10:00:00", "none": nil},
		"settings": obj{"output_format_json_quote_64bit_integers": true, "date_time_output_format": "iso"},
	})
	if len(got) != 1 {
		t.Fatalf("%d rows", len(got))
	}
	wantRow := `{"at":"2026-12-01T10:00:00Z","id":"7","more":"none","name":"привіт\t'<7>'\\","note":null,"tags":["a","b1"]}`
	b, err := json.Marshal(got[0])
	must(t, err)
	if s := strings.NewReplacer(`\u003c`, "<", `\u003e`, ">").Replace(string(b)); s != wantRow {
		t.Errorf("row %s, want %s", s, wantRow)
	}

	// Errors: of a row, of a parameter, and in the middle of the rows.
	r := runCH(t, dir, conf("write", obj{"table": name}), "{\"id\":1}\n{\"id\":\"PRIVATE\"}\n")
	want(t, r, 1, "batch 1 (lines 1 to 2)", "ClickHouse error ")
	want(t, runCH(t, dir, conf("write", obj{"table": name}), "{\"id\":1,\"PRIVATE\":1}\n"), 1, "ClickHouse error 117")
	want(t, query(obj{"sql": "SELECT {a:UInt8} AS a", "params": obj{"a": "PRIVATE"}}), 1, "ClickHouse error ")
	want(t, query(obj{"sql": "SELECT nothing FROM " + name}), 1, "ClickHouse error 47", "nothing")
	want(t, query(obj{"sql": "SELECT 1 FROM no_such_table"}), 1, "ClickHouse error 60")
	for _, more := range []string{"", ", output_format_parallel_formatting = 0"} {
		r = query(obj{"sql": "SELECT number, throwIf(number = 100000) AS bad FROM numbers(200000) SETTINGS max_block_size = 1000, max_threads = 1" + more})
		want(t, r, 1, "the query failed after", "ClickHouse error 395")
		if r.out == "" || strings.Contains(r.out, "xception") {
			t.Errorf("no rows before the error, or the error as a row: the end is %q", r.out[max(0, len(r.out)-300):])
		}
	}
	// The same with the error as a row, as some servers write it: the rill's
	// check is asked, since it does not let the query make the setting.
	var c config
	must(t, json.Unmarshal([]byte(conf("query", obj{"sql": "SELECT number, throwIf(number = 100000) AS bad FROM numbers(200000) SETTINGS max_block_size = 1000"})), &c))
	must(t, c.check())
	sec, err := c.readSecrets(dir, &scrubber{}, t.Logf)
	must(t, err)
	j := &job{cfg: &c, client: newClient(&c, sec, time.Second), w: bufio.NewWriter(io.Discard)}
	defer j.client.http.CloseIdleConnections()
	err = j.client.send(t.Context(), url.Values{writesException: {"1"}}, []byte(c.statement), j.result)
	if err == nil || !strings.Contains(err.Error(), "ClickHouse error 395") {
		t.Errorf("the error as a row: %v", err)
	}

	if dir != "" {
		keys := map[string]string{"password": "SENTINEL-wrong", "hosts": u.Hostname(), "allowPlaintext": "true"}
		if user != "" {
			keys["username"] = user
		}
		bad := creds(t, keys)
		want(t, runCH(t, bad, conf("query", obj{"sql": "SELECT 1"}), ""), 1, "refuses the login")
	}
}
