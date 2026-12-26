package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"cloud.google.com/go/auth"
	"golang.org/x/oauth2"
	bq "google.golang.org/api/bigquery/v2"

	"runnel.stream/runnel/rills/internal/bqfake"
	"runnel.stream/runnel/rills/internal/rill"
	"runnel.stream/runnel/rills/internal/rilltest"
)

const project = "my-project"

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func fakeOptions(t testing.TB, s *bqfake.Server, cfg string) options {
	return options{configPath: rilltest.Config(t, cfg), endpoint: s.Endpoint(), http: &http.Client{}, limits: defaultLimits}
}

// startRE is the line every run begins with.
var startRE = regexp.MustCompile(`^bigquery: (loading into my-project\.\S+|(dry run|running a query) in project my-project)\n`)

// afterStart is stderr without its first line, which must be there.
func afterStart(t testing.TB, errb string) string {
	t.Helper()
	first := startRE.FindString(errb)
	if first == "" {
		t.Errorf("stderr does not begin with what the node does: %q", errb)
	}
	return errb[len(first):]
}

// runCtx runs the rill on the fake with the fields of cfg and a project.
func runCtx(ctx context.Context, t testing.TB, s *bqfake.Server, cfg string, in io.Reader) (int, string, string) {
	t.Helper()
	var out, errb rilltest.Buffer
	code := run(ctx, fakeOptions(t, s, `{"project":"`+project+`",`+cfg+`}`), in, &out, &errb)
	return code, out.String(), afterStart(t, errb.String())
}

func runQuery(t testing.TB, s *bqfake.Server, cfg string) (int, string, string) {
	t.Helper()
	return runCtx(context.Background(), t, s, `"mode":"query",`+cfg, strings.NewReader(""))
}

func field(name, typ string) *bq.TableFieldSchema {
	return &bq.TableFieldSchema{Name: name, Type: typ}
}

func repeated(f *bq.TableFieldSchema) *bq.TableFieldSchema {
	f.Mode = "REPEATED"
	return f
}

// Every type of the docs' table.
func TestQueryTypes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		field *bq.TableFieldSchema
		val   any
		want  string
	}{
		{"int", field("v", "INTEGER"), "-42", `-42`},
		{"int 2^53", field("v", "INTEGER"), "9007199254740992", `9007199254740992`},
		{"int over 2^53", field("v", "INTEGER"), "9007199254740993", `"9007199254740993"`},
		{"int under -2^53", field("v", "INTEGER"), "-9223372036854775808", `"-9223372036854775808"`},
		{"numeric", field("v", "NUMERIC"), "12345678901234567890.1", `"12345678901234567890.1"`},
		{"numeric whole", field("v", "NUMERIC"), "100", `"100"`},
		{"bignumeric", field("v", "BIGNUMERIC"), "-0.00000000000000000000000000000000000001", `"-0.00000000000000000000000000000000000001"`},
		{"float", field("v", "FLOAT"), "1.5", `1.5`},
		{"float E", field("v", "FLOAT"), "1.0E300", `1e+300`},
		{"nan", field("v", "FLOAT"), "NaN", `"NaN"`},
		{"inf", field("v", "FLOAT"), "Infinity", `"Infinity"`},
		{"-inf", field("v", "FLOAT"), "-Infinity", `"-Infinity"`},
		{"bool", field("v", "BOOLEAN"), "true", `true`},
		{"string", field("v", "STRING"), "a<b>\n\"é", `"a<b>\n\"é"`},
		{"bytes", field("v", "BYTES"), "AP8=", `"AP8="`},
		{"date", field("v", "DATE"), "2026-12-01", `"2026-12-01"`},
		{"time", field("v", "TIME"), "09:05:00", `"09:05:00"`},
		{"time fraction", field("v", "TIME"), "09:05:00.120000", `"09:05:00.12"`},
		{"datetime", field("v", "DATETIME"), "2026-12-01T09:05:07.000001", `"2026-12-01T09:05:07.000001"`},
		{"timestamp", field("v", "TIMESTAMP"), "1764579907250000", `"2025-12-01T09:05:07.25Z"`},
		{"timestamp before 1970", field("v", "TIMESTAMP"), "-1000000", `"1969-12-31T23:59:59Z"`},
		{"json", field("v", "JSON"), "{\"n\": 12345678901234567890,\n\"a\":[1, null]}", `{"n":12345678901234567890,"a":[1,null]}`},
		{"geography", field("v", "GEOGRAPHY"), "POINT(1 2)", `"POINT(1 2)"`},
		{"interval", field("v", "INTERVAL"), "1-2 3 4:5:6", `"1-2 3 4:5:6"`},
		{"range", &bq.TableFieldSchema{Name: "v", Type: "RANGE", RangeElementType: &bq.TableFieldSchemaRangeElementType{Type: "DATE"}},
			"[2026-12-01, UNBOUNDED)", `{"start":"2026-12-01","end":null}`},
		{"null", field("v", "STRING"), nil, `null`},
		{"array", repeated(field("v", "INTEGER")), bqfake.Array("1", "9007199254740993"), `[1,"9007199254740993"]`},
		{"empty array", repeated(field("v", "STRING")), bqfake.Array(), `[]`},
		{"null array", repeated(field("v", "STRING")), nil, `[]`},
		{"struct", &bq.TableFieldSchema{Name: "v", Type: "RECORD", Fields: []*bq.TableFieldSchema{field("z", "DATE"), field("a", "STRING")}},
			bqfake.Struct("2026-12-01", nil), `{"z":"2026-12-01","a":null}`},
		{"array of struct", repeated(&bq.TableFieldSchema{Name: "v", Type: "RECORD", Fields: []*bq.TableFieldSchema{repeated(field("n", "NUMERIC"))}}),
			bqfake.Array(bqfake.Struct(bqfake.Array("1.10"))), `[{"n":["1.1"]}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := bqfake.New(t)
			s.Schema, s.Rows = []*bq.TableFieldSchema{tc.field}, [][]any{{tc.val}}
			code, out, errb := runQuery(t, s, `"query":"SELECT 1"`)
			if want := `{"v":` + tc.want + "}\n"; code != 0 || out != want {
				t.Fatalf("exit %d, stdout %s want %s stderr %s", code, out, want, errb)
			}
			if !json.Valid([]byte(out)) {
				t.Error("not JSON")
			}
		})
	}
}

func TestQueryPagesAndCost(t *testing.T) {
	s := bqfake.New(t)
	s.Schema = []*bq.TableFieldSchema{field("b", "INTEGER"), field("a", "STRING")}
	var want strings.Builder
	for i := range 25 {
		s.Rows = append(s.Rows, []any{fmt.Sprint(i), "x"})
		fmt.Fprintf(&want, "{\"b\":%d,\"a\":\"x\"}\n", i)
	}
	s.PageSize, s.BytesProcessed, s.BytesBilled, s.StatementType, s.Location = 10, 1234, 10485760, "SELECT", "europe-west1"
	code, out, errb := runQuery(t, s, `"query":"SELECT b, a FROM t","location":"europe-west1"`)
	if code != 0 || out != want.String() {
		t.Fatalf("exit %d, stdout %s, stderr %s", code, out, errb)
	}
	if n := s.Count(bqfake.OpResults); n != 4 { // the wait and 3 pages
		t.Errorf("%d requests for results", n)
	}
	job := s.Jobs()[0]
	if want := "bigquery: job my-project:europe-west1." + job.Ref.JobId + ": 1234 bytes processed, 10485760 bytes billed\n"; errb != want {
		t.Errorf("stderr %q, want %q", errb, want)
	}
	q := job.Config.Query
	if q.UseLegacySql == nil || *q.UseLegacySql || q.Query != "SELECT b, a FROM t" || q.MaximumBytesBilled != 0 {
		t.Errorf("query %+v", q)
	}
	if len(s.Cancelled()) != 0 {
		t.Error("a job that ended was cancelled")
	}
}

func TestQueryDuplicateNames(t *testing.T) {
	s := bqfake.New(t)
	s.Schema = []*bq.TableFieldSchema{{Name: "s", Type: "RECORD", Fields: []*bq.TableFieldSchema{field("a", "STRING"), field("a", "STRING")}}}
	code, _, errb := runQuery(t, s, `"query":"SELECT 1"`)
	if code != 1 || !strings.Contains(errb, `two columns or fields named "a"`) {
		t.Fatalf("exit %d, %s", code, errb)
	}
}

func TestQueryWithoutRows(t *testing.T) {
	for typ, affected := range map[string]int64{"DELETE": 7, "UPDATE": 0, "CREATE_TABLE": 0} {
		s := bqfake.New(t)
		s.StatementType, s.Affected = typ, affected
		code, out, errb := runQuery(t, s, `"query":"X"`)
		if code != 0 || out != "" {
			t.Fatalf("exit %d, stdout %q, stderr %s", code, out, errb)
		}
		want := fmt.Sprintf("%d rows affected", affected)
		if got := strings.Contains(errb, want); got != (typ != "CREATE_TABLE") {
			t.Errorf("%s: stderr %s", typ, errb)
		}
	}
}

func TestQueryParams(t *testing.T) {
	s := bqfake.New(t)
	code, _, errb := runQuery(t, s, `"query":"SELECT @s","params":{
		"s":"x","empty":"","i":42,"f":1.50,"b":true,"n":null,"d":{"type":"DATE","value":"2026-12-01"},
		"nd":{"type":"date","value":null},"num":{"type":"NUMERIC","value":1.10},"j":{"type":"JSON","value":{"a": [1]}},
		"as":["a","b"],"mix":[1,2.5],"none":{"type":"ARRAY<INT64>","value":[]},"ad":{"type":"ARRAY<DATE>","value":["2026-12-01"]}}`)
	if code != 0 {
		t.Fatal(errb)
	}
	q := s.Jobs()[0].Raw["query"].(map[string]any)
	got := map[string]string{}
	for _, p := range q["queryParameters"].([]any) {
		m := p.(map[string]any)
		b, err := json.Marshal([]any{m["parameterType"], m["parameterValue"]})
		must(t, err)
		got[m["name"].(string)] = string(b)
	}
	want := map[string]string{
		"s":     `[{"type":"STRING"},{"value":"x"}]`,
		"empty": `[{"type":"STRING"},{"value":""}]`,
		"i":     `[{"type":"INT64"},{"value":"42"}]`,
		"f":     `[{"type":"FLOAT64"},{"value":"1.50"}]`,
		"b":     `[{"type":"BOOL"},{"value":"true"}]`,
		"n":     `[{"type":"STRING"},{"value":null}]`,
		"d":     `[{"type":"DATE"},{"value":"2026-12-01"}]`,
		"nd":    `[{"type":"DATE"},{"value":null}]`,
		"num":   `[{"type":"NUMERIC"},{"value":"1.10"}]`,
		"j":     `[{"type":"JSON"},{"value":"{\"a\":[1]}"}]`,
		"as":    `[{"arrayType":{"type":"STRING"},"type":"ARRAY"},{"arrayValues":[{"value":"a"},{"value":"b"}]}]`,
		"mix":   `[{"arrayType":{"type":"FLOAT64"},"type":"ARRAY"},{"arrayValues":[{"value":"1"},{"value":"2.5"}]}]`,
		"none":  `[{"arrayType":{"type":"INT64"},"type":"ARRAY"},{}]`,
		"ad":    `[{"arrayType":{"type":"DATE"},"type":"ARRAY"},{"arrayValues":[{"value":"2026-12-01"}]}]`,
	}
	if !reflect.DeepEqual(got, want) {
		for k := range want {
			if got[k] != want[k] {
				t.Errorf("%s: %s, want %s", k, got[k], want[k])
			}
		}
	}
	if q["useLegacySql"] != false {
		t.Error("legacy SQL is not off")
	}
}

func TestDryRun(t *testing.T) {
	s := bqfake.New(t)
	s.BytesProcessed, s.BytesBilled = 987654321, 5
	code, out, errb := runQuery(t, s, `"query":"SELECT 1","dryRun":true,"maximumBytesBilled":1`)
	if code != 0 || out != "{\"totalBytesProcessed\":987654321}\n" || errb != "" {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
	if len(s.Jobs()) != 0 || s.Count(bqfake.OpInsert) != 1 || s.Count(bqfake.OpCancel) != 0 {
		t.Error("the query ran")
	}
}

func TestMaximumBytesBilled(t *testing.T) {
	s := bqfake.New(t)
	s.BytesBilled = 20 << 20
	code, out, errb := runQuery(t, s, `"query":"SELECT 1","maximumBytesBilled":10485760`)
	if code != 1 || out != "" || !strings.Contains(errb, "bytesBilledLimitExceeded: Query exceeded limit for bytes billed: 10485760. 20971520") || !strings.Contains(errb, "did not run") {
		t.Fatalf("exit %d, %s", code, errb)
	}
	if got := s.Jobs()[0].Raw["query"].(map[string]any)["maximumBytesBilled"]; got != "10485760" {
		t.Errorf("maximumBytesBilled %v", got)
	}
	if len(s.Cancelled()) != 0 {
		t.Error("a job that ended was cancelled")
	}
}

func runLoad(t testing.TB, s *bqfake.Server, cfg, in string) (int, string, string) {
	t.Helper()
	return runCtx(context.Background(), t, s, `"mode":"load","dataset":"sales","table":"orders"`+cfg, strings.NewReader(in))
}

func TestLoad(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg  string
		want map[string]any
	}{
		"default":  {``, map[string]any{"writeDisposition": "WRITE_APPEND", "createDisposition": "CREATE_NEVER"}},
		"truncate": {`,"writeDisposition":"truncate"`, map[string]any{"writeDisposition": "WRITE_TRUNCATE", "createDisposition": "CREATE_NEVER"}},
		"empty":    {`,"writeDisposition":"empty"`, map[string]any{"writeDisposition": "WRITE_EMPTY", "createDisposition": "CREATE_NEVER"}},
		"autodetect": {`,"createDisposition":"ifNeeded","autodetect":true`,
			map[string]any{"writeDisposition": "WRITE_APPEND", "createDisposition": "CREATE_IF_NEEDED", "autodetect": true}},
		"schema": {`,"createDisposition":"ifNeeded","schema":[{"name":"id","type":"int64","mode":"REQUIRED"},{"name":"tags","type":"STRING","mode":"repeated"},{"name":"at","type":"TIMESTAMP"}]`,
			map[string]any{"writeDisposition": "WRITE_APPEND", "createDisposition": "CREATE_IF_NEEDED", "schema": map[string]any{"fields": []any{
				map[string]any{"name": "id", "type": "INTEGER", "mode": "REQUIRED"},
				map[string]any{"name": "tags", "type": "STRING", "mode": "REPEATED"},
				map[string]any{"name": "at", "type": "TIMESTAMP"}}}}},
		"lenient": {`,"ignoreUnknownValues":true,"maxBadRecords":3`, map[string]any{"writeDisposition": "WRITE_APPEND", "createDisposition": "CREATE_NEVER",
			"ignoreUnknownValues": true, "maxBadRecords": float64(3)}},
	} {
		t.Run(name, func(t *testing.T) {
			s := bqfake.New(t)
			const in = "{\"id\":1}\n{\"id\":2}\n"
			code, out, errb := runLoad(t, s, tc.cfg, in)
			if code != 0 || out != "" || !strings.Contains(errb, "loaded 2 rows into my-project.sales.orders") {
				t.Fatalf("exit %d, stdout %q, stderr %s", code, out, errb)
			}
			jobs := s.Jobs()
			if len(jobs) != 1 || string(jobs[0].Data) != in {
				t.Fatalf("jobs %+v", jobs)
			}
			got := jobs[0].Raw["load"].(map[string]any)
			tc.want["sourceFormat"] = "NEWLINE_DELIMITED_JSON"
			tc.want["destinationTable"] = map[string]any{"projectId": project, "datasetId": "sales", "tableId": "orders"}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("load %v\nwant %v", got, tc.want)
			}
		})
	}
}

// An input larger than one upload request is still one job.
func TestLoadLarge(t *testing.T) {
	s := bqfake.New(t)
	in := strings.Repeat("{\"id\":\""+strings.Repeat("x", 1000)+"\"}\n", 40<<10)
	code, _, errb := runLoad(t, s, ``, in)
	if code != 0 {
		t.Fatal(errb)
	}
	if jobs := s.Jobs(); len(jobs) != 1 || string(jobs[0].Data) != in {
		t.Errorf("%d jobs", len(jobs))
	}
	if n := s.Count(bqfake.OpUpload); n != 4 { // the start and 3 parts of 16 MiB
		t.Errorf("%d upload requests", n)
	}
}

const sentinel = "S3NT1NEL"

func TestLoadErrorsHideValues(t *testing.T) {
	const pre = "Error while reading data, error message: JSON parsing error in row starting at position 17: "
	for msg, want := range map[string]string{
		pre + "Could not convert value to integer. Field: amount; Value: " + sentinel:                                       "cannot be converted to its column's type (column amount, in the row that starts at byte 17",
		pre + "Couldn't convert value to timestamp: Could not parse '" + sentinel + "' as a timestamp. Field: at; Value: x": "column at",
		pre + "Could not convert value 'string_value: \"Field: " + sentinel + "\"' to integer. Field: amount":               "column amount",
		pre + "No such field: colour.":                                           "not a column of the table (ignoreUnknownValues leaves such fields out) (column colour",
		pre + "Bad int64 value: " + sentinel:                                     "a line cannot be read as a row (in the row",
		"JSON table encountered too many errors, giving up. Rows: 1; errors: 1.": "more bad rows than maxBadRecords",
		"Provided Schema does not match Table my-project:sales.orders. Field id has changed type from INTEGER to STRING": "column id: type INTEGER, not STRING",
		sentinel + " is a message of no known form": "not shown here",
	} {
		s := bqfake.New(t)
		s.JobError = &bq.ErrorProto{Reason: "invalid", Message: msg, Location: "Field: other; Value: " + sentinel}
		s.JobErrors = []*bq.ErrorProto{s.JobError, {Reason: "invalid", Message: pre + "Value: " + sentinel, Location: sentinel}}
		code, _, errb := runLoad(t, s, ``, `{"amount":"`+sentinel+`"}`)
		if code != 1 || strings.Contains(errb, sentinel) || !strings.Contains(errb, want) || !strings.Contains(errb, "invalid: ") {
			t.Errorf("%s\nexit %d, stderr %s\nwant %s", msg, code, errb, want)
		}
		if strings.Count(errb, "\n") != 1 {
			t.Errorf("more than one line: %s", errb)
		}
	}
}

func TestLoadBadRecordsLeftOut(t *testing.T) {
	s := bqfake.New(t)
	s.JobErrors = []*bq.ErrorProto{{Reason: "invalid", Message: "JSON parsing error in row starting at position 0: No such field: x; Value: " + sentinel}}
	code, _, errb := runLoad(t, s, `,"maxBadRecords":1`, "{}\n")
	if code != 0 || !strings.Contains(errb, "rows were left out") || strings.Contains(errb, sentinel) {
		t.Fatalf("exit %d, %s", code, errb)
	}
}

func TestQueryErrors(t *testing.T) {
	for msg, want := range map[string]string{
		"Unrecognized name: custmer; Did you mean customer? at [1:8]":            "invalidQuery: Unrecognized name: custmer; Did you mean customer? at [1:8]. ",
		"Syntax error: Unexpected string literal \"" + sentinel + "\" at [1:15]": `Unexpected string literal "…" at [1:15]`,
		"Bad int64 value: " + sentinel:                                           "invalidQuery: Bad int64 value. ",
		"Division by zero: 5 / 0":                                                "invalidQuery: Division by zero. ",
		sentinel:                                                                 "not shown here",
		"Query error: " + sentinel + " at [1:1]":                                 "not shown here",
	} {
		s := bqfake.New(t)
		s.JobError = &bq.ErrorProto{Reason: "invalidQuery", Message: msg}
		code, _, errb := runQuery(t, s, `"query":"SELECT 1"`)
		if code != 1 || strings.Contains(errb, sentinel) || !strings.Contains(errb, want) || !strings.Contains(errb, "job my-project:US.runnel_bigquery_") {
			t.Errorf("%s\nexit %d, stderr %s\nwant %s", msg, code, errb, want)
		}
		// Refused at once, as BigQuery does for wrong SQL.
		s = bqfake.New(t)
		s.Fail(bqfake.OpInsert, 1, 400, "invalidQuery", msg)
		code, _, errb = runQuery(t, s, `"query":"SELECT 1"`)
		if code != 1 || strings.Contains(errb, sentinel) || !strings.Contains(errb, want) || s.Count(bqfake.OpCancel)+s.Count(bqfake.OpGet) != 0 {
			t.Errorf("%s\nexit %d, stderr %s\nwant %s", msg, code, errb, want)
		}
	}
}

func TestErrorHints(t *testing.T) {
	for _, tc := range []struct {
		status int
		reason string
		want   []string
	}{
		{403, "accessDenied", []string{"BigQuery Job User on the project my-project", "BigQuery Data"}},
		{404, "notFound", []string{"location"}},
		{403, "quotaExceeded", []string{"Quotas"}},
		{403, "accessNotConfigured", []string{"Enable the BigQuery API"}},
		{403, "billingNotEnabled", []string{"billing account"}},
		{403, "responseTooLarge", []string{"CREATE TABLE"}},
	} {
		for _, load := range []bool{false, true} {
			s := bqfake.New(t)
			s.Fail(bqfake.OpInsert, 1, tc.status, tc.reason, "Said: my-project:sales.orders")
			s.Fail(bqfake.OpUpload, 1, tc.status, tc.reason, "Said: my-project:sales.orders")
			code, _, errb := runQuery(t, s, `"query":"SELECT 1"`)
			if load {
				code, _, errb = runLoad(t, s, ``, "{}\n")
			}
			if code != 1 || !strings.HasPrefix(errb, "bigquery: "+tc.reason+": Said: my-project:sales.orders. ") {
				t.Errorf("exit %d, %s", code, errb)
			}
			for _, w := range tc.want {
				if !strings.Contains(errb, w) {
					t.Errorf("%s: no %q in %s", tc.reason, w, errb)
				}
			}
		}
	}
}

// SIGTERM cancels the job, so that it is no longer billed.
func TestStopCancels(t *testing.T) {
	for _, cfg := range []string{`"mode":"query","query":"SELECT 1"`, `"mode":"load","dataset":"d","table":"t"`} {
		s := bqfake.New(t)
		s.Hold, s.Location = true, "europe-west1"
		ctx, stop := rill.SignalContext() // as main does
		s.OnJob = func(string) {          // before the job's making is answered
			_ = syscall.Kill(os.Getpid(), syscall.SIGTERM)
			<-ctx.Done()
		}
		begin := time.Now()
		code, out, errb := runCtx(ctx, t, s, cfg, strings.NewReader("{}\n"))
		stop()
		if code != 0 || out != "" || !strings.Contains(errb, "asked BigQuery to cancel job my-project:europe-west1.") {
			t.Errorf("exit %d, stdout %q, stderr %s", code, out, errb)
		}
		if c := s.Cancelled(); len(c) != 1 || c[0] != s.Jobs()[0].Ref.JobId {
			t.Errorf("cancelled %v", c)
		}
		if d := time.Since(begin); d > stopGrace {
			t.Errorf("stopping took %v", d)
		}
	}
}

func TestTimeoutCancels(t *testing.T) {
	for _, cfg := range []string{`"mode":"query","query":"SELECT 1"`, `"mode":"load","dataset":"d","table":"t"`} {
		s := bqfake.New(t)
		s.Hold = true
		code, _, errb := runCtx(context.Background(), t, s, cfg+`,"timeoutMs":300`, strings.NewReader("{}\n"))
		if code != 1 || !strings.Contains(errb, "the job took more than 300 ms (timeoutMs)") || len(s.Cancelled()) != 1 {
			t.Errorf("exit %d, cancelled %v, stderr %s", code, s.Cancelled(), errb)
		}
	}
}

// A load that is stopped while its input goes on makes no job, however much
// was read, and does not wait for the input. timeoutMs has not begun.
func TestStopDuringInput(t *testing.T) {
	for _, n := range []int{1, 20 << 10} {
		s := bqfake.New(t)
		ctx, stop := context.WithCancel(context.Background())
		pr, pw := io.Pipe()
		go func() {
			_, _ = pw.Write([]byte(strings.Repeat("{\"id\":\""+strings.Repeat("x", 1000)+"\"}\n", n)))
			time.Sleep(200 * time.Millisecond)
			stop()
		}()
		code, _, errb := runCtx(ctx, t, s, `"mode":"load","dataset":"d","table":"t","timeoutMs":50`, pr)
		if code != 0 || !strings.Contains(errb, "nothing was loaded") || len(s.Jobs()) != 0 {
			t.Errorf("exit %d, %d jobs, stderr %s", code, len(s.Jobs()), errb)
		}
	}
}

// A job whose making was not answered is found, not made twice.
func TestLostAnswer(t *testing.T) {
	s := bqfake.New(t)
	s.FailAfter(bqfake.OpUpload, 1, 503, "backendError", "lost")
	code, _, errb := runLoad(t, s, ``, "{}\n")
	if code != 0 || len(s.Jobs()) != 1 {
		t.Errorf("load: exit %d, %d jobs, %s", code, len(s.Jobs()), errb)
	}
	s = bqfake.New(t)
	s.FailAfter(bqfake.OpInsert, 1, 503, "backendError", "lost")
	code, _, errb = runQuery(t, s, `"query":"SELECT 1"`)
	if code != 0 || len(s.Jobs()) != 1 {
		t.Errorf("query: exit %d, %d jobs, %s", code, len(s.Jobs()), errb)
	}
	s = bqfake.New(t)
	s.Fail(bqfake.OpUpload, 1, 503, "backendError", "down")
	if code, _, errb = runLoad(t, s, ``, "{}\n"); code != 1 || len(s.Jobs()) != 0 || !strings.Contains(errb, "backendError") {
		t.Errorf("no job: exit %d, %s", code, errb)
	}
}

// Each run has a job ID of its own.
func TestJobIDs(t *testing.T) {
	s := bqfake.New(t)
	for range 2 {
		if code, _, errb := runLoad(t, s, ``, "{}\n"); code != 0 {
			t.Fatal(errb)
		}
	}
	if jobs := s.Jobs(); len(jobs) != 2 {
		t.Errorf("%d jobs", len(jobs))
	}
}

func TestBadConfig(t *testing.T) {
	s := bqfake.New(t)
	const load, query = `"mode":"load","dataset":"d","table":"t"`, `"mode":"query","query":"SELECT 1"`
	for _, tc := range []struct{ cfg, want string }{
		{`{}`, "project is required"},
		{`{"project":"My Project",` + query + `}`, "is not a project ID"},
		{`{"project":"p/../q",` + query + `}`, "is not a project ID"},
		{`{"project":"my-project"}`, "mode is required"},
		{`{"project":"my-project","mode":"copy"}`, "not query or load"},
		{`{"project":"my-project","location":"EU/x",` + query + `}`, "not a location"},
		{`{"project":"my-project","timeoutMs":-1,` + query + `}`, "timeoutMs"},
		{`{"project":"my-project","mode":"query"}`, "query is required"},
		{`{"project":"my-project",` + query + `,"table":"t"}`, "table is not for mode query"},
		{`{"project":"my-project",` + query + `,"maximumBytesBilled":0}`, "at least 1"},
		{`{"project":"my-project",` + query + `,"legacy":true}`, "unknown field"},
		{`{"project":"my-project",` + query + `,"params":{"@a":1}}`, "not a parameter's name"},
		{`{"project":"my-project",` + query + `,"params":{"a":1,"A":1}}`, "given twice"},
		{`{"project":"my-project",` + query + `,"params":{"a":[]}}`, "empty array"},
		{`{"project":"my-project",` + query + `,"params":{"a":[1,"x"]}}`, "one type"},
		{`{"project":"my-project",` + query + `,"params":{"a":[null]}}`, "may not hold null"},
		{`{"project":"my-project",` + query + `,"params":{"a":[[1]]}}`, "an array may hold only"},
		{`{"project":"my-project",` + query + `,"params":{"a":{"b":1}}}`, "STRUCT is not supported"},
		{`{"project":"my-project",` + query + `,"params":{"a":{"type":"DAY","value":1}}}`, `type "DAY"`},
		{`{"project":"my-project",` + query + `,"params":{"a":{"type":"INT64","value":"` + sentinel + `"}}}`, "not an INT64"},
		{`{"project":"my-project",` + query + `,"params":{"a":92233720368547758080}}`, "does not fit INT64"},
		{`{"project":"my-project","mode":"load","dataset":"d"}`, "dataset and table are required"},
		{`{"project":"my-project","mode":"load","dataset":"p.d","table":"t"}`, "not a dataset's name"},
		{`{"project":"my-project","mode":"load","dataset":"d","table":"d.t"}`, "not a table's name"},
		{"{\"project\":\"my-project\",\"mode\":\"load\",\"dataset\":\"d\",\"table\":\"t`; DROP\"}", "not a table's name"},
		{`{"project":"my-project","mode":"load","dataset":"d","table":"` + strings.Repeat("é", 513) + `"}`, "not a table's name"},
		{`{"project":"my-project",` + load + `,"query":"x"}`, "query is not for mode load"},
		{`{"project":"my-project",` + load + `,"dryRun":true}`, "dryRun is not for mode load"},
		{`{"project":"my-project",` + load + `,"writeDisposition":"replace"}`, "writeDisposition"},
		{`{"project":"my-project",` + load + `,"createDisposition":"ifNeeded"}`, "either autodetect"},
		{`{"project":"my-project",` + load + `,"createDisposition":"ifNeeded","autodetect":true,"schema":[{"name":"a","type":"STRING"}]}`, "either autodetect"},
		{`{"project":"my-project",` + load + `,"autodetect":true}`, "for createDisposition ifNeeded"},
		{`{"project":"my-project",` + load + `,"createDisposition":"ifNeeded","schema":[{"name":"a.b","type":"STRING"}]}`, "not a column's name"},
		{`{"project":"my-project",` + load + `,"createDisposition":"ifNeeded","schema":[{"name":"a","type":"RECORD"}]}`, "not a type of schema"},
		{`{"project":"my-project",` + load + `,"createDisposition":"ifNeeded","schema":[{"name":"a","type":"DATE","mode":"MANY"}]}`, "mode"},
		{`{"project":"my-project",` + load + `,"createDisposition":"ifNeeded","schema":[{"name":"a","type":"DATE"},{"name":"A","type":"DATE"}]}`, "given twice"},
		{`{"project":"my-project",` + load + `,"maxBadRecords":-1}`, "maxBadRecords"},
	} {
		var out, errb rilltest.Buffer
		code := run(context.Background(), fakeOptions(t, s, tc.cfg), strings.NewReader("{}\n"), &out, &errb)
		if e := errb.String(); code != 1 || !strings.Contains(e, tc.want) || strings.Contains(e, sentinel) {
			t.Errorf("%s: exit %d, %s", tc.cfg, code, e)
		}
	}
	if s.Count(bqfake.OpInsert)+s.Count(bqfake.OpUpload) != 0 {
		t.Error("a request was sent for a bad config")
	}
}

func TestGoodNames(t *testing.T) {
	for _, table := range []string{"orders", "Bestellungen 2026", "замовлення-1", "orders$20261224"} {
		cfg := config{Project: "example.com:my-project", Mode: modeLoad, Dataset: "sales_1", Table: table}
		if err := cfg.check(); err != nil {
			t.Error(err)
		}
	}
	if !slices.Contains(paramTypes, "DATE") || columnTypes["INT64"] != "INTEGER" {
		t.Error("types")
	}
}

// clean fails if stderr has anything of a request's URL, or the sentinel.
func clean(t *testing.T, s *bqfake.Server, code int, errb, want string) {
	t.Helper()
	if code != 1 || !strings.Contains(errb, want) {
		t.Errorf("exit %d, stderr %s\nwant %s", code, errb, want)
	}
	for _, bad := range []string{"upload_id", "uploadType", "?", "alt=json", "://", "/bigquery/v2", "projects/", strings.TrimPrefix(s.Endpoint(), "http://")[:9], sentinel} {
		if strings.Contains(errb, bad) {
			t.Errorf("stderr has %q: %s", bad, errb)
		}
	}
}

// An upload whose connection breaks does not log its URL, whose upload_id
// lets its holder go on with the upload.
func TestBrokenUpload(t *testing.T) {
	line := "{\"id\":\"" + strings.Repeat("x", 1000) + "\"}\n"
	for name, n := range map[string]int{"multipart": 1, "resumable": 20 << 10} {
		t.Run(name, func(t *testing.T) {
			s := bqfake.New(t)
			var broken atomic.Int32
			s.Break = func(r *http.Request) bool {
				q := r.URL.Query()
				if q.Get("upload_id") == "" && q.Get("uploadType") != "multipart" {
					return false
				}
				broken.Add(1)
				return true
			}
			code, _, errb := runLoad(t, s, ``, strings.Repeat(line, n))
			clean(t, s, code, errb, "the connection to BigQuery broke off")
			if broken.Load() == 0 || len(s.Jobs()) != 0 {
				t.Errorf("%d broken, %d jobs", broken.Load(), len(s.Jobs()))
			}
		})
	}
}

type failingTransport struct{ err error }

func (f failingTransport) RoundTrip(*http.Request) (*http.Response, error) { return nil, f.err }

func TestRequestErrors(t *testing.T) {
	const noToken = "the node's Google credential could not produce a token: "
	for name, tc := range map[string]struct {
		err  error
		want string
	}{
		"token answer": {&auth.Error{Response: &http.Response{StatusCode: 500}, Body: []byte(sentinel)}, noToken + "see the node's log"},
		"oauth2": {&oauth2.RetrieveError{Response: &http.Response{Status: "400"}, Body: []byte(sentinel), ErrorCode: "invalid_grant",
			ErrorDescription: "reauth related error (invalid_rapt) " + sentinel}, noToken + "it has expired"},
		"live":    {fmt.Errorf(`auth: "invalid_grant" "reauth related error (invalid_rapt)" "https://support.google.com/%s"`, sentinel), noToken + "it has expired"},
		"scope":   {errors.New(`auth: "invalid_scope" "` + sentinel + `"`), noToken + "it does not allow the scope"},
		"none":    {errors.New("credentials: could not find default credentials. See https://cloud.google.com/" + sentinel), noToken + "the node has no Google credential; it needs credentials: {gcp: <name>}"},
		"unknown": {errors.New(sentinel), "request to BigQuery failed (*errors.errorString)"},
		"dns":     {&net.DNSError{Name: sentinel, Err: "no such host"}, "host name could not be looked up"},
	} {
		t.Run(name, func(t *testing.T) {
			s := bqfake.New(t)
			var out, errb rilltest.Buffer
			o := fakeOptions(t, s, `{"project":"my-project","mode":"load","dataset":"d","table":"t"}`)
			// Every request fails, and the client wraps the error with its URL.
			o.http = &http.Client{Transport: failingTransport{tc.err}}
			code := run(context.Background(), o, strings.NewReader("{}\n"), &out, &errb)
			// The scope is an address, but not the request's.
			clean(t, s, code, strings.ReplaceAll(errb.String(), "https://www.googleapis.com/auth/bigquery", "SCOPE"), tc.want)
		})
	}
}

func TestConnectionRefused(t *testing.T) {
	s := bqfake.New(t)
	gone := httptest.NewServer(nil)
	gone.Close()
	var out, errb rilltest.Buffer
	o := fakeOptions(t, s, `{"project":"my-project","mode":"load","dataset":"d","table":"t"}`)
	o.endpoint = gone.URL + "/bigquery/v2/"
	code := run(context.Background(), o, strings.NewReader("{}\n"), &out, &errb)
	clean(t, s, code, errb.String(), "the connection to BigQuery failed: connection refused")
}

func TestInputError(t *testing.T) {
	s := bqfake.New(t)
	code, _, errb := runCtx(context.Background(), t, s, `"mode":"load","dataset":"d","table":"t"`, iotest.ErrReader(errors.New("disk on fire")))
	if code != 1 || !strings.Contains(errb, "reading stdin: disk on fire") || len(s.Jobs()) != 0 {
		t.Errorf("exit %d, %d jobs, %s", code, len(s.Jobs()), errb)
	}
}
