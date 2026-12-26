//go:build bigquery_integration

package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"

	"runnel.stream/runnel/rills/internal/rilltest"
)

// TestRealBigQuery runs the rill on a real dataset, with the machine's
// application default credentials:
//
//	cd rills/bigquery && RUNNEL_BQ_TEST_PROJECT=my-project RUNNEL_BQ_TEST_DATASET=scratch \
//	  go test -tags bigquery_integration -run TestRealBigQuery -count=1 -v .
//
// It makes one table of a few rows, runnel_bqtest_…, and drops it at the end.
// Its queries are billed for at most 10 MB each. RUNNEL_BQ_TEST_LOCATION is
// the dataset's location, needed outside US and EU, and for the part that
// loads again under one RUNNEL_WORK_ID, which is left out without it. Run it
// too as a service account with no more roles than the docs ask for: what
// BigQuery answers about a job that is not there may depend on them.
func TestRealBigQuery(t *testing.T) {
	proj, dataset := os.Getenv("RUNNEL_BQ_TEST_PROJECT"), os.Getenv("RUNNEL_BQ_TEST_DATASET")
	if proj == "" || dataset == "" {
		t.Skip("RUNNEL_BQ_TEST_PROJECT and RUNNEL_BQ_TEST_DATASET are not both set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	base := fmt.Sprintf(`"project":%q,`, proj)
	if loc := os.Getenv("RUNNEL_BQ_TEST_LOCATION"); loc != "" {
		base += fmt.Sprintf(`"location":%q,`, loc)
	}
	rill := func(cfg, in string) (int, string, string) {
		t.Helper()
		var out, errb rilltest.Buffer
		code := run(ctx, options{configPath: rilltest.Config(t, `{`+base+cfg+`}`), limits: defaultLimits}, strings.NewReader(in), &out, &errb)
		t.Logf("exit %d, stderr %s", code, errb.String())
		return code, out.String(), errb.String()
	}

	table := fmt.Sprintf("runnel_bqtest_%d", time.Now().UnixNano())
	safe := &config{Project: proj, Dataset: dataset, Mode: modeLoad} // for errors that are safe to log
	client, err := bigquery.NewClient(ctx, proj)
	if err != nil {
		t.Fatal(safe.explain(err, ""))
	}
	t.Cleanup(func() {
		defer client.Close()
		dctx, dcancel := context.WithTimeout(context.Background(), time.Minute)
		defer dcancel()
		// Not there when the load failed.
		if err := client.Dataset(dataset).Table(table).Delete(dctx); err != nil && !strings.Contains(err.Error(), "notFound") {
			t.Errorf("table %s.%s.%s was NOT dropped: %v", proj, dataset, table, safe.explain(err, ""))
		}
	})

	load := fmt.Sprintf(`"mode":"load","dataset":%q,"table":%q`, dataset, table)
	const schema = `,"createDisposition":"ifNeeded","schema":[
		{"name":"id","type":"INT64","mode":"REQUIRED"},{"name":"big","type":"INT64"},{"name":"num","type":"NUMERIC"},
		{"name":"bignum","type":"BIGNUMERIC"},{"name":"f","type":"FLOAT64"},{"name":"b","type":"BOOL"},{"name":"s","type":"STRING"},
		{"name":"raw","type":"BYTES"},{"name":"d","type":"DATE"},{"name":"t","type":"TIME"},{"name":"dt","type":"DATETIME"},
		{"name":"ts","type":"TIMESTAMP"},{"name":"j","type":"JSON"},{"name":"g","type":"GEOGRAPHY"},{"name":"tags","type":"STRING","mode":"REPEATED"}]`
	const rows = `{"id":1,"big":"9007199254740993","num":"12.5","bignum":"0.00000000000000000000000000000000000001","f":1.5,"b":true,"s":"é <b>","raw":"AP8=","d":"2026-12-01","t":"09:05:00.12","dt":"2026-12-01T09:05:00","ts":"2026-12-01T09:05:07.25Z","j":{"a":[1,null]},"g":"POINT(1 2)","tags":["x","y"]}
{"id":2,"big":null,"num":null,"bignum":null,"f":null,"b":null,"s":null,"raw":null,"d":null,"t":null,"dt":null,"ts":null,"j":null,"g":null,"tags":[]}
`
	if code, _, errb := rill(load+schema, rows); code != 0 || !strings.Contains(errb, "loaded 2 rows") {
		t.Fatal("load failed")
	}

	const tenMB = `,"maximumBytesBilled":10485760`
	from := fmt.Sprintf("FROM `%s.%s.%s`", proj, dataset, table)
	query := func(sql string) string { return fmt.Sprintf(`"mode":"query","query":%q`, sql) }
	code, out, errb := rill(query("SELECT * "+from+" ORDER BY id")+tenMB, "")
	if code != 0 || !strings.Contains(errb, "bytes billed") {
		t.Fatal("query failed")
	}
	if out != rows {
		t.Errorf("rows\n%swant\n%s", out, rows)
	}

	// No table: billed nothing.
	code, out, _ = rill(query("SELECT @d AS d, (SELECT COUNT(*) FROM UNNEST(@none)) AS none, @n IS NULL AS n, STRUCT(1 AS a, [2] AS b) AS s, CAST('nan' AS FLOAT64) AS f")+
		tenMB+`,"params":{"d":{"type":"DATE","value":"2026-12-01"},"none":{"type":"ARRAY<INT64>","value":[]},"n":null}`, "")
	if want := `{"d":"2026-12-01","none":0,"n":true,"s":{"a":1,"b":[2]},"f":"NaN"}` + "\n"; code != 0 || out != want {
		t.Errorf("params: exit %d, %s want %s", code, out, want)
	}

	code, out, _ = rill(query("SELECT * "+from)+`,"dryRun":true`, "")
	if code != 0 || !strings.HasPrefix(out, `{"totalBytesProcessed":`) || out == "{\"totalBytesProcessed\":0}\n" {
		t.Errorf("dry run: exit %d, %q", code, out)
	}

	// Another text than before, so that no cached result answers it.
	code, out, errb = rill(query("SELECT id, s "+from+" WHERE id > 0")+`,"maximumBytesBilled":1`, "")
	if code != 1 || out != "" || !strings.Contains(errb, "bytesBilledLimitExceeded") {
		t.Errorf("a limit of 1 byte: exit %d, stdout %q", code, out)
	}

	const secret = "S3NT1NEL"
	code, _, errb = rill(load, `{"id":"`+secret+`"}`+"\n")
	if code != 1 || strings.Contains(errb, secret) || !strings.Contains(errb, "invalid") {
		t.Errorf("a bad row: exit %d", code)
	}

	t.Run("started again", func(t *testing.T) {
		if os.Getenv("RUNNEL_BQ_TEST_LOCATION") == "" {
			t.Skip("RUNNEL_BQ_TEST_LOCATION is not set")
		}
		count := func(id int) string {
			t.Helper()
			code, out, _ := rill(query(fmt.Sprintf("SELECT COUNT(*) AS n %s WHERE id = %d", from, id))+tenMB, "")
			if code != 0 {
				t.Fatal("counting failed")
			}
			return strings.TrimSpace(out)
		}
		work := fmt.Sprintf("bqtest-%d_load", time.Now().UnixNano())

		t.Setenv(envWorkID, work)
		code, _, errb := rill(load, `{"id":10}`+"\n")
		if code != 0 || !strings.Contains(errb, work+"_0: loaded 1 rows") {
			t.Fatal("the first load failed")
		}
		code, _, errb = rill(load, `{"id":10}`+"\n")
		if code != 0 || !strings.Contains(errb, work+"_0"+skipped) {
			t.Error("the second load was not left out")
		}
		if n := count(10); n != `{"n":1}` {
			t.Errorf("after two loads of one work: %s", n)
		}

		// The ID of a failed job is taken: the next attempt has another.
		work += "2"
		t.Setenv(envWorkID, work)
		if code, _, _ := rill(load+`,"maxBadRecords":0`, `{"id":11}`+"\n"+`{"id":"no number"}`+"\n"); code != 1 {
			t.Errorf("a bad row: exit %d", code)
		}
		code, _, errb = rill(load, `{"id":11}`+"\n")
		if code != 0 || !strings.Contains(errb, work+"_1: loaded 1 rows") {
			t.Error("the load after a failed one did not succeed as number 1")
		}
		if n := count(11); n != `{"n":1}` {
			t.Errorf("after a failed and a good load: %s", n)
		}
	})
}
