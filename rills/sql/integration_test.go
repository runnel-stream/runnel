//go:build sqlrill_integration

package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"

	"runnel.stream/runnel/rills/internal/rilltest"
)

// The tests here run the rill against real databases, which they make and
// drop tables named runnel_sqltest_… in:
//
//	RUNNEL_SQL_TEST_POSTGRES_DSN=postgres://… RUNNEL_SQL_TEST_MYSQL_DSN='user:password@tcp(…)/…' \
//	  RUNNEL_SQL_TEST_SQLSERVER_DSN='sqlserver://user:password@…:1433?database=…' \
//	  go test -tags sqlrill_integration ./rills/sql
//
// They connect with tls disable (SQL Server: require), or as the DSN asks.
// With RUNNEL_SQL_TEST_POSTGRES_CA, RUNNEL_SQL_TEST_MYSQL_CA or
// RUNNEL_SQL_TEST_SQLSERVER_CA, the path of a PEM file, they also connect with verify-full: the server then has TLS with a
// certificate of that authority for the DSN's host, and the DSN leaves out
// sslmode, tls and encrypt.

type target struct {
	t      *testing.T
	driver string
	dsn    string
}

func targetOf(t *testing.T, driver, env string) target {
	t.Helper()
	dsn := os.Getenv(env)
	if dsn == "" {
		t.Skipf("%s is not set", env)
	}
	return target{t, driver, dsn}
}

func (g target) runAs(ctx context.Context, file, value, conn, cfg string, in io.Reader) (int, string, string) {
	g.t.Helper()
	if g.driver == driverSQLServer { // it always has TLS, with a certificate of its own making
		return g.runWith(ctx, map[string]string{file: value, "db/allowUnverifiedTLS": "true", "db/hosts": "*"}, `"tls":"require",`+conn+cfg, in)
	}
	return g.runWith(ctx, map[string]string{file: value, "db/allowPlaintext": "true", "db/hosts": "*"}, `"tls":"disable",`+conn+cfg, in)
}

func (g target) runWith(ctx context.Context, files map[string]string, cfg string, in io.Reader) (int, string, string) {
	g.t.Helper()
	var out, errb bytes.Buffer
	code := run(ctx, options{open: realDrivers,
		configPath:     rilltest.Config(g.t, fmt.Sprintf(`{"driver":%q,"credential":"db",%s}`, g.driver, cfg)),
		credentialsDir: creds(g.t, files)}, in, &out, &errb)
	return code, out.String(), errb.String()
}

func (g target) run(cfg, in string) (int, string, string) {
	g.t.Helper()
	return g.runAs(context.Background(), "db/dsn", g.dsn, "", cfg, strings.NewReader(in))
}

// must runs cfg, which must succeed, and returns its output.
func (g target) must(cfg, in string) string {
	g.t.Helper()
	code, out, errb := g.run(cfg, in)
	if code != 0 {
		g.t.Fatalf("%s: exit %d: %s", cfg, code, errb)
	}
	return out
}

func (g target) sql(stmt string) string {
	g.t.Helper()
	return g.must(`"mode":"query","query":`+strconv.Quote(stmt), "")
}

// table makes a table that is dropped after the test.
func (g target) table(name, columns string) {
	g.t.Helper()
	g.sql("DROP TABLE IF EXISTS " + name)
	g.sql("CREATE TABLE " + name + " (" + columns + ")")
	g.t.Cleanup(func() { g.run(`"mode":"query","query":"DROP TABLE IF EXISTS `+name+`"`, "") })
}

func (g target) want(got, want string) {
	g.t.Helper()
	if got != want {
		g.t.Errorf("got\n%s\nwant\n%s", got, want)
	}
}

func TestPostgres(t *testing.T) {
	g := targetOf(t, driverPostgres, "RUNNEL_SQL_TEST_POSTGRES_DSN")
	g.table("runnel_sqltest_types", `id bigint PRIMARY KEY, f float8, n numeric, b boolean, t text, ts timestamp, tz timestamptz,
		d date, raw bytea, j json, jb jsonb, u uuid, ia int[], ta text[][], iv interval, x point`)
	g.table("runnel_sqltest_copy", "LIKE runnel_sqltest_types INCLUDING ALL")
	row := `{"id":"9007199254740993","f":1.5e+20,"n":"12345678901234567890.10","b":true,"t":"a\"<é","ts":"2026-12-24T10:00:00.5Z","tz":"2026-12-24T08:00:00Z",` +
		`"d":"2026-12-24","raw":"AP8=","j":{"b": 1,"a":[]},"jb":"x","u":"0192d3a4-0000-7000-8000-000000000001","ia":[1,null],"ta":[["a","b,\""],["","NULL"]],"iv":"1 day 02:00:00","x":"(1,2)"}`
	g.must(`"mode":"write","table":"runnel_sqltest_types"`, row+"\n"+`{"id":2}`)
	out := g.sql("SELECT * FROM runnel_sqltest_types ORDER BY id DESC")
	nulls := `{"id":2,"f":null,"n":null,"b":null,"t":null,"ts":null,"tz":null,"d":null,"raw":null,"j":null,"jb":null,"u":null,"ia":null,"ta":null,"iv":null,"x":null}`
	g.want(out, strings.Replace(row, `"b": 1`, `"b":1`, 1)+"\n"+nulls+"\n")
	// What query writes, write takes back.
	g.must(`"mode":"write","table":"public.runnel_sqltest_copy"`, out)
	g.want(g.sql("SELECT * FROM runnel_sqltest_copy ORDER BY id DESC"), out)

	g.want(g.must(`"mode":"query","query":"SELECT $1::int + 1 AS a, $2::text AS b","params":[1, null]`, ""), `{"a":2,"b":null}`+"\n")
	g.want(g.must(`"mode":"lookup","query":"SELECT id FROM runnel_sqltest_types WHERE id = ANY($1) ORDER BY id","args":["ids"],"emit":"merged"`,
		`{"k":1,"ids":[2,3]}`+"\n"+`{"k":2,"ids":[]}`), `{"k":1,"ids":[2,3],"id":2}`+"\n")
	testWrite(g, "database error 23505: duplicate key value violates unique constraint", "line 4: ")
	testErrors(g, "SELECT 'secretvalue'::int", "database error 22P02")
	testValuesHidden(g, map[string]string{"cast": "22P02", "range": "22003", "duplicate": "23505", "long": "22001", "date": "22007"})
	for cfg, want := range map[string]string{
		`"query":"SELECT $1::int AS a","params":["SENTINEL"]`:                                           "22P02",
		`"query":"SELECT $1::int[] AS a","params":[["SENTINEL\"'x\n",null]]`:                            "22P02",
		`"query":"SELECT $1::int4 + $2::int4 AS a","params":["42424242420",null]`:                       "22003",
		`"query":"SELECT to_date($1, 'YYYY') AS a","params":["SENTINEL"]`:                               "22007",
		`"query":"SELECT $1::json AS a","params":[{"a":1}]`:                                             "",
		`"query":"SELECT ($1::text)::json AS a","params":["{SENTINEL"]`:                                 "22P02",
		`"query":"DO $$BEGIN RAISE EXCEPTION 'no SENTINEL'; END$$"`:                                     "P0001",
		`"query":"DO $$BEGIN RAISE unique_violation USING MESSAGE='SENTINEL', TABLE='SENTINEL'; END$$"`: "23505",
		`"query":"SELECT setval('runnel_sqltest_seq', $1::bigint) AS a","params":[4242424242]`:          "42P01",
		`"query":"SELECT convert_from(decode('53454e54494e454cff', 'hex'), 'UTF8') AS a"`:               "22021",
	} {
		wantHidden(g, `"mode":"query",`+cfg, "", want)
	}
	testVerifyFull(g, "RUNNEL_SQL_TEST_POSTGRES_CA")
	testStop(g, "SELECT pg_sleep(30)")

	pc, err := pgconn.ParseConfig(g.dsn)
	if err != nil {
		t.Fatal(err)
	}
	testPassword(g, pc.Host, int(pc.Port), pc.Database, pc.User, pc.Password, "SELECT current_user::text AS u")

	// The server stops the statement of a node that was stopped.
	time.Sleep(200 * time.Millisecond)
	g.want(g.sql("SELECT count(*) AS n FROM pg_stat_activity WHERE query LIKE 'SELECT pg_sleep%' AND state = 'active'"), `{"n":0}`+"\n")
}

func TestMySQL(t *testing.T) {
	g := targetOf(t, driverMySQL, "RUNNEL_SQL_TEST_MYSQL_DSN")
	g.table("runnel_sqltest_types", `id bigint unsigned PRIMARY KEY, f double, n decimal(30,2), b boolean, t text, dt datetime(1), ts timestamp NULL,
		d date, tm time, raw blob, vb varbinary(9), j json, e enum('p','q'), bi bit(9), y year`)
	g.table("runnel_sqltest_copy", `id bigint unsigned PRIMARY KEY, f double, n decimal(30,2), b boolean, t text, dt datetime(1), ts timestamp NULL,
		d date, tm time, raw blob, vb varbinary(9), j json, e enum('p','q'), bi bit(9), y year`)
	row := `{"id":"18446744073709551615","f":1.5e+20,"n":"12345678901234567890.10","b":1,"t":"a\"<é","dt":"2026-12-24T10:00:00.5Z","ts":"2026-12-24T08:00:00Z",` +
		`"d":"2026-12-24","tm":"-10:00:00","raw":"AP8=","vb":"AA==","j":{"a":[],"b":1},"e":"q","bi":258,"y":2026}`
	g.must(`"mode":"write","table":"runnel_sqltest_types"`, row+"\n"+`{"id":2}`)
	out := g.sql("SELECT * FROM runnel_sqltest_types ORDER BY id DESC")
	nulls := `{"id":2,"f":null,"n":null,"b":null,"t":null,"dt":null,"ts":null,"d":null,"tm":null,"raw":null,"vb":null,"j":null,"e":null,"bi":null,"y":null}`
	// (On MariaDB j comes as a string: its JSON is a text type.)
	g.want(out, row+"\n"+nulls+"\n")
	g.must(`"mode":"write","table":"runnel_sqltest_copy"`, out)
	g.want(g.sql("SELECT * FROM runnel_sqltest_copy ORDER BY id DESC"), out)

	g.want(g.must(`"mode":"query","query":"SELECT CAST(? AS SIGNED) + 1 AS a, ? AS b","params":[1, null]`, ""), `{"a":2,"b":null}`+"\n")
	g.want(g.must(`"mode":"lookup","query":"SELECT id FROM runnel_sqltest_types WHERE id = ?","args":["k.id"],"emit":"merged"`,
		`{"k":{"id":2}}`+"\n"+`{"k":{"id":3}}`), `{"k":{"id":2},"id":2}`+"\n")
	testWrite(g, "database error 1062 (23000): Duplicate entry '…'", "lines 3 to 4: ")
	testErrors(g, "SELECT * FROM runnel_sqltest_none", "database error 1146")
	testValuesHidden(g, map[string]string{"cast": "1366", "range": "1264", "duplicate": "1062", "long": "1406", "date": "1292"})
	testVerifyFull(g, "RUNNEL_SQL_TEST_MYSQL_CA")
	testStop(g, "SELECT SLEEP(30)")

	mc, err := mysqldriver.ParseDSN(g.dsn)
	if err != nil {
		t.Fatal(err)
	}
	host, p, err := net.SplitHostPort(mc.Addr)
	if err != nil {
		t.Skipf("the DSN's address %s is not host:port", mc.Addr)
	}
	port, _ := strconv.Atoi(p)
	testPassword(g, host, port, mc.DBName, mc.User, mc.Passwd, "SELECT 1 AS u")
}

func TestSQLServer(t *testing.T) {
	g := targetOf(t, driverSQLServer, "RUNNEL_SQL_TEST_SQLSERVER_DSN")
	const columns = `id bigint PRIMARY KEY, b bit, ti tinyint, si smallint, i int, n decimal(38,10), mo money, sm smallmoney, r real, f float,
		c char(3), v varchar(20), nc nchar(3), nv nvarchar(20), tx text, nt ntext, x xml, u uniqueidentifier, d date, tm time, dt datetime, d2 datetime2,
		sd smalldatetime, dto datetimeoffset, bi binary(2), vb varbinary(max), im image`
	g.table("runnel_sqltest_types", columns)
	g.table("runnel_sqltest_copy", columns)
	row := `{"id":"9007199254740993","b":true,"ti":255,"si":-32768,"i":2147483647,"n":"1234567890123456789012345678.0123456789","mo":"922337203685477.5807","sm":"-214748.3648",` +
		`"r":0.1,"f":1.5e+30,"c":"a  ","v":"a\"<é","nc":"é  ","nv":"日本 '","tx":"long é","nt":"日本","x":"<a>é</a>","u":"0192d3a4-1b2c-7def-8123-456789abcdef",` +
		`"d":"2026-12-24","tm":"10:00:00.1234567","dt":"2026-12-24T10:00:00.5Z","d2":"2026-12-24T10:00:00.1234567Z","sd":"2026-12-24T10:01:00Z",` +
		`"dto":"2026-12-24T08:00:00.1234567Z","bi":"AP8=","vb":"AP8A","im":"AA=="}`
	g.must(`"mode":"write","table":"runnel_sqltest_types"`, row+"\n"+`{"id":2}`+"\n"+`{"id":3,"n":1.5e2,"mo":1.25,"dto":"2026-12-24T10:00:00+02:00","dt":"2026-12-24","v":5,"b":1,"nv":"","vb":""}`)
	out := g.sql("SELECT * FROM runnel_sqltest_types WHERE id <> 3 ORDER BY id DESC")
	nulls := `{"id":2`
	for _, c := range strings.Fields("b ti si i n mo sm r f c v nc nv tx nt x u d tm dt d2 sd dto bi vb im") {
		nulls += `,"` + c + `":null`
	}
	g.want(out, row+"\n"+nulls+"}\n")
	g.want(g.sql("SELECT n, mo, dto, dt, v, b, nv, vb FROM runnel_sqltest_types WHERE id = 3"),
		`{"n":"150.0000000000","mo":"1.2500","dto":"2026-12-24T08:00:00Z","dt":"2026-12-24T00:00:00Z","v":"5","b":true,"nv":"","vb":""}`+"\n")
	// What query writes, write takes back.
	g.must(`"mode":"write","table":"dbo.runnel_sqltest_copy"`, out)
	g.want(g.sql("SELECT * FROM runnel_sqltest_copy ORDER BY id DESC"), out)
	g.must(`"mode":"write","table":"runnel_sqltest_copy","onConflict":"update","keyColumns":["id"]`, out)
	g.want(g.sql("SELECT * FROM runnel_sqltest_copy ORDER BY id DESC"), out)
	g.want(g.sql("SELECT CAST(1 AS rowversion) AS rv, CAST('/1/' AS hierarchyid) AS h, CAST(5 AS sql_variant) AS a, CAST(N'x' AS sql_variant) AS s"),
		`{"rv":"AAAAAAAAAAE=","h":"WA==","a":5,"s":"x"}`+"\n")

	g.want(g.must(`"mode":"query","query":"SELECT @p1 + 1 AS a, @p2 AS b, @p3 AS c","params":[1, null, "é"]`, ""), `{"a":2,"b":null,"c":"é"}`+"\n")
	g.want(g.must(`"mode":"lookup","query":"SELECT id FROM runnel_sqltest_types WHERE id IN (SELECT CAST(value AS bigint) FROM OPENJSON(@p1)) ORDER BY id","args":["ids"],"emit":"merged"`,
		`{"k":1,"ids":[2,4]}`+"\n"+`{"k":2,"ids":[]}`), `{"k":1,"ids":[2,4],"id":2}`+"\n")
	testWrite(g, "database error 2627: Violation of PRIMARY KEY constraint '…'", "lines 3 to 4: ")
	testErrors(g, "SELECT CAST('secretvalue' AS int) AS a", "database error 245")
	testValuesHidden(g, map[string]string{"cast": "245", "range": "8115", "duplicate": "2627", "long": "2628", "date": "241"})
	for cfg, want := range map[string]string{
		`"query":"SELECT CAST(@p1 AS int) AS a","params":["SENTINEL"]`:            "245",
		`"query":"SELECT CAST(@p1 AS decimal(5,2)) AS a","params":["SENTINEL"]`:   "8114",
		`"query":"SELECT value AS a FROM OPENJSON(@p1)","params":["SENTINEL"]`:    "13609",
		`"query":"THROW 51000, 'no SENTINEL', 1"`:                                 "51000",
		`"query":"RAISERROR('no SENTINEL', 16, 1)"`:                               "50000",
		`"query":"SELECT * FROM runnel_sqltest_none WHERE a = @p1","params":[""]`: "208",
	} {
		wantHidden(g, `"mode":"query",`+cfg, "", want)
	}
	for cfg, want := range map[string]string{
		`"mode":"query","query":"SELECT 1"`:                  "column 1 of the result has no name: name it with AS",
		`"mode":"query","query":"SELECT @p1 AS a, @p2 AS b"`: "the query has 2 placeholders and is given 0 values",
		`"mode":"write","table":"runnel_sqltest_types","onConflict":"update","keyColumns":["id"],"columns":["id","b"]`: "line 1: the key column id is null",
	} {
		if code, _, errb := g.run(cfg, `{"b":true}`); code != 1 || !strings.Contains(errb, want) {
			t.Errorf("%s: exit %d: %s", cfg, code, errb)
		}
	}
	testSQLServerBatches(g)
	testVerifyFull(g, "RUNNEL_SQL_TEST_SQLSERVER_CA")
	testStop(g, "WAITFOR DELAY '00:00:30'")

	mc, err := sqlserverConfig(&config{Credential: "db", TLS: tlsRequire}, secrets{dsn: g.dsn, allowUnverifiedTLS: true})
	if err != nil {
		t.Fatal(err)
	}
	database := mc.Database
	if database == "" {
		database = "master"
	}
	testPassword(g, mc.Host, int(mc.Port), database, mc.User, mc.Password, "SELECT 1 AS u")
	conn := fmt.Sprintf(`"host":%q,"port":%d,"database":%q,"user":%q,"mode":"query","query":"SELECT 1 AS u",`, mc.Host, mc.Port, database, mc.User)
	for name, tc := range map[string]struct{ key, value, tls, want string }{
		"not in hosts": {"db/hosts", "db.test", tlsRequire, "is not one of those the credential db is for (its key hosts): no connection was made"},
		"plain text":   {"db/hosts", "*", tlsDisable, "tls disable sends the login over a connection anyone in the network path can read"},
		"verify-full":  {"db/hosts", "*", tlsVerifyFull, "certificate was not trusted"},
	} {
		if tc.tls == tlsVerifyFull && os.Getenv("RUNNEL_SQL_TEST_SQLSERVER_CA") == "" && net.ParseIP(mc.Host) == nil && mc.Host != "localhost" {
			continue // it may have a certificate of a public authority
		}
		files := map[string]string{"db/password": mc.Password, "db/allowUnverifiedTLS": "true", tc.key: tc.value}
		if code, _, errb := g.runWith(context.Background(), files, conn+fmt.Sprintf(`"tls":%q`, tc.tls), nil); code != 1 || !strings.Contains(errb, tc.want) {
			t.Errorf("%s: exit %d: %s", name, code, errb)
		}
	}
}

// testSQLServerBatches writes batches that need several statements.
func testSQLServerBatches(g target) {
	g.t.Helper()
	g.table("runnel_sqltest_many", "k varchar(20) PRIMARY KEY, v nvarchar(20), w int")
	const count = "SELECT COUNT(*) AS n, SUM(w) AS w FROM runnel_sqltest_many"
	rows := func(n, w int) string {
		var b strings.Builder
		for i := range n {
			fmt.Fprintf(&b, `{"k":"k%d","v":"é%d","w":%d}`+"\n", i, i, w)
		}
		return b.String()
	}
	write := `"mode":"write","table":"runnel_sqltest_many","batchSize":5000`
	// 3 columns, 699 rows a statement: the third one fails, and takes the
	// others back with it.
	code, _, errb := g.run(write, rows(1500, 1)+`{"k":"k0","v":"SENTINEL","w":1}`)
	if code != 1 || !strings.Contains(errb, "lines 1399 to 1501: database error 2627") || strings.Contains(errb, "SENTINEL") {
		g.t.Errorf("exit %d: %s", code, errb)
	}
	g.want(g.sql("SELECT COUNT(*) AS n FROM runnel_sqltest_many"), `{"n":0}`+"\n")
	g.must(write, rows(3000, 1))
	g.want(g.sql(count), `{"n":3000,"w":3000}`+"\n")
	g.must(write+`,"onConflict":"ignore","keyColumns":["k"]`, rows(3500, 2))
	g.want(g.sql(count), `{"n":3500,"w":4000}`+"\n")
	g.must(write+`,"onConflict":"update","keyColumns":["k"]`, rows(3600, 3))
	g.want(g.sql(count), `{"n":3600,"w":10800}`+"\n")
	// A key twice in one statement: the last row is kept, or with ignore the
	// first.
	g.sql("DELETE FROM runnel_sqltest_many")
	twice := `{"k":"k","v":"a","w":1}` + "\n" + `{"k":"k","v":"b","w":2}` + "\n"
	g.must(write+`,"onConflict":"ignore","keyColumns":["k"]`, twice)
	g.want(g.sql("SELECT * FROM runnel_sqltest_many"), `{"k":"k","v":"a","w":1}`+"\n")
	g.must(write+`,"onConflict":"update","keyColumns":["k"]`, twice)
	g.want(g.sql("SELECT * FROM runnel_sqltest_many"), `{"k":"k","v":"b","w":2}`+"\n")

	// The column's collation says that K and k are one key.
	g.table("runnel_sqltest_fold", "k varchar(20) COLLATE Latin1_General_CI_AS PRIMARY KEY, w int")
	g.must(`"mode":"write","table":"runnel_sqltest_fold","onConflict":"update","keyColumns":["k"]`, `{"k":"K","w":1}`+"\n"+`{"k":"k","w":2}`)
	g.want(g.sql("SELECT w FROM runnel_sqltest_fold"), `{"w":2}`+"\n")
	g.table("runnel_sqltest_identity", "id int IDENTITY PRIMARY KEY, w int")
	wantHidden(g, `"mode":"write","table":"runnel_sqltest_identity"`, `{"id":1,"w":2}`, "544")
	g.must(`"mode":"write","table":"runnel_sqltest_identity"`, `{"w":2}`)
	g.want(g.sql("SELECT w FROM runnel_sqltest_identity"), `{"w":2}`+"\n")
}

// testValuesHidden makes the server refuse rows for their values: want has
// the error code of each.
func testValuesHidden(g target, want map[string]string) {
	g.t.Helper()
	g.table("runnel_sqltest_hidden", "v varchar(40) PRIMARY KEY, n int, s varchar(4), d date")
	for name, row := range map[string]string{
		"cast":      `{"v":"a","n":"SENTINEL","s":null}`,
		"range":     `{"v":"a","n":4242424242}`,
		"duplicate": `{"v":"SENTINEL'\"b\n' SENTINEL","n":1}`,
		"long":      `{"v":"a","s":"SENTINEL"}`,
		"date":      `{"v":"a","d":"SENTINEL' at"}`,
	} {
		in := row
		if name == "duplicate" {
			in += "\n" + row
		}
		wantHidden(g, `"mode":"write","table":"runnel_sqltest_hidden","columns":["v","n","s","d"]`, in, want[name])
	}
}

// wantHidden runs cfg, which fails with the code and shows no value; with
// no code it succeeds.
func wantHidden(g target, cfg, in, code string) {
	g.t.Helper()
	exit, _, errb := g.run(cfg, in)
	g.t.Logf("%s", errb)
	if code == "" {
		if exit != 0 {
			g.t.Errorf("%s: exit %d: %s", cfg, exit, errb)
		}
		return
	}
	if exit != 1 || !strings.Contains(errb, "database error "+code) || strings.Contains(errb, "SENTINEL") || strings.Contains(errb, "42424242") {
		g.t.Errorf("%s %s: exit %d, want %s: %s", cfg, in, exit, code, errb)
	}
}

// testVerifyFull connects with the authority in the file that env names.
func testVerifyFull(g target, env string) {
	g.t.Helper()
	path := os.Getenv(env)
	if path == "" {
		g.t.Logf("%s is not set: verify-full is not tested", env)
		return
	}
	ca, err := os.ReadFile(path)
	if err != nil {
		g.t.Fatal(err)
	}
	const cfg = `"mode":"query","query":"SELECT 1 AS a"`
	for name, tc := range map[string]struct {
		ca, cfg, want string // want: "" succeeds
	}{
		"ca, tls by default": {string(ca), "", ""},
		"ca":                 {string(ca), `"tls":"verify-full",`, ""},
		"require without ca": {"", `"tls":"require",`, ""},
		"no ca":              {"", `"tls":"verify-full",`, "not trusted"},
		"another ca":         {newCA(g.t, "other").pem, "", "not trusted"},
		"another name":       {string(ca), `"tlsServerName":"nothing.test",`, "not trusted: it is not for the name"},
	} {
		files := map[string]string{"db/dsn": g.dsn, "db/hosts": "nothing.test", "db/allowUnverifiedTLS": "true"}
		if tc.ca != "" {
			files["db/ca"] = tc.ca
		}
		code, out, errb := g.runWith(context.Background(), files, tc.cfg+cfg, nil)
		if tc.want == "" {
			if code != 0 || out != `{"a":1}`+"\n" {
				g.t.Errorf("%s: exit %d, stdout %s, stderr %s", name, code, out, errb)
			}
			continue
		}
		if code != 1 || !strings.Contains(errb, tc.want) || !strings.Contains(errb, "key ca of the credential db") || !strings.Contains(errb, "tls: require") {
			g.t.Errorf("%s: exit %d: %s", name, code, errb)
		}
	}
}

// testWrite checks transactions, conflicts and NULLs the same way for both.
func testWrite(g target, duplicate, where string) {
	g.t.Helper()
	const all = "SELECT id, v, w FROM runnel_sqltest_write ORDER BY id"
	g.table("runnel_sqltest_write", "id int PRIMARY KEY, v varchar(20), w int")
	write := `"mode":"write","table":"runnel_sqltest_write","batchSize":2`
	// The second batch has a duplicate: it is rolled back whole, the first stays.
	code, _, errb := g.run(write, `{"id":1,"v":"a","w":1}`+"\n"+`{"id":2,"v":"b","w":2}`+"\n"+`{"id":3,"v":"c","w":3}`+"\n"+`{"id":1,"v":"dupvalue","w":4}`+"\n")
	if code != 1 || !strings.Contains(errb, duplicate) || !strings.Contains(errb, where) || strings.Contains(errb, "dupvalue") {
		g.t.Errorf("duplicate: exit %d: %s", code, errb)
	}
	g.want(g.sql(all), `{"id":1,"v":"a","w":1}`+"\n"+`{"id":2,"v":"b","w":2}`+"\n")
	// The key twice in one batch: the last one wins.
	g.must(write+`,"onConflict":"update","keyColumns":["id"]`, `{"id":1,"v":"x","w":9}`+"\n"+`{"id":1,"v":"y"}`+"\n"+`{"id":3,"v":"z","w":3}`)
	g.want(g.sql(all), `{"id":1,"v":"y","w":null}`+"\n"+`{"id":2,"v":"b","w":2}`+"\n"+`{"id":3,"v":"z","w":3}`+"\n")
	g.must(write+`,"onConflict":"ignore","keyColumns":["id"]`, `{"id":1,"v":"no","w":0}`+"\n"+`{"id":4,"v":"new","w":4}`)
	g.want(g.sql("SELECT id, v FROM runnel_sqltest_write WHERE id IN (1, 4) ORDER BY id"), `{"id":1,"v":"y"}`+"\n"+`{"id":4,"v":"new"}`+"\n")
	g.must(write+`,"columns":["id"],"onConflict":"update","keyColumns":["id"]`, `{"id":1}`)
	// A value is never SQL.
	g.must(write, `{"id":5,"v":"'); DROP TABLE x"}`)
	g.want(g.sql("SELECT v FROM runnel_sqltest_write WHERE id = 5"), `{"v":"'); DROP TABLE x"}`+"\n")

	// Many rows, through a query and back.
	g.sql("DELETE FROM runnel_sqltest_write")
	var in strings.Builder
	for i := range 3000 {
		fmt.Fprintf(&in, `{"id":%d,"v":"v%d","w":null}`+"\n", i, i)
	}
	g.must(`"mode":"write","table":"runnel_sqltest_write"`, in.String())
	g.want(g.sql(all), in.String())
}

func testErrors(g target, stmt, want string) {
	g.t.Helper()
	count := "0 placeholders and is given 1"
	if g.driver == driverMySQL {
		count = "expected 0 arguments, got 1" // database/sql's words
	}
	two := "database error"
	if g.driver == driverSQLServer {
		two = "more than one result"
	}
	code, _, errb := g.run(`"mode":"query","query":`+strconv.Quote(stmt), "")
	if code != 1 || !strings.Contains(errb, want) || strings.Contains(errb, "secretvalue") {
		g.t.Errorf("%s: exit %d: %s", stmt, code, errb)
	}
	for cfg, want := range map[string]string{
		`"mode":"query","query":"SELECT 1 AS a, 2 AS a"`:                `two columns named "a"`,
		`"mode":"query","query":"SELECT 1 AS a","params":[1]`:           count,
		`"mode":"query","query":"SELECT 1 AS a; SELECT 2 AS b"`:         two,
		`"mode":"write","table":"runnel_sqltest_none"`:                  "database error",
		`"mode":"write","table":"runnel_sqltest_types","columns":["q"]`: "database error",
	} {
		in := `{"q":1}`
		if code, _, errb := g.run(cfg, in); code != 1 || !strings.Contains(errb, want) {
			g.t.Errorf("%s: exit %d: %s", cfg, code, errb)
		}
	}
}

func testStop(g target, sleep string) {
	g.t.Helper()
	cfg := `"mode":"query","query":` + strconv.Quote(sleep)
	start := time.Now()
	if code, _, errb := g.run(cfg+`,"statementTimeoutMs":300`, ""); code != 1 || !strings.Contains(errb, "more than 300 ms") {
		g.t.Errorf("timeout: exit %d: %s", code, errb)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if code, _, errb := g.runAs(ctx, "db/dsn", g.dsn, "", cfg, nil); code != 0 {
		g.t.Errorf("stop: exit %d: %s", code, errb)
	}
	if d := time.Since(start); d > 10*time.Second {
		g.t.Errorf("a timeout and a stop took %s", d)
	}
}

// testPassword connects with host, user and the key password, and with a
// wrong one.
func testPassword(g target, host string, port int, db, user, password, query string) {
	g.t.Helper()
	if password == "" {
		g.t.Log("the DSN has no password: connecting by host is not tested")
		return
	}
	conn := fmt.Sprintf(`"host":%q,"port":%d,"database":%q,"user":%q,`, host, port, db, user)
	cfg := `"mode":"query","query":` + strconv.Quote(query)
	if code, out, errb := g.runAs(context.Background(), "db/password", password+"\n", conn, cfg, nil); code != 0 || !strings.HasPrefix(out, `{"u":`) {
		g.t.Errorf("exit %d, stdout %s, stderr %s", code, out, errb)
	}
	code, _, errb := g.runAs(context.Background(), "db/password", "wr0ng-passw0rd", conn, cfg, nil)
	if code != 1 || !strings.Contains(errb, "database error") || strings.Contains(errb, "wr0ng") {
		g.t.Errorf("wrong password: exit %d: %s", code, errb)
	}
}
