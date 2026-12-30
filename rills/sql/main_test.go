package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/yaml"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/rills/internal/rilltest"
)

const secret = `s3cr3t p@ss/"w0rd'\%`

// TestMain keeps pgconn from this machine's own PostgreSQL files and
// variables.
func TestMain(m *testing.M) {
	home, err := os.MkdirTemp("", "sqlrill")
	if err != nil {
		panic(err)
	}
	os.Setenv("HOME", home)
	for _, e := range os.Environ() {
		if name, _, _ := strings.Cut(e, "="); strings.HasPrefix(name, "PG") {
			os.Unsetenv(name)
		}
	}
	code := m.Run()
	os.RemoveAll(home)
	os.Exit(code)
}

// creds makes a credentials directory with files name/key = value. A
// credential with a password and no hosts gets the hosts the tests connect
// to; "-" as hosts leaves the key out.
func creds(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	files = maps.Clone(files)
	for p := range maps.Clone(files) {
		if name, ok := strings.CutSuffix(p, "/password"); ok && files[name+"/hosts"] == "" {
			files[name+"/hosts"] = "127.0.0.1, h"
		}
	}
	for p, v := range files {
		if strings.HasSuffix(p, "/hosts") && v == "-" {
			continue
		}
		f := filepath.Join(dir, filepath.FromSlash(p))
		if err := os.MkdirAll(filepath.Dir(f), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(f, []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// fakeDB answers queries with result and records what it is given.
type fakeDB struct {
	result  func(params []json.RawMessage) ([][]field, error)
	queries []string
	batches [][]row
	ins     *insert
	fail    func(batch int) error
	closed  bool
}

func (f *fakeDB) query(_ context.Context, sql string, params []json.RawMessage, emit func([]field) error) error {
	f.queries = append(f.queries, fmt.Sprintf("%s %s", sql, params))
	rows, err := f.result(params)
	for _, r := range rows {
		if err := emit(r); err != nil {
			return err
		}
	}
	return err
}

func (f *fakeDB) insert(ctx context.Context, ins *insert, rows []row) error {
	if f.fail != nil {
		if err := f.fail(len(f.batches)); err != nil {
			return err
		}
	}
	f.ins = ins
	f.batches = append(f.batches, slices.Clone(rows))
	return ctx.Err()
}

func (f *fakeDB) close() { f.closed = true }

func runFake(t *testing.T, ctx context.Context, db *fakeDB, cfg string, in io.Reader) (int, string, string) {
	t.Helper()
	open := func(context.Context, *config, secrets, *scrubber) (database, error) { return db, nil }
	var out, errb bytes.Buffer
	code := run(ctx, options{configPath: rilltest.Config(t, cfg), credentialsDir: creds(t, map[string]string{"db/dsn": secret + "\n"}),
		open: map[string]opener{driverPostgres: open, driverMySQL: open, driverSQLServer: open}}, in, &out, &errb)
	return code, out.String(), errb.String()
}

func TestConfigErrors(t *testing.T) {
	const conn = `"driver":"postgres","credential":"db",`
	for cfg, want := range map[string]string{
		`{}`:                                     "driver is required",
		`{"driver":"oracle"}`:                    `driver "oracle"`,
		`{"driver":"mysql"}`:                     "credential is required",
		`{"driver":"mysql","credential":"../x"}`: "not a credential name",
		`{"driver":"mysql","credential":"db","user":"u"}`:                                                   "host is required with",
		`{"driver":"mysql","credential":"db","host":"h","user":"u"}`:                                        "database and user are required",
		`{"driver":"mysql","credential":"db","password":"x"}`:                                               "unknown field",
		`{` + conn + `"host":"a b","database":"d","user":"u"}`:                                              "not a host name",
		`{` + conn + `"host":"h","database":"d","user":"u","port":70000}`:                                   "port is 70000",
		`{` + conn + `"tls":"prefer"}`:                                                                      `tls "prefer"`,
		`{` + conn + `"tlsServerName":"a b"}`:                                                               `tlsServerName "a b"`,
		`{` + conn + `"connectionParams":{"a b":"1"}}`:                                                      "not a setting's name",
		`{` + conn + `"connectionParams":{"Database":"other"}}`:                                             "connectionParams.Database: not a session setting",
		`{` + conn + `"connectionParams":{"user":"root"}}`:                                                  "connectionParams.user: not a session setting",
		`{` + conn + `"connectionParams":{"replication":"database"}}`:                                       "connectionParams.replication: not a session setting",
		`{` + conn + `"connectTimeoutMs":-1}`:                                                               "connectTimeoutMs",
		`{` + conn + `"mode":"query"}`:                                                                      "query is required",
		`{` + conn + `"query":"x"}`:                                                                         "mode is required",
		`{` + conn + `"mode":"read","query":"x"}`:                                                           `mode "read"`,
		`{` + conn + `"mode":"query","query":"x","args":["a"]}`:                                             "args is not for mode query",
		`{` + conn + `"mode":"lookup","query":"x","params":[1]}`:                                            "params is not for mode lookup",
		`{` + conn + `"mode":"query","query":"x","table":"t"}`:                                              "table is not for mode query",
		`{` + conn + `"mode":"lookup","query":"x","args":["a..b"]}`:                                         "args[0]",
		`{` + conn + `"mode":"lookup","query":"x","emit":"all"}`:                                            `emit "all"`,
		`{` + conn + `"mode":"query","query":"x","statementTimeoutMs":-5}`:                                  "statementTimeoutMs",
		`{` + conn + `"mode":"write"}`:                                                                      "table is required",
		`{` + conn + `"mode":"write","table":"t","query":"x"}`:                                              "query is not for mode write",
		`{` + conn + `"mode":"write","table":"a.b.c"}`:                                                      "not table or schema.table",
		`{` + conn + `"mode":"write","table":"t; DROP TABLE x"}`:                                            "not a plain name",
		`{` + conn + `"mode":"write","table":"t","columns":["a","a"]}`:                                      "given twice",
		`{` + conn + `"mode":"write","table":"t","columns":["a\"b"]}`:                                       "not a plain name",
		`{` + conn + `"mode":"write","table":"t","onConflict":"skip"}`:                                      `onConflict "skip"`,
		`{` + conn + `"mode":"write","table":"t","onConflict":"update"}`:                                    "keyColumns is required",
		`{` + conn + `"mode":"write","table":"t","keyColumns":["a"]}`:                                       "keyColumns is for",
		`{` + conn + `"mode":"write","table":"t","batchSize":10001}`:                                        "batchSize is 10001",
		`{` + conn + `"mode":"write","table":"t","columns":["b"],"onConflict":"update","keyColumns":["a"]}`: `"a" is not one of the columns`,
	} {
		code, out, errb := runFake(t, context.Background(), &fakeDB{}, cfg, strings.NewReader(""))
		if code != 1 || out != "" || !strings.Contains(errb, want) {
			t.Errorf("%s: exit %d, stderr %q; want %q", cfg, code, errb, want)
		}
	}
}

type failReader struct{ t *testing.T }

func (f failReader) Read([]byte) (int, error) {
	f.t.Error("mode query read stdin")
	return 0, io.EOF
}

func TestQueryMode(t *testing.T) {
	db := &fakeDB{result: func([]json.RawMessage) ([][]field, error) {
		return [][]field{{{"b", json.RawMessage(`1`)}, {"a", json.RawMessage(`"<"`)}}, {{"b", jsonNull}, {"a", jsonNull}}}, nil
	}}
	code, out, errb := runFake(t, context.Background(), db, `{"driver":"postgres","credential":"db","mode":"query","query":"SELECT $1","params":[7,"x",null]}`, failReader{t})
	if code != 0 || out != `{"b":1,"a":"<"}`+"\n"+`{"b":null,"a":null}`+"\n" || errb != "" {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
	if len(db.queries) != 1 || db.queries[0] != `SELECT $1 [7 "x" null]` || !db.closed {
		t.Fatalf("queries %q, closed %v", db.queries, db.closed)
	}
}

func TestLookupMode(t *testing.T) {
	result := func(p []json.RawMessage) ([][]field, error) {
		if string(p[0]) == "0" {
			return nil, nil
		}
		return [][]field{{{"id", p[0]}, {"name", json.RawMessage(`"n1"`)}}, {{"id", p[0]}, {"name", json.RawMessage(`"n2"`)}}}, nil
	}
	const cfg = `{"driver":"mysql","credential":"db","mode":"lookup","query":"Q","args":["u.id"],"emit":"%s"}`
	in := `{"name":"old","u":{"id":5},"z":1.0}` + "\n" + `{"u":{"id":0}}` + "\n"
	for emit, want := range map[string]string{
		"rows":   `{"id":5,"name":"n1"}` + "\n" + `{"id":5,"name":"n2"}` + "\n",
		"merged": `{"u":{"id":5},"z":1.0,"id":5,"name":"n1"}` + "\n" + `{"u":{"id":5},"z":1.0,"id":5,"name":"n2"}` + "\n",
	} {
		db := &fakeDB{result: result}
		code, out, errb := runFake(t, context.Background(), db, fmt.Sprintf(cfg, emit), strings.NewReader(in))
		if code != 0 || out != want || len(db.queries) != 2 {
			t.Errorf("%s: exit %d, stdout %q, stderr %q, queries %q", emit, code, out, errb, db.queries)
		}
	}
	code, out, errb := runFake(t, context.Background(), &fakeDB{result: result}, fmt.Sprintf(cfg, "rows"), strings.NewReader(in+`{"u":{}}`))
	if code != 1 || !strings.Contains(errb, "line 3: args: the row has no field u.id") || !strings.Contains(out, "n2") {
		t.Errorf("missing field: exit %d, stdout %q, stderr %q", code, out, errb)
	}
}

func show(batches [][]row) string {
	var b strings.Builder
	for _, rows := range batches {
		for _, r := range rows {
			fmt.Fprintf(&b, "%d:%s ", r.line, r.vals)
		}
		b.WriteString("| ")
	}
	return b.String()
}

func TestWriteMode(t *testing.T) {
	const base = `{"driver":"postgres","credential":"db","mode":"write","table":"t","batchSize":2`
	db := &fakeDB{}
	in := `{"b":1,"a":"x"}` + "\n" + `{"a":"y"}` + "\n" + `{"a":null,"b":[1]}`
	code, out, errb := runFake(t, context.Background(), db, base+`}`, strings.NewReader(in))
	if code != 0 || out != "" || !strings.Contains(errb, "wrote 3 rows to t") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
	if got := show(db.batches); got != `1:[1 "x"] 2:[null "y"] | 3:[[1] null] | ` || !slices.Equal(db.ins.columns, []string{"b", "a"}) {
		t.Fatalf("batches %s, columns %v", got, db.ins.columns)
	}

	for _, tc := range []struct{ cfg, in, want string }{
		{`}`, `{"a":1}` + "\n" + `{"a":1,"new":2}`, `line 2: the key "new" is not one of the columns written (a)`},
		{`,"columns":["a"]}`, `{"b":1}`, `line 1: the key "b"`},
		{`}`, `{"a b":1}`, `"a b" is not a plain name`},
		{`}`, `{}`, "no keys"},
		{`}`, `[1]`, "line 1: not a JSON object"},
		{`,"onConflict":"update","keyColumns":["id"]}`, `{"a":1}`, `"id" is not one of the columns written`},
	} {
		db := &fakeDB{}
		code, _, errb := runFake(t, context.Background(), db, base+tc.cfg, strings.NewReader(tc.in))
		if code != 1 || !strings.Contains(errb, tc.want) || len(db.batches) != 0 {
			t.Errorf("%s: exit %d, stderr %q, batches %s; want %q", tc.in, code, errb, show(db.batches), tc.want)
		}
	}

	// A batch that fails leaves the ones before it, and says so.
	db = &fakeDB{fail: func(n int) error {
		if n == 1 {
			return errors.New("no")
		}
		return nil
	}}
	code, _, errb = runFake(t, context.Background(), db, base+`}`, strings.NewReader(in))
	if code != 1 || !strings.Contains(errb, "2 rows were written to t before the failure") {
		t.Errorf("exit %d, stderr %q", code, errb)
	}
	// No input is no work.
	db = &fakeDB{}
	if code, _, errb := runFake(t, context.Background(), db, base+`}`, strings.NewReader("")); code != 0 || len(db.batches) != 0 {
		t.Errorf("empty input: exit %d, stderr %q", code, errb)
	}
}

func TestWriteBatchEndsAtBytes(t *testing.T) {
	db := &fakeDB{}
	big := `{"a":"` + strings.Repeat("x", maxBatchBytes/2) + `"}` + "\n"
	code, _, errb := runFake(t, context.Background(), db, `{"driver":"mysql","credential":"db","mode":"write","table":"t"}`, strings.NewReader(big+big+big))
	if code != 0 || len(db.batches) != 2 || len(db.batches[0]) != 2 {
		t.Fatalf("exit %d, stderr %q, %d batches", code, errb, len(db.batches))
	}
}

// stopReader stops the node after its first read.
type stopReader struct {
	r    io.Reader
	stop func()
	n    int
}

func (s *stopReader) Read(p []byte) (int, error) {
	if s.n++; s.n > 1 {
		s.stop()
	}
	return s.r.Read(p)
}

func TestWriteStoppedLeavesOpenBatch(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	db := &fakeDB{}
	code, _, errb := runFake(t, ctx, db, `{"driver":"mysql","credential":"db","mode":"write","table":"t"}`,
		&stopReader{r: strings.NewReader("{\"a\":1}\n"), stop: stop})
	if code != 0 || len(db.batches) != 0 || !strings.Contains(errb, "stopped before the end of the input: 0 rows") {
		t.Fatalf("exit %d, stderr %q, batches %s", code, errb, show(db.batches))
	}
}

func TestStatementTimeout(t *testing.T) {
	cfg := config{StatementTimeoutMs: 5}
	err := cfg.statement(context.Background(), func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
	if err == nil || !strings.Contains(err.Error(), "more than 5 ms (statementTimeoutMs)") {
		t.Fatal(err)
	}
}

func TestReadSecrets(t *testing.T) {
	dir := creds(t, map[string]string{"db/password": secret + "\r\n", "two/password": "a\nb", "empty/password": "\n", "d/dsn": "x"})
	host := config{Credential: "db", Host: "h"}
	if s, err := host.readSecrets(dir, t.Logf); err != nil || s.hosts == nil || !s.hosts.has("h", 1) || s.password != secret || s.dsn != "" {
		t.Errorf("%+v, %v", s, err)
	}
	if s, err := (&config{Credential: "d"}).readSecrets(dir, t.Logf); err != nil || s != (secrets{dsn: "x"}) {
		t.Errorf("%+v, %v", s, err)
	}
	for cfg, want := range map[*config]string{
		{Credential: "two", Host: "h"}:   "two/password is empty or holds more than one line",
		{Credential: "empty", Host: "h"}: "empty/password is empty",
		{Credential: "no", Host: "h"}:    `no/password: no such file or directory (does the node have the static credential "no"?)`,
		{Credential: "db"}:               "without host in the config",
	} {
		if _, err := cfg.readSecrets(dir, t.Logf); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%+v: %v, want %q", cfg, err, want)
		}
	}
}

func TestSecretsAreScrubbed(t *testing.T) {
	dsn := "postgres://u:" + `s3cr3t%20p%40ss` + "@h/d"
	const cfg = `{"driver":"postgres","credential":"db","mode":"query","query":"Q"%s}`
	for name, tc := range map[string]struct{ file, host, value, inner string }{
		"password": {"db/password", `,"host":"h","database":"d","user":"u"`, secret, ""},
		"dsn":      {"db/dsn", "", dsn, "s3cr3t p@ss"},
	} {
		open := func(_ context.Context, _ *config, sec secrets, scrub *scrubber) (database, error) {
			scrub.add(tc.inner)
			j, _ := json.Marshal(tc.value)
			return nil, fmt.Errorf("dial %s: %q\n%s %s %s", tc.value, tc.value, j, tc.inner, "end")
		}
		var out, errb bytes.Buffer
		code := run(context.Background(), options{configPath: rilltest.Config(t, fmt.Sprintf(cfg, tc.host)),
			credentialsDir: creds(t, map[string]string{tc.file: tc.value}), open: map[string]opener{driverPostgres: open}}, nil, &out, &errb)
		if got := errb.String(); code != 1 || strings.Contains(got, "s3cr3t") || !strings.Contains(got, "***") || !strings.HasSuffix(got, "end\n") || strings.Count(got, "\n") != 1 {
			t.Errorf("%s: exit %d, stderr %q", name, code, got)
		}
	}
}

// Real drivers, no server: a refused connection and a malformed connection
// string show no secret.
func TestDriversErrorsHoldNoSecret(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	drivers := realDrivers
	for driver := range drivers {
		for name, tc := range map[string]struct{ file, value, conn, want string }{
			"refused":   {"db/password", "s3cr3t", fmt.Sprintf(`,"host":"127.0.0.1","port":%d,"database":"d","user":"u"`, port), "connecting to 127.0.0.1"},
			"malformed": {"db/dsn", "postgres://u:s3cr3t:x@h:pw:1/%zz", "", "credential file db/dsn is not a"},
		} {
			var out, errb bytes.Buffer
			code := run(context.Background(), options{open: drivers,
				configPath:     rilltest.Config(t, fmt.Sprintf(`{"driver":%q,"credential":"db","mode":"query","query":"Q"%s}`, driver, tc.conn)),
				credentialsDir: creds(t, map[string]string{tc.file: tc.value})}, nil, &out, &errb)
			if got := errb.String(); code != 1 || strings.Contains(got, "s3cr3t") || !strings.Contains(got, tc.want) {
				t.Errorf("%s %s: exit %d, stderr %q", driver, name, code, got)
			}
		}
	}
}

func TestPostgresConfig(t *testing.T) {
	cfg := config{Driver: driverPostgres, Credential: "db", Host: "h.example", Database: "d' x", User: `u\`, TLS: tlsVerifyFull,
		ConnectionParams: map[string]string{"search_path": "s", "TimeZone": "Europe/Kyiv", "DateStyle": "German"}}
	if err := cfg.checkConnection(); err != nil {
		t.Fatal(err)
	}
	pc, err := postgresConfig(&cfg, secrets{password: secret})
	if err != nil {
		t.Fatal(err)
	}
	if pc.Host != "h.example" || pc.Port != 5432 || pc.Database != "d' x" || pc.User != `u\` || pc.Password != secret || pc.ConnectTimeout != 30*time.Second {
		t.Errorf("%s:%d %s %s", pc.Host, pc.Port, pc.Database, pc.User)
	}
	if pc.TLSConfig == nil || pc.TLSConfig.InsecureSkipVerify || pc.TLSConfig.ServerName != "h.example" || len(pc.Fallbacks) != 0 {
		t.Errorf("verify-full: %+v, %d fallbacks", pc.TLSConfig, len(pc.Fallbacks))
	}
	if p := pc.RuntimeParams; len(p) != 3 || p["search_path"] != "s" || p["TimeZone"] != "Europe/Kyiv" || p["datestyle"] != "ISO" {
		t.Errorf("settings %v", p)
	}
}

func TestMySQLConfig(t *testing.T) {
	cfg := config{Driver: driverMySQL, Credential: "db", Host: "::1", Database: "d", User: "u",
		ConnectionParams: map[string]string{"sql_mode": "A'B", "max_execution_time": "10"}}
	if err := cfg.checkConnection(); err != nil {
		t.Fatal(err)
	}
	mc, err := mysqlConfig(&cfg, secrets{password: secret})
	if err != nil {
		t.Fatal(err)
	}
	if mc.Addr != "[::1]:3306" || mc.Passwd != secret || mc.AllowFallbackToPlaintext {
		t.Errorf("%s", mc.Addr)
	}
	if p := mc.Params; p["time_zone"] != "'+00:00'" || p["sql_mode"] != "'A''B'" || p["max_execution_time"] != "10" {
		t.Errorf("settings %v", p)
	}
	mc, err = mysqlConfig(&config{TLS: tlsVerifyFull}, secrets{dsn: "u:p@tcp(h)/d?parseTime=true&multiStatements=true&interpolateParams=true&allowAllFiles=true"})
	if err != nil || mc.ParseTime || mc.MultiStatements || mc.InterpolateParams || mc.AllowAllFiles {
		t.Errorf("dsn: %+v, %v", mc, err)
	}
}

func TestResultColumnsTwice(t *testing.T) {
	if err := checkResultColumns([]field{{key: "id"}, {key: "id"}}); err == nil || !strings.Contains(err.Error(), `two columns named "id"`) {
		t.Fatal(err)
	}
}

// The Pipeline and the configs in the docs are valid as they stand.
func TestDocsExamples(t *testing.T) {
	b, err := os.ReadFile("descriptor.json")
	if err != nil {
		t.Fatal(err)
	}
	d, err := pipeline.ParseDescriptor(string(b))
	if err != nil {
		t.Fatal(err)
	}
	valid := func(raw []byte) {
		t.Helper()
		if errs, err := params.ValidateConfig(d.ConfigSchema, raw); err != nil || len(errs) != 0 {
			t.Errorf("%s: %v %v", raw, err, errs)
		}
		var cfg config
		if err := json.Unmarshal(raw, &cfg); err != nil {
			t.Fatal(err)
		}
		if err := cfg.check(); err != nil {
			t.Errorf("%s: %v", raw, err)
		}
	}
	_, text, ok := strings.Cut(d.Docs, "```yaml\n")
	text, _, ok2 := strings.Cut(text, "```")
	if !ok || !ok2 {
		t.Fatal("no Pipeline in the docs")
	}
	var p v1.Pipeline
	if err := yaml.UnmarshalStrict([]byte(text), &p); err != nil {
		t.Fatal(err)
	}
	images := map[string]*pipeline.ImageInfo{}
	for _, n := range p.Spec.Nodes {
		info := &pipeline.ImageInfo{Pinned: "img@sha256:0", Entrypoint: []string{"/x"}, Descriptor: d}
		if n.ID == "start" {
			info.Descriptor = &pipeline.Descriptor{Category: pipeline.CategorySource}
		} else {
			valid(n.Config.Raw)
		}
		images[n.ID] = info
	}
	if _, err := pipeline.Resolve(p.Spec, images); err != nil {
		t.Error(err)
	}
	_, text, _ = strings.Cut(d.Docs, "```json\n")
	text, _, _ = strings.Cut(text, "```")
	valid([]byte(text))
}

// The environment, which the author of a Pipeline sets, cannot name an
// authority to trust. (macOS does not read these variables, so the test looks
// at them and not at a connection.)
func TestEnvironmentCannotChooseAuthorities(t *testing.T) {
	t.Setenv("SSL_CERT_FILE", "/x")
	t.Setenv("SSL_CERT_DIR", "/x")
	runFake(t, context.Background(), &fakeDB{}, `{}`, strings.NewReader(""))
	for _, name := range []string{"SSL_CERT_FILE", "SSL_CERT_DIR"} {
		if v, ok := os.LookupEnv(name); ok {
			t.Errorf("%s is still %q", name, v)
		}
	}
}
