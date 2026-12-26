package query

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "github.com/duckdb/duckdb-go/v2" // the duckdb driver of database/sql
)

// The views, over the mirrored history:
//
//	run_records  every run record, compacted Parquet and JSON alike, one
//	             row per (uid, recordedAt);
//	runs         one row per uid: the fields of its record with the
//	             greatest recordedAt, but params, pipelineSpec and resolved
//	             from its full record with the greatest recordedAt;
//	mints        every credential mint audit;
//	cost         every cost point, one row per (ts, line, machine, run):
//	             a retried write may have kept the same points twice, in
//	             two chunks.
//
// Their columns are those of the compactor's Parquet (internal/history,
// parquet.go), names as the record's JSON: timestamps TIMESTAMP_NS (every
// nanosecond kept), the nested fields (params, labels, pipelineSpec,
// resolved, nodes, startedBy) JSON strings (VARCHAR). An empty string the
// JSON leaves out is NULL; cost's spot and machineSeconds, left out when
// false or 0, are false and 0, and its amountMicros, left out when the
// machine is unpriced, NULL (unpriced is not 0).
//
// The Parquet parts are read where they are, through views over the list
// of their files, made again whenever the list changes. The JSON objects
// not compacted yet (up to an hour and a few minutes of them, one per
// record) are parsed here and kept in two tables, so that a query does
// not open thousands of small files.

// column is a column's name and DuckDB type.
type column struct{ name, typ string }

// runColumns are the columns of run_records, in order, with their types.
var runColumns = []column{
	{"v", "BIGINT"}, {"uid", "VARCHAR"}, {"name", "VARCHAR"}, {"namespace", "VARCHAR"},
	{"project", "VARCHAR"}, {"environment", "VARCHAR"}, {"pipeline", "VARCHAR"},
	{"pipelineGeneration", "BIGINT"}, {"phase", "VARCHAR"}, {"message", "VARCHAR"},
	{"summary", "VARCHAR"}, {"failureClass", "VARCHAR"}, {"failedNode", "VARCHAR"},
	{"rerunOf", "VARCHAR"}, {"startNode", "VARCHAR"}, {"final", "BOOLEAN"}, {"full", "BOOLEAN"},
	{"createdAt", "TIMESTAMP_NS"}, {"startedAt", "TIMESTAMP_NS"}, {"endedAt", "TIMESTAMP_NS"},
	{"recordedAt", "TIMESTAMP_NS"}, {"params", "VARCHAR"}, {"labels", "VARCHAR"},
	{"pipelineSpec", "VARCHAR"}, {"resolved", "VARCHAR"}, {"nodes", "VARCHAR"}, {"startedBy", "VARCHAR"},
}

// mintColumns are the columns of mints.
var mintColumns = []column{
	{"ts", "TIMESTAMP_NS"}, {"namespace", "VARCHAR"}, {"run", "VARCHAR"}, {"node", "VARCHAR"},
	{"credential", "VARCHAR"}, {"kind", "VARCHAR"}, {"expiry", "TIMESTAMP_NS"}, {"outcome", "VARCHAR"},
}

// costColumns are the columns of cost.
var costColumns = []column{
	{"ts", "TIMESTAMP_NS"}, {"line", "VARCHAR"}, {"project", "VARCHAR"}, {"environment", "VARCHAR"},
	{"pipeline", "VARCHAR"}, {"queue", "VARCHAR"}, {"run", "VARCHAR"}, {"machine", "VARCHAR"},
	{"machineGroup", "VARCHAR"}, {"instanceType", "VARCHAR"}, {"spot", "BOOLEAN"}, {"spotLabel", "VARCHAR"},
	{"zone", "VARCHAR"}, {"machineSeconds", "DOUBLE"}, {"amountMicros", "BIGINT"}, {"currency", "VARCHAR"},
}

// costKey is what tells cost points apart: the points of a retried write
// are the same rows again.
var costKey = []string{"ts", "line", "machine", "run"}

// runOptional (and costOptional) are the columns the compactor marks
// optional, null when empty (or 0). Its Parquet writer (parquet-go) writes
// some empty values as "" or 0 rather than null, depending on the rows
// around them; the views read either as NULL, as the JSON's absent field
// is. Cost's amountMicros is not among them: its 0 is a price of 0, and
// only its null is unpriced.
var runOptional = map[string]string{
	"project": "''", "environment": "''", "pipelineGeneration": "0", "message": "''", "summary": "''",
	"failureClass": "''", "failedNode": "''", "rerunOf": "''", "startNode": "''",
	"params": "''", "labels": "''", "pipelineSpec": "''", "resolved": "''", "nodes": "''",
}

var costOptional = map[string]string{
	"project": "''", "environment": "''", "pipeline": "''", "queue": "''", "run": "''", "machine": "''",
	"machineGroup": "''", "instanceType": "''", "spotLabel": "''", "zone": "''", "currency": "''",
}

// heavy are the columns runs takes from the newest full record.
var heavy = []string{"params", "pipelineSpec", "resolved"}

func q(ident string) string { return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"` }

func lit(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// insertDir, under the cache directory, holds the files of rows being
// inserted (DB.insertRows).
const insertDir = ".insert"

// DB is the DuckDB database of the views, in memory.
type DB struct {
	db  *sql.DB
	dir string

	mu        sync.Mutex // Apply
	runParts  map[string]bool
	mintParts map[string]bool
	costParts map[string]bool
}

// OpenDB opens an in-memory DuckDB over the cache directory dir (made
// when absent), makes the tables and the views, and then turns external
// access off and locks the configuration: from then on DuckDB reads files
// under dir only (allowed_directories), and no query changes a setting.
// memoryLimit, when set, is DuckDB's memory_limit (as "512MB"); DuckDB
// spills to dir/.duckdb-tmp beyond it.
func OpenDB(dir, memoryLimit string) (*DB, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	tmp := filepath.Join(abs, ".duckdb-tmp")
	for _, p := range []string{tmp, filepath.Join(abs, insertDir)} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			return nil, err
		}
	}
	sdb, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, err
	}
	d := &DB{db: sdb, dir: abs, runParts: map[string]bool{}, mintParts: map[string]bool{}, costParts: map[string]bool{}}
	stmts := []string{
		"SET temp_directory = " + lit(tmp),
		"SET allowed_directories = [" + lit(abs+string(filepath.Separator)) + "]",
		"SET autoinstall_known_extensions = false",
		"SET autoload_known_extensions = false",
	}
	if memoryLimit != "" {
		stmts = append(stmts, "SET memory_limit = "+lit(memoryLimit))
	}
	stmts = append(stmts, jsonTables()...)
	stmts = append(stmts, d.partViews()...)
	stmts = append(stmts, views()...)
	stmts = append(stmts, "SET enable_external_access = false", "SET lock_configuration = true")
	for _, s := range stmts {
		if _, err := sdb.Exec(s); err != nil {
			sdb.Close()
			return nil, fmt.Errorf("%s: %w", s, err)
		}
	}
	return d, nil
}

// Close closes the database.
func (d *DB) Close() error { return d.db.Close() }

// The tables of the JSON objects: the columns of run_records (or mints,
// or cost), timestamps as Unix nanoseconds, after the key of the object
// each row came from (and, for mints and cost, the day and name of the
// chunk).
var (
	jsonRunCols  = tableCols([]column{{"key", "VARCHAR"}}, runColumns)
	jsonMintCols = tableCols([]column{{"key", "VARCHAR"}, {"day", "VARCHAR"}, {"chunk", "VARCHAR"}}, mintColumns)
	jsonCostCols = tableCols([]column{{"key", "VARCHAR"}, {"day", "VARCHAR"}, {"chunk", "VARCHAR"}}, costColumns)
)

func tableCols(head, cs []column) []column {
	out := append([]column{}, head...)
	for _, c := range cs {
		if c.typ == "TIMESTAMP_NS" {
			c.typ = "BIGINT"
		}
		out = append(out, c)
	}
	return out
}

func jsonTables() []string {
	def := func(cs []column) string {
		parts := make([]string, len(cs))
		for i, c := range cs {
			parts[i] = q(c.name) + " " + c.typ
		}
		return strings.Join(parts, ", ")
	}
	return []string{
		"CREATE TABLE json_runs (" + def(jsonRunCols) + ")",
		"CREATE TABLE json_mints (" + def(jsonMintCols) + ")",
		"CREATE TABLE json_cost (" + def(jsonCostCols) + ")",
	}
}

// selectCols returns the select list of cs: each column cast to its type,
// an optional one's (in optional) empty value NULL (from a Parquet part;
// conv nil), or converted by conv (from a table).
func selectCols(cs []column, optional map[string]string, conv func(name, typ string) string) string {
	parts := make([]string, len(cs))
	for i, c := range cs {
		switch zero, opt := optional[c.name]; {
		case conv != nil:
			parts[i] = conv(c.name, c.typ) + " AS " + q(c.name)
		case opt:
			parts[i] = "NULLIF(CAST(" + q(c.name) + " AS " + c.typ + "), " + zero + ") AS " + q(c.name)
		default:
			parts[i] = "CAST(" + q(c.name) + " AS " + c.typ + ") AS " + q(c.name)
		}
	}
	return strings.Join(parts, ", ")
}

func fromNanos(name, typ string) string {
	if typ == "TIMESTAMP_NS" {
		return "make_timestamp_ns(" + q(name) + ")"
	}
	return q(name)
}

// partViews makes the views runs_parquet, mints_parquet and cost_parquet
// over the Parquet parts in the cache now: an empty select of the same
// columns when there is none.
func (d *DB) partViews() []string {
	files := func(set map[string]bool) string {
		keys := make([]string, 0, len(set))
		for k := range set {
			keys = append(keys, lit(cachePath(d.dir, k)))
		}
		sort.Strings(keys)
		return "[" + strings.Join(keys, ", ") + "]"
	}
	empty := func(cs []column) string {
		parts := make([]string, len(cs))
		for i, c := range cs {
			parts[i] = "CAST(NULL AS " + c.typ + ") AS " + q(c.name)
		}
		return strings.Join(parts, ", ")
	}
	runs := "SELECT " + empty(runColumns) + " WHERE false"
	if len(d.runParts) > 0 {
		runs = "SELECT " + selectCols(runColumns, runOptional, nil) + " FROM read_parquet(" + files(d.runParts) + ", union_by_name = true)"
	}
	// day: the day=YYYY-MM-DD folder of the part, which with chunk names
	// the JSON object a mint (or a cost point) came from.
	chunked := func(cs []column, optional map[string]string, parts map[string]bool) string {
		if len(parts) == 0 {
			return "SELECT " + empty(cs) + ", CAST(NULL AS VARCHAR) AS \"day\", CAST(NULL AS VARCHAR) AS \"chunk\" WHERE false"
		}
		return "SELECT " + selectCols(cs, optional, nil) +
			", regexp_extract(\"filename\", '(day=\\d{4}-\\d{2}-\\d{2})/hour=\\d{2}-part-\\d+\\.parquet$', 1) AS \"day\"" +
			", CAST(\"chunk\" AS VARCHAR) AS \"chunk\"" +
			" FROM read_parquet(" + files(parts) + ", union_by_name = true, filename = true)"
	}
	mints := chunked(mintColumns, nil, d.mintParts)
	cost := chunked(costColumns, costOptional, d.costParts)
	return []string{
		"CREATE OR REPLACE VIEW runs_parquet AS " + runs,
		"CREATE OR REPLACE VIEW mints_parquet AS " + mints,
		"CREATE OR REPLACE VIEW cost_parquet AS " + cost,
	}
}

// views makes run_records, runs, mints and cost.
func views() []string {
	nameList := func(cs []column) string {
		names := make([]string, len(cs))
		for i, c := range cs {
			names[i] = q(c.name)
		}
		return strings.Join(names, ", ")
	}
	all := nameList(runColumns)
	costNames := nameList(costColumns)
	var replace []string
	for _, h := range heavy {
		replace = append(replace, "f."+q(h)+" AS "+q(h))
	}
	return []string{
		// A record compacted while its JSON is still here is in both; the
		// Parquet row is kept.
		`CREATE VIEW run_records AS
SELECT ` + all + ` FROM (
	SELECT 0 AS src, ` + all + ` FROM runs_parquet
	UNION ALL
	SELECT 1 AS src, ` + selectCols(runColumns, nil, fromNanos) + ` FROM json_runs
) QUALIFY row_number() OVER (PARTITION BY "uid", "recordedAt" ORDER BY src) = 1`,
		`CREATE VIEW runs AS
WITH latest AS (
	SELECT * FROM run_records QUALIFY row_number() OVER (PARTITION BY "uid" ORDER BY "recordedAt" DESC) = 1
), newest_full AS (
	SELECT "uid", ` + strings.Join(quoteAll(heavy), ", ") + ` FROM run_records WHERE "full"
	QUALIFY row_number() OVER (PARTITION BY "uid" ORDER BY "recordedAt" DESC) = 1
)
SELECT l.* REPLACE (` + strings.Join(replace, ", ") + `) FROM latest l LEFT JOIN newest_full f USING ("uid")`,
		// A JSON chunk already in a part (same day, same name) is left out.
		`CREATE VIEW mints AS
SELECT ` + nameList(mintColumns) + ` FROM mints_parquet
UNION ALL
SELECT ` + selectCols(mintColumns, nil, fromNanos) + ` FROM json_mints j
WHERE NOT EXISTS (SELECT 1 FROM mints_parquet p WHERE p."day" = j."day" AND p."chunk" = j."chunk")`,
		// As mints, and then one row per costKey: the points of a retried
		// write are the same rows, in two chunks (in JSON, in Parquet, or
		// one in each), and any of them will do. DISTINCT ON without an
		// order is a hash aggregate, not a sort, and a filter on a column
		// of the key (a range of ts) is applied below it.
		`CREATE VIEW cost AS
SELECT DISTINCT ON (` + strings.Join(quoteAll(costKey), ", ") + `) ` + costNames + ` FROM (
	SELECT ` + costNames + ` FROM cost_parquet
	UNION ALL
	SELECT ` + selectCols(costColumns, nil, fromNanos) + ` FROM json_cost j
	WHERE NOT EXISTS (SELECT 1 FROM cost_parquet p WHERE p."day" = j."day" AND p."chunk" = j."chunk")
)`,
	}
}

func quoteAll(ss []string) []string {
	out := make([]string, len(ss))
	for i, s := range ss {
		out[i] = q(s)
	}
	return out
}

// Apply brings the database in line with the cache: added and removed
// are keys (history/…) written to it and about to be removed from it. In
// one transaction: queries see all of it or none.
func (d *DB) Apply(added, removed []string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	ctx := context.Background()
	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	runParts, mintParts, costParts := cloneSet(d.runParts), cloneSet(d.mintParts), cloneSet(d.costParts)
	var runRows, mintRows, costRows [][]any
	var gone []string
	for _, k := range removed {
		switch kindOf(k) {
		case kindRunPart:
			delete(runParts, k)
		case kindMintPart:
			delete(mintParts, k)
		case kindCostPart:
			delete(costParts, k)
		case kindRunJSON, kindMintJSON, kindCostJSON:
			gone = append(gone, k)
		}
	}
	for _, k := range added {
		switch kindOf(k) {
		case kindRunPart:
			runParts[k] = true
		case kindMintPart:
			mintParts[k] = true
		case kindCostPart:
			costParts[k] = true
		case kindRunJSON:
			row, err := d.runRow(k)
			if err != nil {
				// One bad object does not stop the others; the compactor
				// leaves such objects in place too.
				slog.Warn("a mirrored run record cannot be read; left out", "key", k, "err", err)
				continue
			}
			runRows = append(runRows, row)
		case kindMintJSON:
			rows, err := d.mintRows(k)
			if err != nil {
				slog.Warn("a mirrored mint chunk cannot be read; left out", "key", k, "err", err)
				continue
			}
			mintRows = append(mintRows, rows...)
		case kindCostJSON:
			rows, err := d.costRows(k)
			if err != nil {
				slog.Warn("a mirrored cost chunk cannot be read; left out", "key", k, "err", err)
				continue
			}
			costRows = append(costRows, rows...)
		}
	}
	for start := 0; start < len(gone); start += 500 {
		batch := gone[start:min(start+500, len(gone))]
		ph := strings.TrimSuffix(strings.Repeat("?, ", len(batch)), ", ")
		args := make([]any, len(batch))
		for i, k := range batch {
			args[i] = k
		}
		for _, t := range []string{"json_runs", "json_mints", "json_cost"} {
			if _, err := tx.ExecContext(ctx, "DELETE FROM "+t+" WHERE \"key\" IN ("+ph+")", args...); err != nil {
				return err
			}
		}
	}
	if err := d.insertRows(ctx, tx, "json_runs", jsonRunCols, runRows); err != nil {
		return err
	}
	if err := d.insertRows(ctx, tx, "json_mints", jsonMintCols, mintRows); err != nil {
		return err
	}
	if err := d.insertRows(ctx, tx, "json_cost", jsonCostCols, costRows); err != nil {
		return err
	}
	partsChanged := !sameSet(runParts, d.runParts) || !sameSet(mintParts, d.mintParts) || !sameSet(costParts, d.costParts)
	old := [3]map[string]bool{d.runParts, d.mintParts, d.costParts}
	d.runParts, d.mintParts, d.costParts = runParts, mintParts, costParts
	if partsChanged {
		for _, s := range d.partViews() {
			if _, err := tx.ExecContext(ctx, s); err != nil {
				d.runParts, d.mintParts, d.costParts = old[0], old[1], old[2]
				return err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		d.runParts, d.mintParts, d.costParts = old[0], old[1], old[2]
		return err
	}
	return nil
}

// maxInsertLine is read_json's maximum_object_size for insertRows: one
// row's line. A run record is at most 4 MiB (the coordinator's limit on
// its body); its nested fields written again as JSON strings grow by
// their escapes, at most 7 times: the coordinator writes < as \u003c (6
// bytes) and the sidecar escapes its backslash again (7). read_json
// allocates a
// buffer of twice this size, which must fit in the memory limit
// (--memory-limit, 512MB in the console's Deployment).
const maxInsertLine = 32 << 20

// insertRows inserts rows into table, whose columns are cols: written to
// a file of NDJSON under the cache directory (the only one DuckDB may
// read) and read back by read_json with those columns, which is many
// times faster than inserting with parameters.
func (d *DB) insertRows(ctx context.Context, tx *sql.Tx, table string, cols []column, rows [][]any) error {
	if len(rows) == 0 {
		return nil
	}
	f, err := os.CreateTemp(filepath.Join(d.dir, insertDir), "rows-*.ndjson")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	w := bufio.NewWriter(f)
	names := make([][]byte, len(cols))
	spec := make([]string, len(cols))
	for i, c := range cols {
		names[i], _ = json.Marshal(c.name)
		spec[i] = lit(c.name) + ": " + lit(c.typ)
	}
	for _, r := range rows {
		w.WriteByte('{')
		for i, v := range r {
			if i > 0 {
				w.WriteByte(',')
			}
			w.Write(names[i])
			w.WriteByte(':')
			b, err := json.Marshal(v)
			if err != nil {
				f.Close()
				return err
			}
			w.Write(b)
		}
		w.WriteString("}\n")
	}
	if err := w.Flush(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO "+table+" SELECT * FROM read_json("+lit(f.Name())+
		", format = 'newline_delimited', maximum_object_size = "+strconv.Itoa(maxInsertLine)+", columns = {"+strings.Join(spec, ", ")+"})")
	if err != nil {
		return fmt.Errorf("inserting into %s: %w", table, err)
	}
	return nil
}

func cloneSet(m map[string]bool) map[string]bool {
	out := make(map[string]bool, len(m))
	for k := range m {
		out[k] = true
	}
	return out
}

func sameSet(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}

// record is a run record as its JSON has it (internal/history.Record),
// the nested fields kept as their JSON.
type record struct {
	V                  int64           `json:"v"`
	UID                string          `json:"uid"`
	Name               string          `json:"name"`
	Namespace          string          `json:"namespace"`
	Project            string          `json:"project"`
	Environment        string          `json:"environment"`
	Pipeline           string          `json:"pipeline"`
	PipelineGeneration int64           `json:"pipelineGeneration"`
	Phase              string          `json:"phase"`
	Message            string          `json:"message"`
	Summary            string          `json:"summary"`
	FailureClass       string          `json:"failureClass"`
	FailedNode         string          `json:"failedNode"`
	RerunOf            string          `json:"rerunOf"`
	StartNode          string          `json:"startNode"`
	Final              bool            `json:"final"`
	Full               bool            `json:"full"`
	CreatedAt          *time.Time      `json:"createdAt"`
	StartedAt          *time.Time      `json:"startedAt"`
	EndedAt            *time.Time      `json:"endedAt"`
	RecordedAt         time.Time       `json:"recordedAt"`
	Params             json.RawMessage `json:"params"`
	Labels             json.RawMessage `json:"labels"`
	PipelineSpec       json.RawMessage `json:"pipelineSpec"`
	Resolved           json.RawMessage `json:"resolved"`
	Nodes              json.RawMessage `json:"nodes"`
	StartedBy          json.RawMessage `json:"startedBy"`
}

// Null forms of the columns, as the compactor writes them: an empty
// string or 0 is NULL, an absent (omitempty) nested field is NULL.
func str(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func i64(n int64) any {
	if n == 0 {
		return nil
	}
	return n
}

func nanos(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UnixNano()
}

// rawJSON is raw compacted, as encoding/json writes it; NULL when absent
// or, with emptyIsNull, null or empty ({} or []), which omitempty leaves
// out of a record.
func rawJSON(raw json.RawMessage, emptyIsNull bool) (any, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var b bytes.Buffer
	if err := json.Compact(&b, raw); err != nil {
		return nil, err
	}
	s := b.String()
	if emptyIsNull && (s == "null" || s == "{}" || s == "[]") {
		return nil, nil
	}
	return s, nil
}

// runRow reads the run record object key into a row of json_runs.
func (d *DB) runRow(key string) ([]any, error) {
	data, err := os.ReadFile(cachePath(d.dir, key))
	if err != nil {
		return nil, err
	}
	var r record
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, fmt.Errorf("%s: %w", key, err)
	}
	if r.UID == "" || r.RecordedAt.IsZero() {
		return nil, fmt.Errorf("%s: no run record", key)
	}
	nested := make([]any, 0, 6)
	for _, c := range []struct {
		raw         json.RawMessage
		emptyIsNull bool
	}{{r.Params, false}, {r.Labels, true}, {r.PipelineSpec, true}, {r.Resolved, true}, {r.Nodes, true}} {
		v, err := rawJSON(c.raw, c.emptyIsNull)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
		nested = append(nested, v)
	}
	startedBy, err := rawJSON(r.StartedBy, false)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", key, err)
	}
	if startedBy == nil {
		startedBy = `{"via":""}`
	}
	row := []any{key, r.V, r.UID, r.Name, r.Namespace, str(r.Project), str(r.Environment), r.Pipeline,
		i64(r.PipelineGeneration), r.Phase, str(r.Message), str(r.Summary), str(r.FailureClass),
		str(r.FailedNode), str(r.RerunOf), str(r.StartNode), r.Final, r.Full,
		nanos(r.CreatedAt), nanos(r.StartedAt), nanos(r.EndedAt), r.RecordedAt.UnixNano()}
	row = append(row, nested...)
	return append(row, startedBy), nil
}

// mint is a mint audit as its JSON has it (internal/history.Mint).
type mint struct {
	TS         time.Time  `json:"ts"`
	Namespace  string     `json:"namespace"`
	Run        string     `json:"run"`
	Node       string     `json:"node"`
	Credential string     `json:"credential"`
	Kind       string     `json:"kind"`
	Expiry     *time.Time `json:"expiry"`
	Outcome    string     `json:"outcome"`
}

// mintRows reads the mint chunk object key (NDJSON) into rows of
// json_mints.
func (d *DB) mintRows(key string) ([][]any, error) {
	f, err := os.Open(cachePath(d.dir, key))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	// history/mints/day=D/<name>
	parts := strings.Split(key, "/")
	day, chunk := parts[2], parts[3]
	var out [][]any
	dec := json.NewDecoder(bufio.NewReader(f))
	for {
		var m mint
		err := dec.Decode(&m)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
		if m.TS.IsZero() {
			return nil, fmt.Errorf("%s: a mint without a time", key)
		}
		out = append(out, []any{key, day, chunk, m.TS.UnixNano(), m.Namespace, m.Run, m.Node,
			m.Credential, m.Kind, nanos(m.Expiry), m.Outcome})
	}
}

// costPoint is a cost point as its JSON has it (internal/cost.Point).
type costPoint struct {
	TS             time.Time `json:"ts"`
	Line           string    `json:"line"`
	Project        string    `json:"project"`
	Environment    string    `json:"environment"`
	Pipeline       string    `json:"pipeline"`
	Queue          string    `json:"queue"`
	Run            string    `json:"run"`
	Machine        string    `json:"machine"`
	MachineGroup   string    `json:"machineGroup"`
	InstanceType   string    `json:"instanceType"`
	Spot           bool      `json:"spot"`
	SpotLabel      string    `json:"spotLabel"`
	Zone           string    `json:"zone"`
	MachineSeconds float64   `json:"machineSeconds"`
	AmountMicros   *int64    `json:"amountMicros"`
	Currency       string    `json:"currency"`
}

// costRows reads the cost chunk object key (NDJSON) into rows of
// json_cost: an absent string NULL, as the compactor writes it, an absent
// amountMicros NULL (unpriced), an absent spot false and machineSeconds 0.
func (d *DB) costRows(key string) ([][]any, error) {
	f, err := os.Open(cachePath(d.dir, key))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	// history/cost/day=D/<name>
	parts := strings.Split(key, "/")
	day, chunk := parts[2], parts[3]
	var out [][]any
	dec := json.NewDecoder(bufio.NewReader(f))
	for {
		var p costPoint
		err := dec.Decode(&p)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
		if p.TS.IsZero() || p.Line == "" {
			return nil, fmt.Errorf("%s: a cost point without a time or a line", key)
		}
		var amount any
		if p.AmountMicros != nil {
			amount = *p.AmountMicros
		}
		out = append(out, []any{key, day, chunk, p.TS.UnixNano(), p.Line, str(p.Project), str(p.Environment),
			str(p.Pipeline), str(p.Queue), str(p.Run), str(p.Machine), str(p.MachineGroup), str(p.InstanceType),
			p.Spot, str(p.SpotLabel), str(p.Zone), p.MachineSeconds, amount, str(p.Currency)})
	}
}
