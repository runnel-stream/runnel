package query

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/big"
	"net/http"
	"strings"
	"time"

	"github.com/duckdb/duckdb-go/v2"
)

const (
	// DefaultTimeout bounds a query; it is interrupted then.
	DefaultTimeout = 10 * time.Second
	// DefaultMaxRows is the most rows an answer holds; truncated says
	// there were more.
	DefaultMaxRows = 10_000
	// DefaultMaxBytes bounds the encoded rows of an answer (their JSON):
	// past it the answer stops, truncated.
	DefaultMaxBytes = 32 << 20
	// maxBody is the longest request body.
	maxBody = 64 << 10
	// maxQueries run at once; past that, a query waits for a slot.
	maxQueries = 4
	// maxWaiting queries wait for a slot at once; past that, 503 at once,
	// so a flood holds at most this many bodies (maxBody each).
	maxWaiting = 32
	// DefaultSlotWait is how long a query waits for a slot before its 503:
	// long enough for a page's queries to take turns on a slow machine.
	// The console's timeout of a call (historyTimeout in
	// internal/console/api) must be longer than this and DefaultTimeout
	// together.
	DefaultSlotWait = 5 * time.Second
	// maxArgs is the most parameters a query is given.
	maxArgs = 1000
)

// errRefused is a statement refused before it runs.
var errRefused = errors.New("refused")

// checkStatement refuses sql unless it is a single SELECT, as DuckDB's
// own parser reads it, so that no hand-written lexer can disagree with
// it:
//
//  1. the driver's Conn.Prepare extracts the statements and prepares
//     the one there is, refusing any other count without executing
//     anything (PrepareContext would execute all but the last); the
//     statement's type must be SELECT;
//  2. json_serialize_sql, which serializes SELECT statements only, must
//     find exactly one.
//
// Behind both, external access is off and the configuration locked.
func (d *DB) checkStatement(ctx context.Context, sql string) error {
	if strings.TrimSpace(sql) == "" {
		return fmt.Errorf("%w: no statement", errRefused)
	}
	conn, err := d.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	var typ duckdb.StmtType
	err = conn.Raw(func(dc any) error {
		c, ok := dc.(*duckdb.Conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection %T", dc)
		}
		st, err := c.Prepare(sql) // extracts; refuses more or fewer than one
		if err != nil {
			return err
		}
		defer st.Close()
		s, ok := st.(*duckdb.Stmt)
		if !ok {
			return fmt.Errorf("unexpected driver statement %T", st)
		}
		typ, err = s.StatementType()
		return err
	})
	switch {
	case err != nil && strings.Contains(err.Error(), "missing context for multi-statement query"):
		return fmt.Errorf("%w: one statement only", errRefused)
	case err != nil:
		return fmt.Errorf("%w: %v", errRefused, err)
	case typ != duckdb.STATEMENT_TYPE_SELECT:
		return fmt.Errorf("%w: only a SELECT query, not a statement of type %d", errRefused, typ)
	}
	var out string
	if err := d.db.QueryRowContext(ctx, "SELECT CAST(json_serialize_sql(?) AS VARCHAR)", sql).Scan(&out); err != nil {
		return fmt.Errorf("%w: %v", errRefused, err)
	}
	var parsed struct {
		Error        bool              `json:"error"`
		ErrorMessage string            `json:"error_message"`
		Statements   []json.RawMessage `json:"statements"`
	}
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		return fmt.Errorf("%w: %v", errRefused, err)
	}
	switch {
	case parsed.Error:
		return fmt.Errorf("%w: %s", errRefused, parsed.ErrorMessage)
	case len(parsed.Statements) != 1:
		return fmt.Errorf("%w: one statement only", errRefused)
	}
	return nil
}

// Column is a column of an answer: its name and DuckDB type.
type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// Result is the answer of a query.
type Result struct {
	Columns   []Column `json:"columns"`
	Rows      [][]any  `json:"rows"`
	Truncated bool     `json:"truncated"`
}

// Query runs sql, a single query (checkStatement), with args bound to its
// positional parameters (? or $n), and returns at most DefaultMaxRows rows
// of at most DefaultMaxBytes encoded.
func (d *DB) Query(ctx context.Context, sql string, args ...any) (*Result, error) {
	return d.query(ctx, sql, args, DefaultMaxRows, DefaultMaxBytes)
}

// query returns at most maxRows rows whose JSON is at most maxBytes in
// all; truncated when there were more. args are bound by DuckDB to the
// statement's parameters, as values: never read as SQL.
func (d *DB) query(ctx context.Context, sql string, args []any, maxRows, maxBytes int) (*Result, error) {
	if err := d.checkStatement(ctx, sql); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // stops the query once enough rows are read
	rows, err := d.db.QueryContext(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	types, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}
	res := &Result{Columns: make([]Column, len(types)), Rows: [][]any{}}
	for i, t := range types {
		res.Columns[i] = Column{Name: t.Name(), Type: t.DatabaseTypeName()}
	}
	size := 0
	for rows.Next() {
		if len(res.Rows) == maxRows {
			res.Truncated = true
			break
		}
		vals := make([]any, len(types))
		ptrs := make([]any, len(types))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		for i, v := range vals {
			vals[i] = jsonValue(v)
		}
		enc, err := json.Marshal(vals)
		if err != nil {
			return nil, err
		}
		if size+len(enc)+1 > maxBytes {
			res.Truncated = true
			break
		}
		size += len(enc) + 1 // and its comma
		res.Rows = append(res.Rows, vals)
	}
	if !res.Truncated {
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return res, nil
}

// jsonValue is v as encoding/json can write it: times RFC 3339 with
// nanoseconds in UTC, NaN and infinities as strings, maps with string
// keys (MAP values among them), big numbers as strings, anything else with a String method as
// that.
func jsonValue(v any) any {
	switch x := v.(type) {
	case nil, bool, string, int8, int16, int32, int64, int, uint8, uint16, uint32, uint64, uint, []byte:
		return x
	case float32:
		return jsonValue(float64(x))
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return fmt.Sprint(x)
		}
		return x
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case *big.Int:
		return x.String()
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = jsonValue(e)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = jsonValue(e)
		}
		return out
	case duckdb.OrderedMap: // MAP, as the driver scans it
		return orderedMap(&x)
	case *duckdb.OrderedMap:
		return orderedMap(x)
	case duckdb.Map:
		return jsonValue(map[any]any(x))
	case duckdb.UUID:
		return x.String()
	case map[any]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[fmt.Sprint(jsonValue(k))] = jsonValue(e)
		}
		return out
	case interface{ Float64() float64 }: // DECIMAL
		return jsonValue(x.Float64())
	case fmt.Stringer:
		return x.String()
	}
	if _, err := json.Marshal(v); err == nil {
		return v
	}
	return fmt.Sprint(v)
}

// orderedMap is a MAP as a JSON object, its keys as strings.
func orderedMap(m *duckdb.OrderedMap) map[string]any {
	keys, vals := m.Keys(), m.Values()
	out := make(map[string]any, len(keys))
	for i, k := range keys {
		out[fmt.Sprint(jsonValue(k))] = jsonValue(vals[i])
	}
	return out
}

// Server answers on the loopback of the console's pod:
//
//	POST /query   {"sql": "...", "args": [...]} → {"columns":[{name,type}],"rows":[[…]],"truncated":bool},
//	              args (optional, at most maxArgs) are bound to the
//	              statement's positional parameters (? or $n) as values:
//	              strings, numbers (whole ones as BIGINT), booleans, null;
//	              at most DefaultMaxRows rows of DefaultMaxBytes encoded;
//	              400 {"error"} for a statement refused or failed, 504 for one
//	              past the timeout (interrupted; the time waiting for a slot
//	              does not count), 503 before the first full sync, when
//	              maxQueries ran for all of SlotWait, or at once when
//	              maxWaiting wait already
//	GET  /healthz {"synced","failingKeys","skippedKeys"}: 200 once the first
//	              full sync is done (failed keys are retried meanwhile), else 503
type Server struct {
	DB *DB
	// Ready reports whether the first full sync is done.
	Ready func() bool
	// Failing, when set, reports the keys the mirror is retrying and those
	// it skipped for good; /healthz shows them.
	Failing func() (failing, skipped int)
	// Timeout of a query (DefaultTimeout when 0).
	Timeout time.Duration
	// SlotWait is how long a query waits while maxQueries run
	// (DefaultSlotWait when 0).
	SlotWait time.Duration
	// MaxBytes of an answer's encoded rows (DefaultMaxBytes when 0).
	MaxBytes int

	slots   chan struct{} // one held by each running query
	waiting chan struct{} // one held by each query waiting for a slot
}

// Handler returns the server's routes.
func (s *Server) Handler() http.Handler {
	s.slots = make(chan struct{}, maxQueries)
	s.waiting = make(chan struct{}, maxWaiting)
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		h := struct {
			Synced      bool `json:"synced"`
			FailingKeys int  `json:"failingKeys"`
			SkippedKeys int  `json:"skippedKeys"`
		}{Synced: s.Ready()}
		if s.Failing != nil {
			h.FailingKeys, h.SkippedKeys = s.Failing()
		}
		code := http.StatusOK
		if !h.Synced {
			code = http.StatusServiceUnavailable
		}
		writeJSON(w, code, h)
	})
	mux.HandleFunc("/query", s.serveQuery)
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Warn("writing an answer", "err", err)
	}
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

// takeSlot takes a slot for a query, waiting at most SlotWait for one, first
// come first served. False when none was free in time, when maxWaiting wait
// already, or when ctx ended; else the caller frees it.
func (s *Server) takeSlot(ctx context.Context) bool {
	select {
	case s.slots <- struct{}{}:
		return true
	default:
	}
	select {
	case s.waiting <- struct{}{}:
		defer func() { <-s.waiting }()
	default:
		return false
	}
	wait := s.SlotWait
	if wait == 0 {
		wait = DefaultSlotWait
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case s.slots <- struct{}{}:
		return true
	case <-t.C:
		return false
	case <-ctx.Done():
		return false
	}
}

func (s *Server) serveQuery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "only POST")
		return
	}
	if !s.Ready() {
		writeError(w, http.StatusServiceUnavailable, "the first sync of the history is not done")
		return
	}
	var req struct {
		SQL  string            `json:"sql"`
		Args []json.RawMessage `json:"args"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "the body is not {\"sql\": \"...\", \"args\": [...]}: "+err.Error())
		return
	}
	args, err := argValues(req.Args)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !s.takeSlot(r.Context()) {
		if r.Context().Err() != nil {
			return // the client is gone
		}
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "too many queries at once")
		return
	}
	defer func() { <-s.slots }()
	timeout := s.Timeout
	if timeout == 0 {
		timeout = DefaultTimeout
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()
	maxBytes := s.MaxBytes
	if maxBytes == 0 {
		maxBytes = DefaultMaxBytes
	}
	res, err := s.DB.query(ctx, req.SQL, args, DefaultMaxRows, maxBytes)
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, res)
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		writeError(w, http.StatusGatewayTimeout, fmt.Sprintf("the query timed out after %v and was interrupted", timeout))
	default:
		writeError(w, http.StatusBadRequest, err.Error())
	}
}

// argValues are the parameters of a query as the driver binds them: a
// JSON string, boolean or null as such, a whole number as int64, any
// other number as float64. Arrays and objects are refused.
func argValues(raw []json.RawMessage) ([]any, error) {
	if len(raw) > maxArgs {
		return nil, fmt.Errorf("at most %d args, not %d", maxArgs, len(raw))
	}
	out := make([]any, len(raw))
	for i, r := range raw {
		dec := json.NewDecoder(bytes.NewReader(r))
		dec.UseNumber()
		var v any
		if err := dec.Decode(&v); err != nil {
			return nil, fmt.Errorf("arg %d: %v", i, err)
		}
		switch x := v.(type) {
		case nil, string, bool:
			out[i] = x
		case json.Number:
			if n, err := x.Int64(); err == nil {
				out[i] = n
			} else if f, err := x.Float64(); err == nil {
				out[i] = f
			} else {
				return nil, fmt.Errorf("arg %d: %v", i, err)
			}
		default:
			return nil, fmt.Errorf("arg %d is not a string, number, boolean or null", i)
		}
	}
	return out, nil
}
