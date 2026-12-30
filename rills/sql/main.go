// Command sql is the sql rill: it runs SQL on a PostgreSQL, MySQL or SQL
// Server database. Mode query writes a query's result rows, lookup runs a
// query for each input row, and write inserts the input rows into a table.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"runnel.stream/runnel/rills/internal/rill"
)

// maxBatchBytes ends a batch of mode write before it has batchSize rows,
// so that large rows do not fill the memory.
const maxBatchBytes = 16 << 20

// row is one input row of mode write: a value for each column, from line.
type row struct {
	line int
	vals []json.RawMessage
}

// database is a connection to one of the databases. Its errors name the
// database's error code and message, never a value of a row or parameter.
type database interface {
	// query runs one statement and calls f with each result row, whose
	// slice is used again for the next.
	query(ctx context.Context, sql string, params []json.RawMessage, f func([]field) error) error
	// insert writes rows in one transaction.
	insert(ctx context.Context, ins *insert, rows []row) error
	close()
}

// opener connects with sec and tells scrub the password it found in it.
type opener func(ctx context.Context, cfg *config, sec secrets, scrub *scrubber) (database, error)

// options are what main fixes and tests change.
type options struct {
	configPath     string
	credentialsDir string
	open           map[string]opener // by driver
}

func main() {
	rill.CleanStart()
	ctx, stop := rill.SignalContext()
	code := run(ctx, options{configPath: rill.ConfigPath, credentialsDir: CredentialsDir,
		open: map[string]opener{driverPostgres: openPostgres, driverMySQL: openMySQL, driverSQLServer: openSQLServer}}, os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, o options, stdin io.Reader, stdout, stderr io.Writer) int {
	scrub := &scrubber{}
	if err := work(ctx, o, scrub, stdin, stdout, stderr); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		// One line: a connection's error may have several.
		fmt.Fprintf(stderr, "sql: %s\n", strings.Join(strings.Fields(scrub.scrub(err.Error())), " "))
		return 1
	}
	return 0
}

func work(ctx context.Context, o options, scrub *scrubber, stdin io.Reader, stdout, stderr io.Writer) error {
	var cfg config
	// The author of a Pipeline sets the environment: it must not choose the
	// authorities a login is trusted to, nor the server it goes to.
	if err := rill.DropAuthorityEnv(); err != nil {
		return err
	}
	if err := dropPostgresEnv(); err != nil {
		return err
	}
	if err := rill.ReadConfig(o.configPath, &cfg); err != nil {
		return err
	}
	if err := cfg.check(); err != nil {
		return err
	}
	sec, err := cfg.readSecrets(o.credentialsDir, func(format string, args ...any) {
		fmt.Fprintf(stderr, "sql: "+format+"\n", args...)
	})
	if err != nil {
		return err
	}
	scrub.add(sec.password)
	scrub.add(sec.dsn)
	cctx, cancel := context.WithTimeout(ctx, cfg.connectTimeout())
	db, err := o.open[cfg.Driver](cctx, &cfg, sec, scrub)
	cancel()
	if err != nil {
		return err
	}
	defer db.close()
	if cfg.Mode == modeWrite {
		return write(ctx, &cfg, db, stdin, stderr)
	}
	w := bufio.NewWriterSize(stdout, 64<<10)
	if cfg.Mode == modeQuery {
		err = query(ctx, &cfg, db, w)
	} else {
		err = lookup(ctx, &cfg, db, stdin, w)
	}
	if ferr := w.Flush(); err == nil && ferr != nil {
		err = fmt.Errorf("writing: %w", ferr)
	}
	return err
}

// statement runs f within statementTimeoutMs.
func (c *config) statement(ctx context.Context, f func(context.Context) error) error {
	if c.StatementTimeoutMs == 0 {
		return f(ctx)
	}
	sctx, cancel := context.WithTimeout(ctx, time.Duration(c.StatementTimeoutMs)*time.Millisecond)
	defer cancel()
	err := f(sctx)
	if err != nil && ctx.Err() == nil && errors.Is(sctx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("the statement took more than %d ms (statementTimeoutMs)", c.StatementTimeoutMs)
	}
	return err
}

func query(ctx context.Context, cfg *config, db database, w io.Writer) error {
	var buf []byte
	return cfg.statement(ctx, func(ctx context.Context) error {
		return db.query(ctx, cfg.Query, cfg.Params, func(r []field) error {
			buf = appendObject(buf[:0], r)
			if _, err := w.Write(buf); err != nil {
				return fmt.Errorf("writing: %w", err)
			}
			return nil
		})
	})
}

func lookup(ctx context.Context, cfg *config, db database, stdin io.Reader, w *bufio.Writer) error {
	paths := make([][]string, len(cfg.Args))
	for i, a := range cfg.Args {
		paths[i] = strings.Split(a, ".")
	}
	flush := func() error {
		if err := w.Flush(); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
		return nil
	}
	n := 0
	var buf []byte
	return rill.Lines(ctx, stdin, flush, func(line []byte) error {
		n++
		in, err := parseRow(line)
		if err != nil {
			return fmt.Errorf("line %d: %w", n, err)
		}
		params := make([]json.RawMessage, len(paths))
		for i, p := range paths {
			var ok bool
			if params[i], ok = pick(in, p); !ok {
				return fmt.Errorf("line %d: args: the row has no field %s", n, cfg.Args[i])
			}
		}
		err = cfg.statement(ctx, func(ctx context.Context) error {
			return db.query(ctx, cfg.Query, params, func(r []field) error {
				if cfg.Emit == "merged" {
					r = merge(in, r)
				}
				buf = appendObject(buf[:0], r)
				if _, err := w.Write(buf); err != nil {
					return fmt.Errorf("writing: %w", err)
				}
				return nil
			})
		})
		if err != nil {
			return fmt.Errorf("line %d: %w", n, err)
		}
		return nil
	})
}

// merge is the input row's fields, without those the result has too, and
// then the result's.
func merge(in, result []field) []field {
	has := make(map[string]bool, len(result))
	for _, f := range result {
		has[f.key] = true
	}
	out := make([]field, 0, len(in)+len(result))
	for _, f := range in {
		if !has[f.key] {
			out = append(out, f)
		}
	}
	return append(out, result...)
}

// write inserts the input rows, a transaction per batch. Rows are held in
// memory until their batch is full, so no transaction waits for input.
func write(ctx context.Context, cfg *config, db database, stdin io.Reader, stderr io.Writer) error {
	var ins *insert
	var at map[string]int // a column's place
	var batch []row
	size, written, n := 0, 0, 0

	commit := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		if err := cfg.statement(ctx, func(ctx context.Context) error { return db.insert(ctx, ins, batch) }); err != nil {
			return err
		}
		written += len(batch)
		batch, size = batch[:0], 0
		return nil
	}
	err := rill.Lines(ctx, stdin, func() error { return nil }, func(line []byte) error {
		n++
		in, err := parseRow(line)
		if err != nil {
			return fmt.Errorf("line %d: %w", n, err)
		}
		if ins == nil {
			if ins, err = newInsert(cfg, in); err != nil {
				return fmt.Errorf("line %d: %w", n, err)
			}
			at = make(map[string]int, len(ins.columns))
			for i, c := range ins.columns {
				at[c] = i
			}
		}
		r := row{line: n, vals: make([]json.RawMessage, len(ins.columns))}
		for i := range r.vals {
			r.vals[i] = jsonNull
		}
		for _, f := range in {
			i, ok := at[f.key]
			if !ok {
				return fmt.Errorf("line %d: the key %q is not one of the columns written (%s)", n, f.key, strings.Join(ins.columns, ", "))
			}
			r.vals[i] = f.val
		}
		batch = append(batch, r)
		size += len(line)
		if len(batch) >= cfg.BatchSize || size >= maxBatchBytes {
			return commit()
		}
		return nil
	})
	if err == nil {
		err = commit()
	}
	switch {
	case ctx.Err() != nil:
		fmt.Fprintf(stderr, "sql: stopped before the end of the input: %d rows written to %s, no later batch\n", written, cfg.Table)
	case err != nil:
		fmt.Fprintf(stderr, "sql: %d rows were written to %s before the failure\n", written, cfg.Table)
	default:
		fmt.Fprintf(stderr, "sql: wrote %d rows to %s\n", written, cfg.Table)
	}
	return err
}

// newInsert is the insert of cfg; its columns, when cfg names none, are
// the first row's keys.
func newInsert(cfg *config, first []field) (*insert, error) {
	ins := &insert{table: cfg.Table, columns: cfg.Columns, onConflict: cfg.OnConflict, keys: cfg.KeyColumns}
	if len(ins.columns) > 0 {
		return ins, nil
	}
	if len(first) == 0 {
		return nil, errors.New("the first row has no keys to take the columns from (or name them in columns)")
	}
	for _, f := range first {
		ins.columns = append(ins.columns, f.key)
	}
	if err := checkColumns(ins.columns); err != nil {
		return nil, fmt.Errorf("the first row's keys are the columns: %w", err)
	}
	return ins, checkKeys(ins.keys, ins.columns)
}

func errParamCount(want, got int) error {
	return fmt.Errorf("the query has %d placeholders and is given %d values", want, got)
}

// checkResultColumns refuses a result in which two columns have one name:
// a JSON object would keep only one of them.
func checkResultColumns(cols []field) error {
	seen := make(map[string]bool, len(cols))
	for _, c := range cols {
		if seen[c.key] {
			return fmt.Errorf("the result has two columns named %q: name one with AS", c.key)
		}
		seen[c.key] = true
	}
	return nil
}
