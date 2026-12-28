package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"regexp"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// mysql talks to MySQL (and MariaDB) over one connection of database/sql.
type mysql struct {
	db    *sql.DB
	stmts map[string]*sql.Stmt
	types map[*insert][]string
}

// mysqlConfig is the connection of cfg. Its errors hold no secret.
func mysqlConfig(cfg *config, sec secrets) (*mysqldriver.Config, error) {
	mc := mysqldriver.NewConfig()
	mode, asks := cfg.TLS, ""
	if sec.dsn != "" {
		var err error
		if mc, err = mysqldriver.ParseDSN(sec.dsn); err != nil {
			return nil, fmt.Errorf("credential file %s/dsn is not a MySQL connection string (user:password@tcp(host:3306)/database)", cfg.Credential)
		}
		asks = mysqlTLSMode(mc)
		if mode, err = cfg.tlsMode(asks); err != nil {
			return nil, err
		}
	} else {
		mc.Net, mc.Addr = "tcp", net.JoinHostPort(cfg.Host, itoa(cfg.Port))
		mc.DBName, mc.User, mc.Passwd = cfg.Database, cfg.User, sec.password
	}
	host := mc.Addr
	if h, _, err := net.SplitHostPort(mc.Addr); err == nil {
		host = h
	}
	if mc.Net == "unix" {
		host = "" // a path is no name
	} else if sec.dsn != "" && mc.Passwd != "" {
		if err := cfg.checkDSNLogin(asks, []string{host}, sec); err != nil {
			return nil, err
		}
	}
	mc.TLS, mc.TLSConfig, mc.AllowFallbackToPlaintext = cfg.tlsConfig(mode, host, sec), "", false
	if mode == tlsVerifyFull && mc.TLS.ServerName == "" {
		return nil, fmt.Errorf("credential file %s/dsn names no host to check the server's certificate for: set tlsServerName, or another tls", cfg.Credential)
	}
	mc.Timeout = cfg.connectTimeout()
	mc.Logger = &mysqldriver.NopLogger{}
	mc.ParseTime = false         // mysqlJSON reads the text
	mc.InterpolateParams = false // values go as parameters
	mc.MultiStatements = false
	mc.AllowAllFiles = false
	params := map[string]string{"time_zone": "'+00:00'"}
	for k, v := range mc.Params {
		params[strings.ToLower(k)] = v
	}
	for k, v := range cfg.ConnectionParams {
		params[strings.ToLower(k)] = mysqlSetting(v)
	}
	mc.Params = params
	return mc, nil
}

// mysqlTLSMode is the mode a connection string's tls asks for; "" when it
// has none.
func mysqlTLSMode(mc *mysqldriver.Config) string {
	switch {
	case mc.AllowFallbackToPlaintext:
		return tlsPrefer
	case mc.TLSConfig == "":
		return ""
	case mc.TLS == nil:
		return tlsDisable
	case mc.TLS.InsecureSkipVerify:
		return tlsRequire
	}
	return tlsVerifyFull
}

var numberRE = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`)

// mysqlSetting is a value of SET: a number as it is, else a string.
func mysqlSetting(v string) string {
	if numberRE.MatchString(v) {
		return v
	}
	return "'" + strings.ReplaceAll(v, "'", "''") + "'"
}

func openMySQL(ctx context.Context, cfg *config, sec secrets, scrub *scrubber) (database, error) {
	mc, err := mysqlConfig(cfg, sec)
	if err != nil {
		return nil, err
	}
	scrub.add(mc.Passwd)
	addr := mc.Addr
	c, err := mysqldriver.NewConnector(mc)
	if err != nil {
		return nil, fmt.Errorf("the connection's settings: %w", err)
	}
	db := sql.OpenDB(c)
	db.SetMaxOpenConns(1)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, cfg.connectError(addr, err)
	}
	return &mysql{db: db, stmts: map[string]*sql.Stmt{}, types: map[*insert][]string{}}, nil
}

func (m *mysql) close() { _ = m.db.Close() }

func (m *mysql) query(ctx context.Context, query string, params []json.RawMessage, f func([]field) error) error {
	args := make([]any, len(params))
	for i, v := range params {
		var err error
		if args[i], err = mysqlParam("", v); err != nil {
			return fmt.Errorf("parameter %d: %w", i+1, err)
		}
	}
	stmt := m.stmts[query]
	if stmt == nil {
		var err error
		if stmt, err = m.db.PrepareContext(ctx, query); err != nil {
			return plainError(err, nil)
		}
		m.stmts[query] = stmt
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	rows, err := stmt.QueryContext(ctx, args...)
	if err != nil {
		return plainError(err, params)
	}
	// Closing reads the rest of the result, unless ctx has ended.
	defer func() { cancel(); _ = rows.Close() }()
	types, err := rows.ColumnTypes()
	if err != nil {
		return plainError(err, nil)
	}
	row := make([]field, len(types))
	vals := make([]sql.RawBytes, len(types))
	ptrs := make([]any, len(types))
	for i, t := range types {
		row[i].key = t.Name()
		ptrs[i] = &vals[i]
	}
	if err := checkResultColumns(row); err != nil {
		return err
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return plainError(err, nil)
		}
		for i, v := range vals {
			row[i].val = mysqlJSON(types[i].DatabaseTypeName(), v)
		}
		if err := f(row); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return plainError(err, params)
	}
	return nil
}

// columnTypes are the driver's type names of the columns written, which
// say how a value is sent. A user who may insert but not select gets none:
// values then go as they are.
func (m *mysql) columnTypes(ctx context.Context, ins *insert) ([]string, error) {
	if t, ok := m.types[ins]; ok {
		return t, nil
	}
	names := make([]string, len(ins.columns))
	rows, err := m.db.QueryContext(ctx, "SELECT "+strings.Join(quoteAll(ins.columns, "`"), ", ")+" FROM "+quoteIdent(ins.table, "`")+" LIMIT 0")
	var me *mysqldriver.MySQLError
	switch {
	case errors.As(err, &me) && (me.Number == 1142 || me.Number == 1143): // SELECT denied on the table, a column
	case err != nil:
		return nil, plainError(err, nil)
	default:
		defer rows.Close()
		types, err := rows.ColumnTypes()
		if err != nil {
			return nil, plainError(err, nil)
		}
		for i, t := range types {
			names[i] = t.DatabaseTypeName()
		}
	}
	m.types[ins] = names
	return names, nil
}

func (m *mysql) insert(ctx context.Context, ins *insert, rows []row) error {
	types, err := m.columnTypes(ctx, ins)
	if err != nil {
		return err
	}
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return plainError(err, nil)
	}
	defer func() { _ = tx.Rollback() }() // nothing after a commit
	for len(rows) > 0 {
		n := min(len(rows), maxPlaceholders/len(ins.columns))
		args := make([]any, 0, n*len(ins.columns))
		var raw []json.RawMessage
		for _, r := range rows[:n] {
			for i, v := range r.vals {
				a, err := mysqlParam(types[i], v)
				if err != nil {
					return fmt.Errorf("line %d: column %s: %w", r.line, ins.columns[i], err)
				}
				args = append(args, a)
			}
			raw = append(raw, r.vals...)
		}
		if _, err := tx.ExecContext(ctx, ins.mysqlSQL(n), args...); err != nil {
			return fmt.Errorf("lines %d to %d: %w", rows[0].line, rows[n-1].line, plainError(err, raw, ins.columns...))
		}
		rows = rows[n:]
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("COMMIT: %w", plainError(err, nil))
	}
	return nil
}
