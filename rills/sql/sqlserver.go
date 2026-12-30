package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	mssql "github.com/microsoft/go-mssqldb"
	"github.com/microsoft/go-mssqldb/msdsn"
)

const sqlserverPort = 1433

// sqlserver talks to Microsoft SQL Server and Azure SQL over one connection.
// It is one session, never replaced by another behind the rill's back.
type sqlserver struct {
	db    *sql.DB
	conn  *sql.Conn
	types map[*insert][]mssqlColumn
}

// sqlserverSettings are the settings connectionParams and a dsn may have: none
// says who connects, to what, or how the server is trusted. Errors hold no
// value, since a dsn's are secret.
var sqlserverSettings = map[string]func(mc *msdsn.Config, value string) error{
	"app name": func(mc *msdsn.Config, v string) error {
		mc.AppName = v
		return shortText(v)
	},
	"workstation id": func(mc *msdsn.Config, v string) error {
		mc.Workstation = v
		return shortText(v)
	},
	"applicationintent": func(mc *msdsn.Config, v string) error {
		mc.ReadOnlyIntent = strings.EqualFold(v, "ReadOnly")
		if !mc.ReadOnlyIntent && !strings.EqualFold(v, "ReadWrite") {
			return errors.New("want ReadOnly or ReadWrite")
		}
		return nil
	},
	"packet size": func(mc *msdsn.Config, v string) error {
		n, err := strconv.ParseUint(v, 10, 16)
		if err != nil || n < 512 || n > 32767 {
			return errors.New("want 512 to 32767")
		}
		mc.PacketSize = uint16(n)
		return nil
	},
}

const sqlserverSettingNames = "app name, ApplicationIntent, packet size and workstation id"

func shortText(v string) error {
	if len(v) > 128 || strings.ContainsFunc(v, func(r rune) bool { return r < ' ' }) {
		return errors.New("want at most 128 bytes of plain text")
	}
	return nil
}

// checkSQLServer checks what the config says of the connection beyond what
// holds for every driver.
func (c *config) checkSQLServer() error {
	if strings.Contains(c.Host, `\`) {
		return fmt.Errorf("config: host %q names an instance, whose port the server would have to be asked for: give the server's name alone, and the instance's port in port", c.Host)
	}
	if c.Host != "" && !isHost(c.Host) {
		return fmt.Errorf("config: host %q is not a host name or address", c.Host)
	}
	if strings.Contains(c.User, `\`) {
		return errors.New("config: user has a domain (domain\\user), which is a Windows login: only SQL Server's own logins, with a password, are supported")
	}
	seen := map[string]bool{}
	for k, v := range c.ConnectionParams {
		name := strings.ToLower(k)
		set := sqlserverSettings[name]
		if set == nil {
			return fmt.Errorf("config: connectionParams: %q cannot be set for sqlserver: only %s can; the server, the login and TLS are set by the config's other fields, or by the credential", k, sqlserverSettingNames)
		}
		if seen[name] {
			return fmt.Errorf("config: connectionParams: %s is given twice", name)
		}
		seen[name] = true
		if err := set(&msdsn.Config{}, v); err != nil {
			return fmt.Errorf("config: connectionParams: %s: %w", name, err)
		}
	}
	return nil
}

// sqlserverConfig is the connection of cfg. It is made here and not by
// msdsn.Parse, which takes trust from files and settings from the environment.
// Its errors hold no secret.
func sqlserverConfig(cfg *config, sec secrets) (*msdsn.Config, error) {
	mc := &msdsn.Config{
		Host: cfg.Host, Port: uint64(cfg.Port), Database: cfg.Database, User: cfg.User, Password: sec.password,
		AppName:      "runnel",
		Protocols:    []string{"tcp"},
		DialTimeout:  -1,   // the context's, for the whole login
		DisableRetry: true, // the error itself, not "bad connection"
		KeepAlive:    30 * time.Second,
		Encoding:     msdsn.EncodeParameters{Timezone: time.UTC},
	}
	id := uuid.New() // some servers of Azure refuse a connection without
	mc.ActivityID = id[:]
	mode := cfg.TLS
	if sec.dsn != "" {
		var err error
		if mode, err = parseSQLServerDSN(cfg, sec, mc); err != nil {
			return nil, err
		}
	}
	for k, v := range cfg.ConnectionParams {
		if set := sqlserverSettings[strings.ToLower(k)]; set == nil || set(mc, v) != nil {
			return nil, fmt.Errorf("config: connectionParams: %q cannot be set", k)
		}
	}
	if mc.ReadOnlyIntent && mc.Database == "" {
		return nil, fmt.Errorf("credential file %s/dsn names no database, which ApplicationIntent ReadOnly needs", cfg.Credential)
	}
	mc.Encryption = msdsn.EncryptionRequired
	if mode == tlsDisable {
		// A server may insist on TLS all the same: it is then checked as
		// with verify-full.
		mc.Encryption, mode = msdsn.EncryptionDisabled, tlsVerifyFull
	}
	mc.TLSConfig = cfg.tlsConfig(mode, mc.Host, sec)
	// A server the login is sent on to is checked for its own name, or for
	// tlsServerName if there is one.
	mc.HostInCertificateProvided = cfg.TLSServerName != ""
	return mc, nil
}

// parseSQLServerDSN reads the credential's connection string into mc and
// returns the TLS mode that holds for it.
func parseSQLServerDSN(cfg *config, sec secrets, mc *msdsn.Config) (string, error) {
	bad := func(format string, args ...any) (string, error) {
		return "", fmt.Errorf("credential file %s/dsn "+format, append([]any{cfg.Credential}, args...)...)
	}
	const form = "is not a SQL Server connection string (sqlserver://user:password@host:1433?database=shop); one with a named instance, or in the form of ADO or ODBC, is not supported"
	u, err := url.Parse(sec.dsn)
	if err != nil || u.Scheme != "sqlserver" || u.Opaque != "" || u.User == nil || u.Path != "" && u.Path != "/" || u.Fragment != "" || !isHost(u.Hostname()) {
		return bad(form)
	}
	mc.Host, mc.Port = u.Hostname(), sqlserverPort
	if p := u.Port(); p != "" {
		if mc.Port, err = strconv.ParseUint(p, 10, 16); err != nil || mc.Port == 0 {
			return bad(form)
		}
	}
	mc.User = u.User.Username()
	mc.Password, _ = u.User.Password()
	if mc.User == "" || mc.Password == "" {
		return bad("has no user or no password: only SQL Server's own logins, with a password, are supported")
	}
	if strings.Contains(mc.User, `\`) {
		return bad(`has a user with a domain (domain\user), which is a Windows login: only SQL Server's own logins, with a password, are supported`)
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return bad(form)
	}
	encrypt, trust := "", ""
	seen := map[string]bool{}
	for k, vs := range query {
		name := strings.ToLower(k)
		if seen[name] || len(vs) != 1 {
			return bad("gives a setting twice")
		}
		seen[name] = true
		switch name {
		case "database":
			mc.Database = vs[0]
		case "encrypt":
			encrypt = strings.ToLower(vs[0])
			if encrypt == "" {
				return bad("has an encrypt that is not true, false or disable")
			}
		case "trustservercertificate":
			trust = strings.ToLower(vs[0])
			if trust == "" {
				return bad("has a TrustServerCertificate that is not true or false")
			}
		default:
			set := sqlserverSettings[name]
			if set == nil { // the name is not shown: it may be a part of a password
				return bad("has a setting that is not supported: beside database, encrypt and TrustServerCertificate it can have %s; the server's certificate authority goes into the credential's key ca", sqlserverSettingNames)
			}
			if err := set(mc, vs[0]); err != nil {
				return bad("sets %s: %w", name, err)
			}
		}
	}
	unchecked := false
	switch trust {
	case "true", "yes", "1", "t":
		unchecked = true
	case "", "false", "no", "0", "f":
	default:
		return bad("has a TrustServerCertificate that is not true or false")
	}
	asks, says := "", ""
	switch encrypt {
	case "":
		if unchecked {
			asks = tlsRequire
		}
		says = asks
	case "true", "yes", "1", "t", "mandatory":
		asks = tlsVerifyFull
		if unchecked {
			asks = tlsRequire
		}
		says = asks
	case "disable":
		asks, says = tlsDisable, tlsDisable
	case "false", "no", "0", "f", "optional":
		// To other clients this is TLS for the login alone. Here it is none,
		// which the credential must allow by its key.
		asks = tlsDisable
	case "strict":
		return bad("asks for encrypt=strict (TDS 8), which is not supported: use encrypt=true")
	default:
		return bad("has an encrypt that is not true, false or disable")
	}
	mode, err := cfg.tlsMode(asks)
	if err != nil {
		return "", err
	}
	return mode, cfg.checkDSNLogin(says, []string{mc.Host}, sec)
}

// loginDialer makes the connections of a login. A server can answer a login by
// sending the client on to another one (Azure SQL and availability groups do),
// where the driver logs in again with the password: every address is checked
// here against the servers the credential is for.
type loginDialer struct {
	ctx        context.Context // of the login: when it ends, so do the connections
	credential string
	own        hostEntry // the server the dsn names, if there is one
	hosts      *hostList
	dial       func(ctx context.Context, network, addr string) (net.Conn, error)

	refused error // what DialContext said, which the driver may not pass on
	stops   []func() bool
}

// HostName makes the driver give DialContext names, not addresses it has
// looked up.
func (d *loginDialer) HostName() string { return "" }

func (d *loginDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	host, p, err := net.SplitHostPort(addr)
	port, perr := strconv.Atoi(p)
	switch {
	case network != "tcp":
		d.refused = fmt.Errorf("the server sent the login on to a named instance of %q without its port, which is not supported: nothing was sent to it", host)
	case err != nil || perr != nil || !d.allows(host, port):
		d.refused = fmt.Errorf("the server sent the login on to %q, which is not one of the servers the credential %s is for: nothing was sent to it. If that server is right, add it to the credential's key hosts", addr, d.credential)
	}
	if d.refused != nil {
		return nil, d.refused
	}
	conn, err := d.dial(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	// The driver does not look at the context while it waits for a server's
	// first answers.
	d.stops = append(d.stops, context.AfterFunc(d.ctx, func() { _ = conn.SetDeadline(time.Unix(1, 0)) }))
	return conn, nil
}

func (d *loginDialer) allows(host string, port int) bool {
	return d.own.host != "" && sameHost(d.own.host) == sameHost(host) && d.own.port == port || d.hosts != nil && d.hosts.has(host, port)
}

// done ends the hold that the login's context has on the connections.
func (d *loginDialer) done() {
	for _, stop := range d.stops {
		stop()
	}
}

func openSQLServer(ctx context.Context, cfg *config, sec secrets, scrub *scrubber) (database, error) {
	mc, err := sqlserverConfig(cfg, sec)
	if err != nil {
		return nil, err
	}
	scrub.add(mc.Password)
	d := &loginDialer{ctx: ctx, credential: cfg.Credential, hosts: sec.hosts, dial: (&net.Dialer{KeepAlive: mc.KeepAlive}).DialContext}
	if sec.dsn != "" {
		d.own = hostEntry{mc.Host, int(mc.Port)}
	}
	c := mssql.NewConnectorConfig(*mc)
	c.Dialer = d
	db := sql.OpenDB(c)
	conn, err := sqlserverLogin(ctx, db)
	d.done()
	if err == nil {
		err = ctx.Err() // its connection may have been cut
	}
	if err != nil {
		_ = db.Close()
		switch {
		case d.refused != nil:
			err = d.refused
		case errors.Is(ctx.Err(), context.DeadlineExceeded):
			err = fmt.Errorf("no login within %d ms (connectTimeoutMs)", cfg.connectTimeout().Milliseconds())
		}
		return nil, cfg.connectError(net.JoinHostPort(mc.Host, strconv.FormatUint(mc.Port, 10)), sqlserverCertError(err))
	}
	return &sqlserver{db: db, conn: conn, types: map[*insert][]mssqlColumn{}}, nil
}

// sqlserverLogin connects. The driver panics on some answers that no real
// server gives.
func sqlserverLogin(ctx context.Context, db *sql.DB) (conn *sql.Conn, err error) {
	defer func() {
		if recover() != nil {
			conn, err = nil, errors.New("the server's answer could not be read")
		}
	}()
	return db.Conn(ctx)
}

// sqlserverCertError gives an error of the server's certificate its type back,
// for connectError: the driver passes on only the text. What failed was
// decided by crypto/tls; this is only about the words.
func sqlserverCertError(err error) error {
	_, text, ok := strings.Cut(err.Error(), "tls: failed to verify certificate: ")
	if !ok {
		return err
	}
	why := errors.New("not trusted")
	text = strings.TrimPrefix(text, "x509: ")
	switch {
	case strings.HasPrefix(text, "certificate signed by unknown authority"):
		why = x509.UnknownAuthorityError{}
	case strings.HasPrefix(text, "certificate has expired"):
		why = x509.CertificateInvalidError{Reason: x509.Expired}
	case strings.HasPrefix(text, "certificate is valid for "), strings.HasPrefix(text, "cannot validate certificate for "),
		strings.HasPrefix(text, "certificate is not valid for any names"), strings.HasPrefix(text, "certificate relies on legacy Common Name"):
		why = x509.HostnameError{Certificate: &x509.Certificate{}}
	}
	return &tls.CertificateVerificationError{Err: why}
}

func (s *sqlserver) close() {
	_ = s.conn.Close()
	_ = s.db.Close()
}

// placeholderRE finds what is not code in a statement, to pass over it, or a
// placeholder: @p1 and not @p1x, @@p1 or x@p1.
var placeholderRE = regexp.MustCompile(`(?is)'(?:[^']|'')*'|"(?:[^"]|"")*"|\[(?:[^\]]|\]\])*\]|--[^\n]*|/\*.*?\*/|[\pL\pN_@#$]+`)

// sqlserverPlaceholders is the highest N of the placeholders @pN in query.
// The server itself takes a value that no placeholder uses without a word.
func sqlserverPlaceholders(query string) int {
	most := 0
	for _, w := range placeholderRE.FindAllString(query, -1) {
		if len(w) < 3 || !strings.EqualFold(w[:2], "@p") || w[2] == '0' {
			continue
		}
		if n, err := strconv.ParseUint(w[2:], 10, 16); err == nil {
			most = max(most, int(n))
		}
	}
	return most
}

func (s *sqlserver) query(ctx context.Context, query string, params []json.RawMessage, f func([]field) error) error {
	if n := sqlserverPlaceholders(query); n != len(params) {
		return errParamCount(n, len(params))
	}
	args := make([]any, len(params))
	for i, v := range params {
		var err error
		if args[i], err = mssqlParam("", v); err != nil {
			return fmt.Errorf("parameter %d: %w", i+1, err)
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	rows, err := s.conn.QueryContext(ctx, query, args...)
	if err != nil {
		return plainError(err, params)
	}
	// Closing reads the rest of the result, unless ctx has ended.
	defer func() { cancel(); _ = rows.Close() }()
	types, err := resultTypes(rows)
	if err != nil {
		return err
	}
	row := make([]field, len(types))
	vals := make([]any, len(types))
	ptrs := make([]any, len(types))
	for i, t := range types {
		if row[i].key = t.Name(); row[i].key == "" {
			return fmt.Errorf("column %d of the result has no name: name it with AS", i+1)
		}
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
			if row[i].val, err = mssqlJSON(types[i].DatabaseTypeName(), v); err != nil {
				return fmt.Errorf("column %s: %w", row[i].key, err)
			}
		}
		if err := f(row); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return plainError(err, params)
	}
	if rows.NextResultSet() {
		return errors.New("the query gives more than one result: leave one SELECT in it")
	}
	if err := rows.Err(); err != nil {
		return plainError(err, params)
	}
	return nil
}

// resultTypes are the types of the result's columns. The driver panics on some
// it does not know.
func resultTypes(rows *sql.Rows) (types []*sql.ColumnType, err error) {
	defer func() {
		if recover() != nil {
			types, err = nil, errors.New("the result has a column of a type the driver does not know: CAST it in the query")
		}
	}()
	if types, err = rows.ColumnTypes(); err != nil {
		return nil, plainError(err, nil)
	}
	return types, nil
}

// columnTypes are what the table says of the columns written. The server shows
// them to a user who has any right on the table; of one it does not show, or a
// column it does not have, nothing is known: values then go as they are.
func (s *sqlserver) columnTypes(ctx context.Context, ins *insert) ([]mssqlColumn, error) {
	if t, ok := s.types[ins]; ok {
		return t, nil
	}
	rows, err := s.conn.QueryContext(ctx, `SELECT c.name, COALESCE(TYPE_NAME(c.system_type_id), TYPE_NAME(c.user_type_id), ''), c.precision, c.scale, COALESCE(c.collation_name, '')
FROM sys.columns AS c WHERE c.object_id = OBJECT_ID(@p1)`, brackets(ins.table))
	if err != nil {
		return nil, plainError(err, nil)
	}
	defer rows.Close()
	cols := make([]mssqlColumn, len(ins.columns))
	exact := make([]bool, len(cols))
	for rows.Next() {
		var name, typ, collation string
		var precision, scale int
		if err := rows.Scan(&name, &typ, &precision, &scale, &collation); err != nil {
			return nil, plainError(err, nil)
		}
		for i, c := range ins.columns {
			// Most databases do not tell names apart by case.
			if same := name == c; same || !exact[i] && strings.EqualFold(name, c) {
				cols[i], exact[i] = newMSSQLColumn(typ, precision, scale, collation), same
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, plainError(err, nil)
	}
	s.types[ins] = cols
	return cols, nil
}

func (s *sqlserver) insert(ctx context.Context, ins *insert, rows []row) error {
	cols, err := s.columnTypes(ctx, ins)
	if err != nil {
		return err
	}
	if err := ins.checkKeyValues(rows); err != nil {
		return err
	}
	tx, err := s.conn.BeginTx(ctx, nil)
	if err != nil {
		return plainError(err, nil)
	}
	defer func() { _ = tx.Rollback() }() // nothing after a commit
	for len(rows) > 0 {
		n := min(len(rows), ins.sqlserverRows())
		args := make([]any, 0, n*len(cols))
		var raw []json.RawMessage
		for _, r := range rows[:n] {
			for i, v := range r.vals {
				a, err := mssqlParam(cols[i].typ, v)
				if err != nil {
					return fmt.Errorf("line %d: column %s: %w", r.line, ins.columns[i], err)
				}
				args = append(args, a)
			}
			raw = append(raw, r.vals...)
		}
		if _, err := tx.ExecContext(ctx, ins.sqlserverSQL(cols, n), args...); err != nil {
			return fmt.Errorf("lines %d to %d: %w", rows[0].line, rows[n-1].line, plainError(err, raw, ins.columns...))
		}
		rows = rows[n:]
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("COMMIT: %w", plainError(err, nil))
	}
	return nil
}

// checkKeyValues refuses a NULL in a key column: MERGE finds no row by it, so
// the row would be written again each time, or refused by the unique key.
func (ins *insert) checkKeyValues(rows []row) error {
	for i, c := range ins.columns {
		if ins.onConflict == conflictError || !slices.Contains(ins.keys, c) {
			continue
		}
		for _, r := range rows {
			if isNull(r.vals[i]) {
				return fmt.Errorf("line %d: the key column %s is null or missing: with onConflict %s every row needs its key", r.line, c, ins.onConflict)
			}
		}
	}
	return nil
}
