package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// closeWait bounds the wait for a closed connection to tell the server.
const closeWait = 5 * time.Second

// postgres talks to PostgreSQL through pgconn, with every value in text
// format: the server reads and writes them, so nothing is lost on the way.
type postgres struct {
	conn  *pgconn.PgConn
	stmts map[string]*pgconn.StatementDescription
}

// postgresConfig is the connection of cfg. Its errors hold no secret.
func postgresConfig(cfg *config, sec secrets) (*pgconn.Config, error) {
	var pc *pgconn.Config
	mode := cfg.TLS
	var err error
	if sec.dsn != "" {
		if pc, mode, err = parsePostgresDSN(cfg, sec); err != nil {
			return nil, err
		}
	} else {
		// The password is set below and not here, and nothing is taken from
		// a password file or client certificate of the home directory.
		str := fmt.Sprintf("host=%s port=%d dbname=%s user=%s sslmode=%s passfile=/dev/null",
			quoteKeyword(cfg.Host), cfg.Port, quoteKeyword(cfg.Database), quoteKeyword(cfg.User), mode)
		if pc, err = pgconn.ParseConfig(str); err != nil {
			return nil, fmt.Errorf("the connection's settings: %w", err)
		}
	}
	// The TLS is the rill's own: pgconn's may have a root or client
	// certificate of the home directory.
	setTLS := func(host string, port uint16, was *tls.Config) (*tls.Config, error) {
		if network, _ := pgconn.NetworkAddress(host, port); network == "unix" {
			if mode != tlsDisable {
				return nil, errors.New("the connection names no host, or a Unix socket, which has no TLS: name the host, or set tls: disable")
			}
			return nil, nil
		}
		tc := cfg.tlsConfig(mode, host, sec)
		if tc != nil && was != nil {
			tc.NextProtos = was.NextProtos // sslnegotiation=direct
		}
		return tc, nil
	}
	if pc.TLSConfig, err = setTLS(pc.Host, pc.Port, pc.TLSConfig); err != nil {
		return nil, err
	}
	for _, f := range pc.Fallbacks { // the connection string's other hosts
		if f.TLSConfig, err = setTLS(f.Host, f.Port, f.TLSConfig); err != nil {
			return nil, err
		}
	}
	if sec.password != "" {
		pc.Password = sec.password
	}
	pc.ConnectTimeout = cfg.connectTimeout()
	set := func(name, value string) {
		for k := range pc.RuntimeParams {
			if strings.EqualFold(k, name) {
				delete(pc.RuntimeParams, k)
			}
		}
		pc.RuntimeParams[name] = value
	}
	set("timezone", "UTC")
	for k, v := range cfg.ConnectionParams {
		set(k, v)
	}
	set("datestyle", "ISO") // what pgJSON reads
	return pc, nil
}

// certKeyRE finds the settings that name certificate files in a
// keyword=value connection string, serviceKeyRE those that take the server
// from a file.
var (
	certKeyRE    = regexp.MustCompile(`(^|\s)(sslrootcert|sslcert|sslkey)\s*=`)
	serviceKeyRE = regexp.MustCompile(`(^|\s)(service|servicefile)\s*=`)
)

// parsePostgresDSN reads the credential's connection string and the TLS
// mode that holds for it. It has one entry per host: no fallback to plain
// text.
func parsePostgresDSN(cfg *config, sec secrets) (*pgconn.Config, string, error) {
	dsn := sec.dsn
	// pgconn does not say which sslmode it read, nor from where: what it
	// makes of the connection string with two defaults does.
	parse := func(mode string) (*pgconn.Config, error) {
		if err := os.Setenv("PGSSLMODE", mode); err != nil {
			return nil, err
		}
		defer os.Unsetenv("PGSSLMODE")
		return pgconn.ParseConfig(dsn)
	}
	certs, service := certKeyRE.MatchString(dsn), serviceKeyRE.MatchString(dsn)
	if u, err := url.Parse(dsn); err == nil && u.Scheme != "" {
		q := u.Query()
		certs = q.Has("sslrootcert") || q.Has("sslcert") || q.Has("sslkey")
		service = q.Has("service") || q.Has("servicefile")
	}
	if service {
		// The file is looked for in HOME, which the author of a Pipeline sets.
		return nil, "", fmt.Errorf("credential file %s/dsn sets service or servicefile, which is not supported: name the server in the dsn", cfg.Credential)
	}
	if certs {
		return nil, "", fmt.Errorf("credential file %s/dsn sets sslrootcert, sslcert or sslkey: put the server's certificate authority in the credential's key ca; client certificates are not supported", cfg.Credential)
	}
	off, err := parse(tlsDisable)
	if err != nil {
		return nil, "", errPostgresDSN(cfg)
	}
	on, err := parse(tlsRequire)
	if err != nil {
		return nil, "", errPostgresDSN(cfg)
	}
	plain, encrypted := tlsOf(off)
	_, wouldEncrypt := tlsOf(on)
	asks := ""
	switch {
	case plain > 0 && len(encrypted) > 0: // prefer, allow
		asks = tlsPrefer
	case len(encrypted) > 0:
		asks = tlsVerifyFull // for verify-ca too, which is less
		if encrypted[0].InsecureSkipVerify && encrypted[0].VerifyPeerCertificate == nil {
			asks = tlsRequire
		}
	case plain > 0 && len(wouldEncrypt) == 0:
		asks = tlsDisable
	}
	mode, err := cfg.tlsMode(asks)
	if err != nil {
		return nil, "", err
	}
	if hosts := networkHosts(on); len(hosts) > 0 && on.Password != "" {
		if err := cfg.checkDSNLogin(asks, hosts, sec); err != nil {
			return nil, "", err
		}
	}
	return on, mode, nil
}

func errPostgresDSN(cfg *config) error {
	return fmt.Errorf("credential file %s/dsn is not a PostgreSQL connection string (postgres://user:password@host:5432/database)", cfg.Credential)
}

// tlsOf counts the plain text connections pc would try over the network,
// and returns the TLS of the others.
func tlsOf(pc *pgconn.Config) (plain int, encrypted []*tls.Config) {
	for _, f := range append([]*pgconn.FallbackConfig{{Host: pc.Host, Port: pc.Port, TLSConfig: pc.TLSConfig}}, pc.Fallbacks...) {
		if network, _ := pgconn.NetworkAddress(f.Host, f.Port); network == "unix" {
			continue
		}
		if f.TLSConfig == nil {
			plain++
		} else {
			encrypted = append(encrypted, f.TLSConfig)
		}
	}
	return plain, encrypted
}

// networkHosts are the hosts pc connects to over the network.
func networkHosts(pc *pgconn.Config) (hosts []string) {
	for _, f := range append([]*pgconn.FallbackConfig{{Host: pc.Host, Port: pc.Port}}, pc.Fallbacks...) {
		if network, _ := pgconn.NetworkAddress(f.Host, f.Port); network != "unix" {
			hosts = append(hosts, f.Host)
		}
	}
	return hosts
}

// quoteKeyword quotes a value of a keyword=value connection string.
func quoteKeyword(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(s) + "'"
}

func openPostgres(ctx context.Context, cfg *config, sec secrets, scrub *scrubber) (database, error) {
	pc, err := postgresConfig(cfg, sec)
	if err != nil {
		return nil, err
	}
	scrub.add(pc.Password)
	conn, err := pgconn.ConnectConfig(ctx, pc)
	if err != nil {
		return nil, cfg.connectError(fmt.Sprintf("%s:%d", pc.Host, pc.Port), err)
	}
	return &postgres{conn: conn, stmts: map[string]*pgconn.StatementDescription{}}, nil
}

func (p *postgres) close() {
	ctx, cancel := context.WithTimeout(context.Background(), closeWait)
	defer cancel()
	_ = p.conn.Close(ctx)
	// A connection given up on (a stop, a timeout) is cancelled on the
	// server in the background: the process must not exit before.
	select {
	case <-p.conn.CleanupDone():
	case <-ctx.Done():
	}
}

// prepare prepares a statement once.
func (p *postgres) prepare(ctx context.Context, sql string) (*pgconn.StatementDescription, error) {
	if sd := p.stmts[sql]; sd != nil {
		return sd, nil
	}
	sd, err := p.conn.Prepare(ctx, "runnel_"+itoa(len(p.stmts)+1), sql, nil)
	if err != nil {
		return nil, plainError(err, nil)
	}
	p.stmts[sql] = sd
	return sd, nil
}

func (p *postgres) query(ctx context.Context, sql string, params []json.RawMessage, f func([]field) error) error {
	sd, err := p.prepare(ctx, sql)
	if err != nil {
		return err
	}
	if len(params) != len(sd.ParamOIDs) {
		return errParamCount(len(sd.ParamOIDs), len(params))
	}
	args := make([][]byte, len(params))
	for i, v := range params {
		if args[i], err = pgParam(sd.ParamOIDs[i], v); err != nil {
			return fmt.Errorf("parameter %d: %w", i+1, err)
		}
	}
	row := make([]field, len(sd.Fields))
	for i, fd := range sd.Fields {
		row[i].key = fd.Name
	}
	if err := checkResultColumns(row); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	rr := p.conn.ExecPrepared(ctx, sd.Name, args, nil, nil)
	for rr.NextRow() {
		vals := rr.Values()
		if len(vals) != len(row) {
			err = errors.New("the server sent a row of another number of columns")
		}
		for i := 0; err == nil && i < len(row); i++ {
			if row[i].val, err = pgJSON(sd.Fields[i].DataTypeOID, vals[i]); err != nil {
				err = fmt.Errorf("column %s: %w", row[i].key, err)
			}
		}
		if err == nil {
			err = f(row)
		}
		if err != nil {
			cancel() // Close would read the rest of the result
			_, _ = rr.Close()
			return err
		}
	}
	if _, err := rr.Close(); err != nil {
		return plainError(err, params)
	}
	return nil
}

func (p *postgres) insert(ctx context.Context, ins *insert, rows []row) error {
	sd, err := p.prepare(ctx, ins.postgresSQL())
	if err != nil {
		return err
	}
	batch := &pgconn.Batch{}
	for _, r := range rows {
		args := make([][]byte, len(r.vals))
		for i, v := range r.vals {
			if args[i], err = pgParam(sd.ParamOIDs[i], v); err != nil {
				return fmt.Errorf("line %d: column %s: %w", r.line, ins.columns[i], err)
			}
		}
		batch.ExecPrepared(sd.Name, args, nil, nil)
	}
	if err := p.exec(ctx, "BEGIN"); err != nil {
		return err
	}
	mrr := p.conn.ExecBatch(ctx, batch)
	done := 0
	for mrr.NextResult() {
		if _, err := mrr.ResultReader().Close(); err != nil {
			break // Close below returns it
		}
		done++
	}
	if err := mrr.Close(); err != nil {
		if !p.conn.IsClosed() {
			_ = p.exec(ctx, "ROLLBACK")
		}
		if done < len(rows) {
			return fmt.Errorf("line %d: %w", rows[done].line, plainError(err, rows[done].vals))
		}
		return plainError(err, nil)
	}
	return p.exec(ctx, "COMMIT")
}

func (p *postgres) exec(ctx context.Context, sql string) error {
	if _, err := p.conn.Exec(ctx, sql).ReadAll(); err != nil {
		return fmt.Errorf("%s: %w", sql, plainError(err, nil))
	}
	return nil
}
